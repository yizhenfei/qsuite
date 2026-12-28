mod rolling_last_window;

use super::*;
use std::path::Path;

mod rolling_publication;

struct CreateFactorInput<'a> {
    expr_toml: &'a str,
    name: Option<&'a str>,
    description: Option<&'a str>,
    parents: &'a [String],
    source: FactorSource,
    source_model: Option<&'a str>,
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn populated_v8() -> (DirGuard, Connection) {
    let dir = Fixture::empty_dir();
    let db = legacy_db_at(&dir, 8);
    db.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,status,status_note,source,created_at,updated_at,canonical_hash) VALUES(7,'expr','formula','h','accepted','keep','llm','old','new','h');
 INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
 VALUES(11,7,'hash','d','s','e',1,'all-stock','000905.SH',30,'market','vwap',0,0,1,1,'{}',1,0,0,0,0,0,0,0,0,0,0,0,0,0,'{}','d');").unwrap();
    (DirGuard(dir), db)
}

#[test]
fn v9_to_v10_migration_preserves_study_factors_and_segment_evals_and_supports_seeded_origin() {
    let (_f, mut db) = populated_v8();
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..9]).unwrap();
    let verify = |db: &Connection| {
        assert!(db.prepare("SELECT 1 FROM study_factors WHERE study_id=1 AND factor_id=7 AND status='accepted' AND status_note='keep' AND origin='mined' AND added_at='old' AND updated_at='new'").unwrap().exists([]).unwrap());
        assert!(db.prepare("SELECT 1 FROM study_segment_evals WHERE study_id=1 AND factor_id=7 AND segment_seq=1 AND eval_id=11").unwrap().exists([]).unwrap());
        assert_fk(db);
    };
    verify(&db);
    migrate_factor_schema(&mut db).unwrap();
    verify(&db);
    assert!(db.prepare("SELECT 1 FROM schema_migrations WHERE namespace='factor' AND version=11 AND name='study_seed_runs'").unwrap().exists([]).unwrap());
    assert_eq!(
        db.execute("UPDATE study_factors SET origin='seeded'", [])
            .unwrap(),
        1
    );
    assert_fk(&db);
}

fn expression(store: &FactorService, raw: &str, source: FactorSource) -> i64 {
    store
        .test_create_factor(CreateFactorInput {
            source,
            ..expr_input(&format!("[steps]\noutput = '{raw}'"))
        })
        .unwrap()
        .id
}
#[test]
fn cross_study_llm_create_reuses_oriented_canonical_factor_id() {
    let f = Fixture::new();
    let id = expression(&f.store, "ts_corr(close, volume, 3)", FactorSource::Manual);
    let b = seed_test_study(&f.store, "other", false);
    let raw = "[steps]\noutput='ts_corr(volume, close, 3)'";
    let other = f
        .store
        .test_create_factor_in_study(b.id, expr_input(raw))
        .unwrap();
    assert_eq!(id, other.id);
    assert_eq!(f.store.curation_stats().unwrap().total_expr_factors, 1);
    let checked = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, raw).unwrap();
    assert!(matches!(
        f.store.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::DuplicateFactor { existing_id, .. }) if existing_id == id
    ));
    assert_ne!(
        expression(&f.store, "-ts_corr(volume, close, 3)", FactorSource::Llm),
        id
    );
}
use qsuite_factor_types::eval::*;
use qsuite_storage::sqlite::record_baseline;
use rusqlite::Connection;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture {
    dir: PathBuf,
    store: FactorService,
}
impl Fixture {
    fn new() -> Self {
        let fixture = Self::empty();
        seed_test_study(&fixture.store, "test", false);
        fixture
    }
    fn empty_dir() -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        std::env::temp_dir().join(format!(
            "qsuite-factor-service-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ))
    }
    fn empty() -> Self {
        let dir = Self::empty_dir();
        std::fs::create_dir_all(&dir).unwrap();
        Self {
            store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
            dir,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
fn formula(step: &str, expr: &str) -> String {
    format!("[steps]\n{step} = '{expr}'\noutput = '{step} / close'\n")
}
fn create(
    store: &FactorService,
    name: &str,
    expr: &str,
    parents: &[String],
) -> Result<FactorRecord, FactorServiceError> {
    store.test_create_factor(CreateFactorInput {
        name: Some(name),
        expr_toml: &formula("signal", expr),
        description: None,
        parents,
        source: FactorSource::Manual,
        source_model: None,
    })
}
fn status(
    store: &FactorService,
    target: &str,
    new_status: FactorStatus,
) -> Result<FactorRecord, FactorServiceError> {
    store.update_factor_status(UpdateStatusInput {
        target,
        new_status,
        status_note: Some("reviewed"),
        name: None,
        description: None,
    })
}
fn report(factor: &FactorRecord, universe: &str) -> FactorEvalReport {
    let date = "2025-01-02".parse().unwrap();
    let ic = IcSummary {
        periods: 1,
        mean: Some(0.1),
        std: None,
        ir: Some(0.4),
        annualized_ir: Some(1.4),
        t_stat: None,
        win_rate: Some(1.0),
    };
    let portfolio = PortfolioMetrics {
        excess_pnl: 1.0,
        total_excess_return: 0.1,
        ann_excess_return: 0.2,
        ann_raw_return: 0.3,
        ann_excess_vol: Some(0.5),
        ir: Some(1.0),
        max_drawdown: 0.0,
        max_dd_days: 0,
        calmar: None,
        win_days_ratio: 1.0,
        fitness: Some(3.0),
        avg_long_count: 1.0,
        avg_pool_count: 2.0,
        one_sided_turnover: None,
        two_sided_turnover: None,
        margin_bps: None,
    };
    FactorEvalReport {
        research: None,
        expr_hash: factor.expr_hash.clone(),
        eval_config_hash: universe.into(),
        param_overrides_json: "{}".into(),
        config: EvalSummaryConfig {
            start_date: date,
            end_date: date,
            data_latest_date: date,
            trading_days: 1,
            warmup_days: 0,
            universe: universe.into(),
            benchmark: "000300.SH".into(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Market,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10000.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: portfolio.clone(),
        constraints: Default::default(),
        yearly_breakdown: vec![YearlyMetrics {
            year: 2025,
            trading_days: 1,
            metrics: portfolio,
        }],
        quantiles: None,
        daily: vec![],
        ic_series: vec![],
    }
}

fn factor_version(conn: &Connection) -> i32 {
    conn.query_row(
        "SELECT max(version) FROM schema_migrations WHERE namespace = 'factor'",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

#[test]
fn read_only_missing_db_never_creates_file_and_open_pool_validates_schema() {
    let missing_dir = Fixture::empty_dir();
    assert!(
        FactorService::open_read_only_if_exists(
            missing_dir.join("factors.db"),
            &qsuite_storage::sqlite::SqliteConfig::default(),
        )
        .unwrap()
        .is_none()
    );
    assert!(!missing_dir.exists());

    let fixture = Fixture::empty();
    let s = &fixture.store;
    assert!(s.list_factors(&Default::default()).unwrap().is_empty());
    assert!(s.list_accepted_fingerprints("config").unwrap().is_empty());
    assert!(
        s.list_missing_fingerprint_factors("config")
            .unwrap()
            .is_empty()
    );
    assert!(s.find_factor_by_hash("unknown").unwrap().is_none());
    assert!(matches!(
        s.get_factor("1"),
        Err(FactorServiceError::StudyNotFound(_))
    ));
    seed_test_study(s, "test", false);
    assert!(matches!(
        s.get_factor("1"),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        s.get_factor_detail("missing"),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        status(s, "1", FactorStatus::Rejected),
        Err(FactorServiceError::NotFound(_))
    ));
    create(s, "a", "close", &[]).unwrap();
    let conn = Connection::open(s.path()).unwrap();
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    assert_eq!(
        conn.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    for (kind, name) in [
        ("table", "factors"),
        ("table", "factor_parents"),
        ("table", "factor_evals"),
        ("table", "factor_fingerprints"),
        ("index", "idx_factor_fingerprints_cfg"),
        ("table", "mining_runs"),
        ("table", "mining_attempts"),
        ("index", "idx_mining_attempts_run"),
        ("table", "mining_messages"),
        ("index", "idx_mining_messages_run"),
        ("table", "factor_combine_specs"),
        ("table", "study_seed_runs"),
        ("table", "study_seed_run_items"),
        ("index", "idx_study_seed_runs_study"),
        ("index", "idx_tasks_study_active_kind"),
    ] {
        assert!(
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type=?1 AND name=?2)",
                [kind, name],
                |row| row.get::<_, bool>(0)
            )
            .unwrap()
        );
    }
    assert_eq!(s.get_factor("a").unwrap().name.as_deref(), Some("a"));
    status(s, "a", FactorStatus::Rejected).unwrap();
    conn.execute(
        "UPDATE schema_migrations SET checksum_sha256 = 'changed'
         WHERE namespace = 'factor' AND version = 1",
        [],
    )
    .unwrap();
    for error in [
        FactorService::open_read_only_if_exists(s.path(), &Default::default()).unwrap_err(),
        FactorService::open_pool_default(s.path()).unwrap_err(),
    ] {
        assert_eq!(error.exit_code(), 3);
        assert!(matches!(
            error,
            FactorServiceError::MigrationChecksumMismatch { version: 1, found, .. }
                if found == "changed"
        ));
    }

    let found = i64::from(i32::MAX) + 1;
    conn.execute(
        "UPDATE schema_migrations SET version = ?1 WHERE namespace = 'factor' AND version = ?2",
        [found, i64::from(CURRENT_DB_VERSION)],
    )
    .unwrap();
    for error in [
        FactorService::open_read_only_if_exists(s.path(), &Default::default()).unwrap_err(),
        FactorService::open_pool_default(s.path()).unwrap_err(),
    ] {
        assert_eq!(error.exit_code(), 3);
        assert_eq!(
            error,
            FactorServiceError::UnsupportedVersion {
                found,
                supported: i64::from(CURRENT_DB_VERSION)
            }
        );
    }
}

fn fingerprint(hash: &str) -> FactorFingerprint {
    FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(hash).unwrap(),
        data_latest_date: "2025-02-03".parse().unwrap(),
        start_date: "2025-01-02".parse().unwrap(),
        end_date: "2025-01-31".parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Industry,
        sample_days: 2,
        security_count: 3,
        coverage_ratio: 0.625,
        data: vec![i8::MIN, -127, -1, 0, 1, i8::MAX],
    }
}

fn assert_fingerprint_eq(actual: &FactorFingerprint, expected: &FactorFingerprint) {
    assert_eq!(actual.fp_config_hash, expected.fp_config_hash);
    assert_eq!(actual.data_latest_date, expected.data_latest_date);
    assert_eq!(actual.start_date, expected.start_date);
    assert_eq!(actual.end_date, expected.end_date);
    assert_eq!(actual.universe, expected.universe);
    assert_eq!(actual.neutralize, expected.neutralize);
    assert_eq!(actual.sample_days, expected.sample_days);
    assert_eq!(actual.security_count, expected.security_count);
    assert_eq!(
        actual.coverage_ratio.to_bits(),
        expected.coverage_ratio.to_bits()
    );
    assert_eq!(actual.data, expected.data);
}

#[test]
fn baselined_v1_preserves_factors_during_migration() {
    let dir = Fixture::empty_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("factors.db");
    let mut conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(include_str!("schema.sql")).unwrap();
    conn.execute_batch(
        "INSERT INTO factors (id, name, expr_toml, expr_hash, status, source, created_at, updated_at)
        VALUES (7, 'legacy', 'legacy definition', 'legacy_hash', 'accepted',
                'manual', '2025-01-02', '2025-01-03'),
               (8, 'draft', 'draft definition', 'draft_hash', 'draft',
                'manual', '2025-01-02', '2025-01-03');
        INSERT INTO factor_parents (child_id, parent_id) VALUES (8, 7);",
    )
    .unwrap();

    assert!(matches!(
        FactorService::open_read_only_if_exists(&db_path, &Default::default()),
        Err(FactorServiceError::Storage(message)) if message.contains("Record a migration baseline")
    ));

    record_baseline(&mut conn, "factor", FACTOR_MIGRATIONS, 1).unwrap();
    assert_eq!(factor_version(&conn), 1);

    let fixture = Fixture {
        store: FactorService::open_pool_default(&db_path).unwrap(),
        dir,
    };
    let s = &fixture.store;
    let legacy = s.get_factor("legacy").unwrap();
    assert_eq!(legacy.id, 7);
    assert_eq!(legacy.status, FactorStatus::Accepted);
    assert!(s.list_accepted_fingerprints("config").unwrap().is_empty());
    let missing = s.list_missing_fingerprint_factors("config").unwrap();
    assert_eq!(missing.iter().map(|f| f.id).collect::<Vec<_>>(), [7]);
    let fp = fingerprint("config");
    for _ in 0..2 {
        s.upsert_fingerprint(legacy.id, &fp).unwrap();
        assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
        let preserved = s.find_factor_by_hash("legacy_hash").unwrap().unwrap();
        assert_eq!(preserved.id, legacy.id);
        assert_eq!(preserved.status, legacy.status);
        assert_eq!(preserved.expr_toml.as_deref(), Some("legacy definition"));
        assert_eq!(preserved.created_at, "2025-01-02");
        assert_eq!(s.get_factor("draft").unwrap().parent_ids, [legacy.id]);
        let rows = s.list_accepted_fingerprints("config").unwrap();
        assert_eq!(rows.len(), 1);
        assert_fingerprint_eq(&rows[0].1, &fp);
        assert!(
            s.list_missing_fingerprint_factors("config")
                .unwrap()
                .is_empty()
        );
    }
}

fn create_accepted(store: &FactorService, name: &str, expr: &str) -> FactorRecord {
    let factor = create(store, name, expr, &[]).unwrap();
    store
        .save_factor_eval(name, &report(&factor, "stocks"))
        .unwrap();
    status(store, name, FactorStatus::Accepted).unwrap()
}

#[test]
fn fingerprints_round_trip_update_and_filter() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let first = create_accepted(s, "first", "close");
    let second = create_accepted(s, "second", "open");
    let draft = create(s, "draft", "high", &[]).unwrap();
    let rejected = create(s, "rejected", "low", &[]).unwrap();
    status(s, "rejected", FactorStatus::Rejected).unwrap();
    let evaluated = create(s, "evaluated", "high + low", &[]).unwrap();
    s.save_factor_eval("evaluated", &report(&evaluated, "stocks"))
        .unwrap();

    let fp = fingerprint("config");
    for id in [second.id, evaluated.id, rejected.id, draft.id, first.id] {
        s.upsert_fingerprint(id, &fp).unwrap();
    }
    let other = fingerprint("other");
    s.upsert_fingerprint(first.id, &other).unwrap();

    let rows = s.list_accepted_fingerprints("config").unwrap();
    assert_eq!(
        rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        [first.id, second.id]
    );
    for (_, actual) in &rows {
        assert_fingerprint_eq(actual, &fp);
    }

    let updated = FactorFingerprint {
        data_latest_date: "2025-03-03".parse().unwrap(),
        start_date: "2025-02-03".parse().unwrap(),
        end_date: "2025-02-28".parse().unwrap(),
        universe: "all-etf".into(),
        neutralize: NeutralizeMode::Market,
        sample_days: 1,
        security_count: 2,
        coverage_ratio: 0.75,
        data: vec![0, -42],
        ..fp.clone()
    };
    s.upsert_fingerprint(first.id, &updated).unwrap();
    let rows = s.list_accepted_fingerprints("config").unwrap();
    assert_eq!(rows.len(), 2);
    assert_fingerprint_eq(&rows[0].1, &updated);
    assert_fingerprint_eq(&rows[1].1, &fp);
    let rows = s.list_accepted_fingerprints("other").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, first.id);
    assert_fingerprint_eq(&rows[0].1, &other);
    assert!(s.list_accepted_fingerprints("unknown").unwrap().is_empty());
}

#[test]
fn curation_prepares_blobs_before_writer_and_reuses_them_after_contention() {
    let f = Fixture::new();
    let id = create_accepted(&f.store, "first", "close").id;
    let store = FactorService::open_pool(
        f.store.path(),
        &qsuite_storage::sqlite::SqliteConfig {
            busy_timeout_ms: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let options = CurateOptions::default();
    let mut run = store.prepare_curation_run(&options, None).unwrap();
    let fp = fingerprint("batch");
    let sha = FactorService::prepare_fingerprint_blob_in(&f.dir.join("expected"), &fp).unwrap();
    let blob_bytes =
        std::fs::read(qsuite_storage::blobs::blob_path(&f.dir.join("expected"), &sha).unwrap())
            .unwrap();
    let compressed = qsuite_factor_types::eval::CompressedFingerprint {
        fp_config_hash: fp.fp_config_hash,
        data_latest_date: fp.data_latest_date,
        start_date: fp.start_date,
        end_date: fp.end_date,
        universe: fp.universe,
        neutralize: fp.neutralize,
        sample_days: fp.sample_days,
        security_count: fp.security_count,
        coverage_ratio: fp.coverage_ratio,
        expanded_len: fp.data.len(),
        blob_sha256: qsuite_factor_types::BlobSha256::new(sha.clone()).unwrap(),
        blob_bytes,
    };
    let path = qsuite_storage::blobs::blob_path(&store.blobs_dir(), &sha).unwrap();
    let pending = std::collections::BTreeMap::from([(id, compressed)]);
    let mut commit = |session: &mut ResearchSession| {
        session.commit_curation_batch(
            &mut run,
            CurationBatch {
                records: &[],
                demoted: &[],
                redirects: &[],
                pending: &pending,
            },
            &options,
            None,
            std::time::Instant::now(),
        )
    };
    assert!(commit(&mut store.research_session(true).unwrap()).is_err());
    assert!(!path.exists());
    let mut session = store.research_session(false).unwrap();
    let blocker = Connection::open(store.path()).unwrap();
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(commit(&mut session).is_err());
    assert!(path.is_file());
    assert!(store.active_fingerprint_blob_hashes().unwrap().is_empty());
    blocker.execute_batch("ROLLBACK").unwrap();
    commit(&mut session).unwrap();
    assert_eq!(
        store.active_fingerprint_blob_hashes().unwrap(),
        [sha].into()
    );
}

#[test]
fn fingerprint_visit_releases_snapshot_before_callback() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let a = create_accepted(store, "first", "close");
    let b = create_accepted(store, "second", "open");
    let fp = fingerprint("config");
    store
        .upsert_fingerprints(&[(a.id, &fp), (b.id, &fp)])
        .unwrap();
    let writer = Connection::open(store.path()).unwrap();
    writer.busy_timeout(std::time::Duration::ZERO).unwrap();
    let mut visited = Vec::new();
    store
        .visit_accepted_fingerprints("config", (3, 2), &[a.id, b.id], |id, actual| {
            visited.push(id);
            assert_fingerprint_eq(&actual, &fp);
            if id == a.id {
                let mut updated = fp.clone();
                updated.data[0] = 42;
                store.upsert_fingerprint(b.id, &updated).unwrap();
                let busy: i32 = writer
                    .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
                    .unwrap();
                assert_eq!(busy, 0, "visitor held a WAL snapshot");
            }
        })
        .unwrap();
    assert_eq!(visited, [a.id, b.id]);
}

#[test]
fn incremental_fingerprint_reads_filter_before_decoding_and_span_chunks() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let a = create_accepted(s, "first", "close");
    let b = create_accepted(s, "second", "open");
    let draft = create(s, "draft", "high", &[]).unwrap();
    let fp = fingerprint("config");
    s.upsert_fingerprints(&[(a.id, &fp), (b.id, &fp), (draft.id, &fp)])
        .unwrap();
    let lookup = |ids: &[i64], shape| {
        let mut found = Vec::new();
        s.visit_accepted_fingerprints("config", shape, ids, |id, actual| {
            assert_fingerprint_eq(&actual, &fp);
            found.push(id);
        })
        .map(|_| found)
    };
    let mut ids: Vec<i64> = (-899..0).collect();
    ids.extend([b.id, a.id, draft.id, a.id, -1]);
    assert_eq!(lookup(&ids, (3, 2)).unwrap(), [a.id, b.id]);
    assert!(lookup(&[], (3, 2)).unwrap().is_empty());
    assert!(lookup(&ids, (2, 3)).unwrap().is_empty());
    let mut distinct = fp.clone();
    distinct.data[0] = 42;
    s.upsert_fingerprint(a.id, &distinct).unwrap();
    let sha: String = Connection::open(s.path())
        .unwrap()
        .query_row(
            "SELECT blob_sha256 FROM factor_fingerprints WHERE factor_id=?1",
            [a.id],
            |row| row.get(0),
        )
        .unwrap();
    std::fs::write(
        qsuite_storage::blobs::blob_path(&s.blobs_dir(), &sha).unwrap(),
        [0],
    )
    .unwrap();
    assert_eq!(lookup(&[b.id], (3, 2)).unwrap(), [b.id]);
    assert!(lookup(&[a.id], (3, 2)).is_err());
}

#[test]
fn fingerprint_batch_rolls_back_if_a_later_shape_is_invalid() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let a = create_accepted(store, "first", "close");
    let b = create_accepted(store, "second", "open");
    let fp = fingerprint("batch");
    let mut bad = fp.clone();
    bad.data.pop();
    assert!(
        store
            .upsert_fingerprints(&[(a.id, &fp), (b.id, &bad)])
            .is_err()
    );
    assert!(
        store
            .list_accepted_fingerprints("batch")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn fingerprints_reject_shape_mismatches() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let factor = create_accepted(s, "factor", "close");
    let mut fp = fingerprint("config");
    s.upsert_fingerprint(factor.id, &fp).unwrap();
    fp.data.pop();
    assert!(matches!(
        s.upsert_fingerprint(factor.id, &fp),
        Err(FactorServiceError::InvalidInput(_))
    ));

    let conn = Connection::open(s.path()).unwrap();
    for days in [1, 3, i64::MAX] {
        conn.execute("UPDATE factor_fingerprints SET sample_days = ?1", [days])
            .unwrap();
        assert!(matches!(
            s.list_accepted_fingerprints("config"),
            Err(FactorServiceError::Storage(_))
        ));
    }
}

#[test]
fn missing_fingerprints_include_only_accepted_factors_without_the_requested_hash() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let first = create_accepted(s, "first", "close");
    let second = create_accepted(s, "second", "open");
    let third = create_accepted(s, "third", "high");
    create(s, "draft", "low", &[]).unwrap();
    create(s, "rejected", "high + low", &[]).unwrap();
    status(s, "rejected", FactorStatus::Rejected).unwrap();

    s.upsert_fingerprint(first.id, &fingerprint("other"))
        .unwrap();
    s.upsert_fingerprint(second.id, &fingerprint("config"))
        .unwrap();
    let missing = s.list_missing_fingerprint_factors("config").unwrap();
    assert_eq!(
        missing.iter().map(|f| f.id).collect::<Vec<_>>(),
        [first.id, third.id]
    );
    let missing = s.list_missing_fingerprint_factors("other").unwrap();
    assert_eq!(
        missing.iter().map(|f| f.id).collect::<Vec<_>>(),
        [second.id, third.id]
    );
}

#[test]
fn finds_factors_by_hash_regardless_of_status() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let accepted = create_accepted(s, "accepted", "close");
    let draft = create(s, "draft", "open", &["accepted".into()]).unwrap();
    create(s, "rejected", "high", &["draft".into()]).unwrap();
    let rejected = status(s, "rejected", FactorStatus::Rejected).unwrap();
    for expected in [draft, accepted, rejected] {
        let found = s.find_factor_by_hash(&expected.expr_hash).unwrap().unwrap();
        assert_eq!(found.id, expected.id);
        assert_eq!(found.status, expected.status);
        assert_eq!(found.parent_ids, expected.parent_ids);
    }
    assert!(s.find_factor_by_hash("unknown").unwrap().is_none());
}
#[test]
fn creation_validates_identity_and_lineage() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    for name in ["123", "BadName", "a-b"] {
        assert_eq!(create(s, name, "close", &[]).unwrap_err().exit_code(), 1);
    }
    let a = create(s, "a", "close", &[]).unwrap();
    let dup = s
        .test_create_factor(CreateFactorInput {
            expr_toml: &formula("renamed", " close "),
            name: None,
            description: None,
            parents: &[],
            source: FactorSource::Llm,
            source_model: None,
        })
        .unwrap_err();
    assert_eq!(dup.exit_code(), 2);
    assert_eq!(
        dup,
        FactorServiceError::DuplicateFactor {
            existing_id: a.id,
            equivalence: qsuite_factor::ExprEquivalence::Exact,
        }
    );
    let dup = create(s, "a", "open", &[]).unwrap_err();
    assert_eq!(dup.exit_code(), 2);
    assert_eq!(
        dup,
        FactorServiceError::DuplicateName {
            existing_id: a.id,
            name: "a".into()
        }
    );
    let b = create(s, "b", "open", &["a".into()]).unwrap();
    assert_eq!(b.parent_ids, [a.id]);
    assert!(matches!(
        create(s, "c", "high", &["missing".into()]),
        Err(FactorServiceError::NotFound(_))
    ));
    let c = create(s, "c", "high", &["b".into(), a.id.to_string(), "a".into()]).unwrap();
    assert_eq!(c.parent_ids, [a.id, b.id]);
    assert!(c.parent_ids.iter().all(|&id| id < c.id));
    assert_eq!(s.get_factor(" c ").unwrap().id, c.id);
    for target in ["", "0", "9223372036854775808", "-1"] {
        assert!(TargetRef::parse(target).is_err());
    }
}
#[test]
fn lifecycle_and_idempotent_archival() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let a = create(s, "alpha", "close", &[]).unwrap();
    for next in [FactorStatus::Accepted, FactorStatus::Evaluated] {
        let err = status(s, "alpha", next).unwrap_err();
        assert_eq!(err.exit_code(), 1);
        assert!(matches!(
            err,
            FactorServiceError::InvalidStatusTransition(_)
        ));
    }
    let mut eval = report(&a, "all-stock");
    let (factor, id) = s.save_factor_eval("alpha", &eval).unwrap();
    assert_eq!(factor.status, FactorStatus::Evaluated);
    eval.portfolio.ir = Some(1.5);
    eval.yearly_breakdown.clear();
    assert_eq!(s.save_factor_eval("alpha", &eval).unwrap().1, id);
    let detail = s.get_factor_detail("alpha").unwrap();
    assert_eq!(detail.evals.len(), 1);
    assert_eq!(detail.evals[0].ir.unwrap().to_bits(), 1.5_f64.to_bits());
    let json: String = Connection::open(s.path())
        .unwrap()
        .query_row(
            "SELECT detail_json FROM factor_evals WHERE id=?1",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        serde_json::from_str::<StoredEvalDetail>(&json)
            .unwrap()
            .yearly_breakdown
            .is_empty()
    );
    status(s, "alpha", FactorStatus::Accepted).unwrap();
    assert_eq!(
        s.save_factor_eval("alpha", &report(&a, "all-etf"))
            .unwrap()
            .0
            .status,
        FactorStatus::Accepted
    );
    let b = create(s, "beta", "open", &[]).unwrap();
    let rejected = status(s, "beta", FactorStatus::Rejected).unwrap();
    assert_eq!(rejected.status_note.as_deref(), Some("reviewed"));
    assert_eq!(
        s.save_factor_eval("beta", &report(&b, "all-etf"))
            .unwrap()
            .0
            .status,
        FactorStatus::Rejected
    );
    assert!(matches!(
        s.save_factor_eval("beta", &eval),
        Err(FactorServiceError::Storage(_))
    ));
}

#[test]
fn research_metrics_filter_before_pagination_and_preview_with_legacy_rows() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let a = create_accepted(s, "alpha", "open");
    let b = create_accepted(s, "beta", "high");
    let c = create_accepted(s, "gamma", "low");
    let old = create_accepted(s, "legacy", "close");
    for (f, size, rank) in [(&a, -1., 0.9), (&b, -0.25, 0.035), (&c, 0.2, 0.04)] {
        let mut r = report(f, "stocks");
        r.portfolio.margin_bps = Some(15.);
        r.research = Some(ResearchMetrics {
            rank_ic_5d: Some(rank),
            ic_decay_5d: Some(1.4),
            top5_ann_excess: Some(0.15),
            top5_one_sided_turnover_5d: Some(0.3),
            coverage: Some(0.75),
            tie_ratio: Some(0.3),
            corr_size: Some(size),
            ..Default::default()
        });
        s.save_factor_eval(&f.id.to_string(), &r).unwrap();
    }
    let spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "priority":"rank_ic_5d", "min_abs_rank_ic_5d":0.035,"min_ic_decay_5d":1.4,
        "min_margin_bps":15.0,"min_coverage":0.75,"max_tie_ratio":0.3,
        "min_corr_size":-0.25,"min_top5_ann_excess":0.15,"max_top5_one_sided_turnover_5d":0.3
    }))
    .unwrap();
    let wire = serde_json::to_vec(&spec).unwrap();
    let decoded: FactorSetFilterSpec = serde_json::from_slice(&wire).unwrap();
    assert_eq!(decoded, spec);
    let items = s.preview_study_factor_set(None, &decoded).unwrap().items;
    let raw = serde_json::to_vec(&items).unwrap();
    let roundtrip: Vec<FactorSetItemSummary> = serde_json::from_slice(&raw).unwrap();
    assert_eq!(roundtrip, items);
    assert_eq!(
        items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
        [c.id, b.id]
    );
    let query = ListFactorsQuery {
        research: spec.research.clone(),
        sort: "rank_ic_5d".parse().unwrap(),
        limit: 1,
        offset: 1,
        ..Default::default()
    };
    let page = s.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(page.items[0].factor.id, b.id);
    assert_eq!(
        page.items[0].eval.as_ref().unwrap().research,
        items[1].research
    );
    let bad = ResearchFilter {
        min_corr_size: Some(0.5),
        max_abs_corr_size: Some(0.1),
        ..Default::default()
    };
    assert!(
        s.list_factors(&ListFactorsQuery {
            research: bad,
            ..Default::default()
        })
        .is_err()
    );
    let study = s.resolve_study(None).unwrap();
    let missing = ListFactorsQuery {
        segment_seq: Some(study.current_segment_seq),
        missing_research_after: Some(c.id),
        ..Default::default()
    };
    let page = s.list_factors_page(&missing).unwrap();
    assert_eq!(page.total, 1);
    let e = page.items[0].eval.as_ref().unwrap();
    let target = BackfillTarget {
        eval_id: e.id,
        evaluated_at: e.evaluated_at.clone(),
        eval_config_hash: e.eval_config_hash.clone(),
    };
    let mut r = report(&old, "stocks");
    r.research = Some(items[0].research);
    r.portfolio.ir = Some(99.);
    let write = |seq, target: &BackfillTarget| {
        s.write_tx(|tx| FactorService::backfill_research_in(tx, study.id, seq, old.id, target, &r))
    };
    let seq = study.current_segment_seq;
    assert!(write(seq + 1, &target).is_err());
    let stale = BackfillTarget {
        evaluated_at: "stale".into(),
        ..target.clone()
    };
    assert!(write(seq, &stale).is_err());
    write(seq, &target).unwrap();
    assert!(write(seq, &target).is_err());
    assert!(s.list_factors(&missing).unwrap().is_empty());
    let final_eval = &s.get_factor_detail("legacy").unwrap().evals[0];
    assert_eq!(final_eval.ir, Some(1.));
    assert_eq!(final_eval.research, items[0].research);
}

#[test]
fn leaderboard_and_related_evaluations() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    let a = create(s, "a", "close", &[]).unwrap();
    let b = create(s, "b", "open", &["a".into()]).unwrap();
    let c = create(s, "c", "high", &["a".into(), "b".into()]).unwrap();
    s.save_factor_eval("a", &report(&a, "stocks")).unwrap();
    let mut other = report(&b, "stocks");
    other.portfolio.ir = Some(2.0);
    other.portfolio.fitness = Some(2.0);
    other.rank_ic.ir = Some(0.6);
    other.rank_ic.annualized_ir = Some(0.2);
    s.save_factor_eval("b", &other).unwrap();
    for (sort, ids) in [
        (FactorSortField::Id, [a.id, b.id, c.id]),
        (FactorSortField::Ir, [b.id, a.id, c.id]),
        (FactorSortField::Fitness, [a.id, b.id, c.id]),
        (FactorSortField::RankIcIr, [b.id, a.id, c.id]),
    ] {
        let rows = s
            .list_factors(&ListFactorsQuery {
                sort,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(rows.iter().map(|r| r.factor.id).collect::<Vec<_>>(), ids);
        assert!(rows.last().unwrap().eval.is_none());
    }
    let newer = s.save_factor_eval("a", &report(&a, "etfs")).unwrap().1;
    let query = ListFactorsQuery {
        status: Some(FactorStatus::Evaluated),
        universe: Some("stocks".into()),
        limit: 1,
        ..Default::default()
    };
    let rows = s.list_factors(&query).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].eval.as_ref().unwrap().universe, "stocks");
    assert!(
        s.list_factors(&ListFactorsQuery {
            status: Some(FactorStatus::Draft),
            ..query
        })
        .unwrap()
        .is_empty()
    );
    let detail = s.get_factor_detail("a").unwrap();
    assert_eq!(
        detail
            .evals
            .iter()
            .map(|e| e.universe.as_str())
            .collect::<Vec<_>>(),
        ["etfs", "stocks"]
    );
    assert_eq!(detail.evals[0].id, newer);
    assert_eq!(
        detail.children.iter().map(|f| f.id).collect::<Vec<_>>(),
        [b.id, c.id]
    );
    assert!(detail.children[1].ir.is_none());
    let parents = s.get_factor_detail("c").unwrap().parents;
    assert_eq!(
        parents.iter().map(|f| f.id).collect::<Vec<_>>(),
        [a.id, b.id]
    );
    assert_eq!(parents[0].universe.as_deref(), Some("etfs"));
    assert_eq!(parents[1].ir.unwrap().to_bits(), 2.0_f64.to_bits());
}

#[test]
fn lists_factors_by_timestamp_and_filters_by_source_and_since() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let midnight = "2025-01-02T00:00:00Z";
    let latest_creation = "2025-01-03T00:00:01Z";
    let latest_update = "2025-01-04T00:00:00Z";
    for (name, expr, source, created_at, updated_at) in [
        (
            "a",
            "close",
            FactorSource::Manual,
            latest_creation,
            latest_update,
        ),
        ("b", "open", FactorSource::Llm, midnight, midnight),
        ("c", "high", FactorSource::Llm, midnight, latest_update),
        (
            "d",
            "low",
            FactorSource::Manual,
            "2025-01-01T23:59:59Z",
            "2025-01-03T00:00:00Z",
        ),
    ] {
        let factor = store
            .test_create_factor(CreateFactorInput {
                expr_toml: &formula("signal", expr),
                name: Some(name),
                description: None,
                parents: &[],
                source,
                source_model: None,
            })
            .unwrap();
        Connection::open(store.path())
            .unwrap()
            .execute(
                "UPDATE factors SET created_at=?1, updated_at=?2 WHERE id=?3",
                rusqlite::params![created_at, updated_at, factor.id],
            )
            .unwrap();
    }
    let ids = |query| {
        store
            .list_factors(&query)
            .unwrap()
            .into_iter()
            .map(|row| row.factor.id)
            .collect::<Vec<_>>()
    };
    for (sort, expected) in [
        (FactorSortField::CreatedAt, [1, 3, 2, 4]),
        (FactorSortField::UpdatedAt, [3, 1, 4, 2]),
    ] {
        assert_eq!(
            ids(ListFactorsQuery {
                sort,
                ..Default::default()
            }),
            expected
        );
    }
    for (source, expected) in [(FactorSource::Manual, [1, 4]), (FactorSource::Llm, [2, 3])] {
        assert_eq!(
            ids(ListFactorsQuery {
                source: Some(source),
                ..Default::default()
            }),
            expected
        );
    }
    assert_eq!(
        ids(ListFactorsQuery {
            since: Some("2025-01-02".into()),
            ..Default::default()
        }),
        [1, 2, 3]
    );
    assert_eq!(
        ids(ListFactorsQuery {
            since: Some("2025-01-03T08:00:01.500+08:00".into()),
            ..Default::default()
        }),
        [1]
    );
    assert_eq!(
        ids(ListFactorsQuery {
            source: Some(FactorSource::Llm),
            since: Some("2025-01-02".into()),
            sort: FactorSortField::CreatedAt,
            limit: 1,
            ..Default::default()
        }),
        [3]
    );
}

#[test]
fn factor_page_handles_missing_and_empty_databases() {
    let missing = Fixture::empty_dir();
    assert!(
        FactorService::open_read_only_if_exists(missing.join("factors.db"), &Default::default())
            .unwrap()
            .is_none()
    );
    assert!(!missing.exists());
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let check_empty = || {
        let page = store
            .list_factors_page(&ListFactorsQuery::default())
            .unwrap();
        assert!(page.items.is_empty());
        assert_eq!(page.total, 0);
        assert!(page.universes.is_empty());
        assert_eq!(page.status_counts, FactorStatusCounts::default());
    };
    check_empty();
}

#[test]
fn llm_source_model_is_stored_and_searchable() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    for (name, expr, model) in [("signal_a", "open", "glm-5.4"), ("signal_b", "high", "   ")] {
        let factor = store
            .test_create_factor(CreateFactorInput {
                name: Some(name),
                description: None,
                expr_toml: &formula("signal", expr),
                parents: &[],
                source: FactorSource::Llm,
                source_model: Some(model),
            })
            .unwrap();
        let expected = (name == "signal_a").then_some("glm-5.4");
        assert_eq!(factor.source_model.as_deref(), expected);
        assert_eq!(
            store.get_factor(name).unwrap().source_model.as_deref(),
            expected
        );
    }
    let page = store
        .list_factors_page(&ListFactorsQuery {
            query: Some("glm".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(
        page.items[0].factor.source_model.as_deref(),
        Some("glm-5.4")
    );
}

#[test]
fn v7_backfills_only_llm_factors_from_the_earliest_attempt() {
    use qsuite_storage::sqlite::migrate;
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..6]).unwrap();
    db.execute_batch(
        "INSERT INTO factors (id,expr_toml,expr_hash,status,source,created_at,updated_at) VALUES
         (1,'a','hash1','draft','llm','start','end'),
         (2,'b','hash2','draft','manual','start','end'),
         (3,'c','hash3','draft','llm','start','end');
         INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at) VALUES
         (1,'later','endpoint','hash','','completed','start','end'),
         (2,'glm-5.4','endpoint','hash','','completed','start','end');
         INSERT INTO mining_attempts (id,run_id,round_no,candidate_index,factor_id,raw_expr_toml,outcome,diagnostic_json,created_at) VALUES
         (1,2,1,0,1,'a','accepted','{}','start'),
         (2,1,1,0,1,'a','hash_dup','{}','end'),
         (3,1,1,1,2,'b','hash_dup','{}','end');"
    ).unwrap();
    migrate_factor_namespace(&mut db).unwrap();
    let models = db
        .prepare("SELECT source_model FROM factors ORDER BY id")
        .unwrap()
        .query_map([], |row| row.get::<_, Option<String>>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(models, [Some("glm-5.4".to_owned()), None, None]);
}

#[test]
fn factor_page_filters_and_sorts_with_global_counts() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    seed_test_study(store, "page", true);
    let alpha = store
        .test_create_factor(CreateFactorInput {
            name: Some("alpha_beta"),
            description: Some(r"Gain 10% on Test\Path"),
            expr_toml: &formula("signal", "open"),
            parents: &[],
            source: FactorSource::Llm,
            source_model: None,
        })
        .unwrap();
    let other = create(store, "alphaxbeta", "high", &[]).unwrap();
    let draft = create(store, "draft", "low", &[]).unwrap();
    let rejected = create(store, "rejected", "close", &[]).unwrap();
    let mut alpha_eval = report(&alpha, "stocks");
    alpha_eval.portfolio.ir = Some(3.0);
    store.save_factor_eval("alpha_beta", &alpha_eval).unwrap();
    store
        .save_factor_eval("alphaxbeta", &report(&other, "stocks"))
        .unwrap();
    status(store, "alpha_beta", FactorStatus::Accepted).unwrap();
    status(store, "rejected", FactorStatus::Rejected).unwrap();
    store.advance_study("page").unwrap();
    let mut etfs = report(&alpha, "etfs");
    etfs.config.start_date = "2026-01-02".parse().unwrap();
    etfs.config.end_date = etfs.config.start_date;
    etfs.config.data_latest_date = etfs.config.end_date;
    store.save_factor_eval("alpha_beta", &etfs).unwrap();
    let counts = FactorStatusCounts {
        total: 4,
        draft: 1,
        evaluated: 1,
        accepted: 1,
        rejected: 1,
    };

    let draft_id = draft.id.to_string();
    for (keyword, expected) in [
        (" ALPHA_BETA ", vec![alpha.id]),
        (" 10% ", vec![alpha.id]),
        ("%", vec![alpha.id]),
        (r"test\path", vec![alpha.id]),
        ("HIGH", vec![other.id]),
        (draft_id.as_str(), vec![draft.id]),
        (" ", vec![alpha.id, other.id, draft.id, rejected.id]),
    ] {
        let page = store
            .list_factors_page(&ListFactorsQuery {
                query: Some(keyword.into()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.total, expected.len(), "{keyword:?}");
        let ids: Vec<_> = page.items.iter().map(|item| item.factor.id).collect();
        assert_eq!(ids, expected, "{keyword:?}");
        assert_eq!(page.status_counts, counts);
        assert_eq!(page.universes, ["etfs", "stocks"]);
    }

    let mut query = ListFactorsQuery {
        kind: Some(FactorKind::Expr),
        status: Some(FactorStatus::Accepted),
        source: Some(FactorSource::Llm),
        universe: Some("stocks".into()),
        sort: FactorSortField::Ir,
        limit: 1,
        ..Default::default()
    };
    let page = store.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].factor.id, alpha.id);
    assert_eq!(page.items[0].eval.as_ref().unwrap().universe, "stocks");
    assert_eq!(page.status_counts, counts);
    assert_eq!(page.universes, ["etfs", "stocks"]);
    assert_eq!(
        store
            .list_factors_page(&ListFactorsQuery {
                kind: Some(FactorKind::Lgbm),
                ..query.clone()
            })
            .unwrap()
            .total,
        0
    );

    query.status = None;
    query.source = None;
    assert_eq!(
        store.list_factors_page(&query).unwrap().items[0].factor.id,
        alpha.id
    );
    query.offset = 1;
    let page = store.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 2);
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].factor.id, other.id);
    assert_eq!(store.list_factors(&query).unwrap()[0].factor.id, other.id);
    query.offset = 2;
    let page = store.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 2);
    assert!(page.items.is_empty());
}

#[test]
fn full_factor_detail_reads_expression_eval_details() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let factor = create(store, "alpha", "open", &[]).unwrap();
    let mut eval = report(&factor, "stocks");
    eval.quantiles = Some(QuantileSummary {
        buckets: std::array::from_fn(|index| QuantileBucketMetrics {
            label: format!("Q{}", index + 1),
            ann_excess_return: 0.1,
            ir: Some(1.0),
        }),
        top_bottom_spread_ann: 0.2,
        monotonicity: Some(0.5),
    });
    let (_, eval_id) = store.save_factor_eval("alpha", &eval).unwrap();
    let full = store.get_factor_full_detail("alpha").unwrap();
    assert_eq!(full.factor.id, factor.id);
    assert!(full.lgbm_spec.is_none());
    assert_eq!(full.evals.len(), 1);
    assert_eq!(full.evals[0].summary.id, eval_id);
    assert_eq!(full.evals[0].detail.yearly_breakdown[0].year, 2025);
    let quantiles = full.evals[0].detail.quantiles.as_ref().unwrap();
    assert_eq!(quantiles.buckets[4].label, "Q5");
    assert_eq!(quantiles.top_bottom_spread_ann, 0.2);
}

#[test]
fn update_factor_edits_and_clears_metadata_and_validates_changes() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let factor = create(store, "first", "open", &[]).unwrap();
    let other = create(store, "second", "high", &[]).unwrap();
    let updated = store
        .update_factor(UpdateFactorInput {
            target: "first",
            status: None,
            name: Some(Some("renamed")),
            description: Some(Some("description")),
            status_note: Some(Some("note")),
        })
        .unwrap();
    assert_eq!(updated.id, factor.id);
    assert_eq!(updated.status, FactorStatus::Draft);
    assert_eq!(updated.name.as_deref(), Some("renamed"));
    assert_eq!(updated.description.as_deref(), Some("description"));
    assert_eq!(updated.status_note.as_deref(), Some("note"));

    let updated = store
        .update_factor(UpdateFactorInput {
            target: "renamed",
            status: None,
            name: None,
            description: Some(Some("revised description")),
            status_note: None,
        })
        .unwrap();
    assert_eq!(updated.name.as_deref(), Some("renamed"));
    assert_eq!(updated.description.as_deref(), Some("revised description"));
    assert_eq!(updated.status_note.as_deref(), Some("note"));
    for status in [FactorStatus::Accepted, FactorStatus::Evaluated] {
        assert!(matches!(
            store.update_factor(UpdateFactorInput {
                target: "renamed",
                status: Some(status),
                name: None,
                description: None,
                status_note: None,
            }),
            Err(FactorServiceError::InvalidStatusTransition(_))
        ));
    }
    assert!(matches!(
        store.update_factor(UpdateFactorInput {
            target: "renamed",
            status: Some(FactorStatus::Rejected),
            name: Some(Some("second")),
            description: None,
            status_note: None,
        }),
        Err(FactorServiceError::DuplicateName { existing_id, .. }) if existing_id == other.id
    ));
    let cleared = store
        .update_factor(UpdateFactorInput {
            target: "renamed",
            status: None,
            name: Some(None),
            description: Some(None),
            status_note: Some(None),
        })
        .unwrap();
    assert_eq!(cleared.status, FactorStatus::Draft);
    assert_eq!(cleared.name, None);
    assert_eq!(cleared.description, None);
    assert_eq!(cleared.status_note, None);
}

#[test]
fn rejects_invalid_since_without_a_database() {
    let dir = Fixture::empty_dir();
    assert!(
        FactorService::open_read_only_if_exists(
            dir.join("factors.db"),
            &qsuite_storage::sqlite::SqliteConfig::default(),
        )
        .unwrap()
        .is_none()
    );
    assert!(!dir.exists());
    let fixture = Fixture::empty();
    for since in [
        "",
        "2025-1-02",
        "2025-01-2 ",
        "2025-02-29",
        "2025-01-02T00:00:00",
    ] {
        let result = fixture.store.list_factors(&ListFactorsQuery {
            since: Some(since.into()),
            ..Default::default()
        });
        assert!(
            matches!(result, Err(FactorServiceError::InvalidInput(_))),
            "{since:?}: {result:?}"
        );
    }
}

#[test]
fn v2_migrates_and_persists_mining_audit() {
    let dir = Fixture::empty_dir();
    let conn = legacy_db_at(&dir, 2);
    conn.execute_batch("INSERT INTO factors(id,name,expr_toml,expr_hash,status,source,created_at,updated_at) VALUES(1,'legacy','expr','hash','accepted','manual','start','end');").unwrap();
    let fp = fingerprint("config");
    use std::io::Write;
    let mut writer = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
    writer
        .write_all(&fp.data.iter().map(|&x| x as u8).collect::<Vec<_>>())
        .unwrap();
    conn.execute(
        "INSERT INTO factor_fingerprints VALUES(1,1,?,?,?,?,?,?,?,?,?,?,'start')",
        rusqlite::params![
            fp.fp_config_hash.as_str(),
            fp.data_latest_date.to_string(),
            fp.start_date.to_string(),
            fp.end_date.to_string(),
            fp.universe,
            fp.neutralize.to_string(),
            fp.sample_days,
            fp.security_count,
            fp.coverage_ratio,
            writer.finish().unwrap()
        ],
    )
    .unwrap();
    let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
    let fixture = Fixture { dir, store };
    let store = &fixture.store;
    let legacy = store.get_factor("legacy").unwrap();
    let check_fingerprint = || {
        let rows = store.list_accepted_fingerprints("config").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, legacy.id);
        assert_fingerprint_eq(&rows[0].1, &fp);
    };
    check_fingerprint();
    assert!(store.list_mining_attempts(1).unwrap().is_empty());
    assert!(
        store
            .list_recent_mining_attempts_in_arena(1, 1)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .list_rejected_avoid_candidates_in_arena(1, 1)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        store.get_mining_run(1),
        Err(FactorServiceError::NotFound(_))
    ));
    let range = test_range(store, "v2_range");
    let run = store
        .create_mining_run_in_arena(
            range.id,
            CreateMiningRunInput {
                model: "mock",
                endpoint: "http://localhost",
                config_hash: "hash",
                config_toml: "config",
            },
        )
        .unwrap();
    assert_eq!(run.status, MiningRunStatus::Running);
    assert_eq!(run.rounds_completed, 0);
    assert_eq!(store.get_mining_run(run.id).unwrap(), run);
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    check_fingerprint();
    assert!(
        conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE name='idx_mining_attempts_run')",
            [],
            |row| row.get::<_, bool>(0)
        )
        .unwrap()
    );

    let input = |round_no, outcome| CreateMiningAttemptInput {
        run_id: run.id,
        round_no,
        candidate_index: 0,
        factor_id: None,
        expr_hash: None,
        canonical_hash: None,
        hypothesis: Some("test"),
        raw_expr_toml: "invalid TOML",
        repair_count: 2,
        outcome,
        diagnostic_json: r#"{"error":"syntax"}"#,
    };
    let second = store
        .record_mining_attempt(input(2, MiningOutcome::TypeError))
        .unwrap();
    let first = store
        .record_mining_attempt(input(1, MiningOutcome::ParseError))
        .unwrap();
    assert_eq!(first.repair_count, 2);
    assert_eq!(first.hypothesis.as_deref(), Some("test"));
    assert_eq!(first.raw_expr_toml, "invalid TOML");
    assert_eq!(first.diagnostic_json, r#"{"error":"syntax"}"#);
    assert_eq!(store.list_mining_attempts(run.id).unwrap(), [first, second]);
    let mut invalid = input(3, MiningOutcome::Accepted);
    invalid.run_id += 1;
    assert!(store.record_mining_attempt(invalid).is_err());

    let updated = store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: MiningRunStatus::Completed,
            rounds_completed: 2,
            total_generated: 2,
            total_accepted: 0,
            prompt_tokens: 200,
            completion_tokens: 30,
        })
        .unwrap();
    assert_eq!(updated.status, MiningRunStatus::Completed);
    assert_eq!(updated.rounds_completed, 2);
    assert_eq!(updated.total_generated, 2);
    assert_eq!(
        (updated.prompt_tokens, updated.completion_tokens),
        (200, 30)
    );
    assert_eq!(updated.started_at, run.started_at);
    assert_eq!(store.get_mining_run(run.id).unwrap(), updated);
}

#[test]
fn migrates_v4_and_archives_lgbm_factor() {
    use qsuite_factor_types::combine::{
        CombineConfig, CombineFactorMeta, CombineReport, FeatureImportanceRow, FoldSummary,
    };

    let dir = Fixture::empty_dir();
    let db_path = dir.join("factors.db");
    assert!(
        FactorService::open_read_only_if_exists(&db_path, &Default::default())
            .unwrap()
            .is_none()
    );
    assert!(!dir.exists());

    std::fs::create_dir_all(&dir).unwrap();
    let mut conn = Connection::open(&db_path).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..4]).unwrap();
    conn.execute(
        "INSERT INTO factors (id, name, expr_toml, expr_hash, status, source, created_at, updated_at)
         VALUES (7, 'legacy', 'legacy definition', 'legacy_hash', 'draft',
                 'manual', '2025-01-02', '2025-01-02')",
        [],
    ).unwrap();
    conn.execute_batch(
        "INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
         VALUES (1,'mock','http://localhost','hash','','completed','started','updated');
         INSERT INTO mining_messages (run_id,round_no,seq,role,content,created_at)
         VALUES (1,1,1,'assistant','legacy reply','created');",
    )
    .unwrap();
    assert_eq!(factor_version(&conn), 4);
    let fixture = Fixture {
        store: FactorService::open_pool_default(&db_path).unwrap(),
        dir,
    };
    let store = &fixture.store;
    let query = ListFactorsQuery {
        kind: Some(FactorKind::Lgbm),
        ..Default::default()
    };

    let legacy = store.get_factor("legacy").unwrap();
    assert_eq!(legacy.kind, FactorKind::Expr);
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    let messages = store.list_mining_messages(1).unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].content, "legacy reply");
    assert!(store.list_factors(&query).unwrap().is_empty());
    let momentum = create(store, "momentum", "open", &[]).unwrap();
    let mut eval = report(&legacy, "000300.SH");
    eval.expr_hash = "combined".into();
    let date = eval.config.start_date;
    let combo = CombineReport {
        combo_hash: "combined".into(),
        factors: vec![
            CombineFactorMeta {
                id: Some(legacy.id),
                name: "legacy".into(),
                expr_hash: legacy.expr_hash.clone(),
                warmup_days: 1,
            },
            CombineFactorMeta {
                id: Some(momentum.id),
                name: "momentum".into(),
                expr_hash: momentum.expr_hash.clone(),
                warmup_days: 5,
            },
        ],
        extra_factors: vec![],
        combine_config: CombineConfig {
            train_window: 20,
            ..Default::default()
        },
        eval,
        folds: vec![FoldSummary {
            pool: None,
            fold_index: 0,
            slice_seq: None,
            train_start: date,
            train_end: date,
            valid_start: Some(date),
            valid_end: Some(date),
            pred_start: date,
            pred_end: date,
            train_samples: 12,
            valid_samples: 6,
            pred_samples: 7,
            iterations_run: 8,
            best_iteration: 4,
            best_valid_loss: Some(0.25),
            neutralize_fallbacks: 0,
            member_best_iterations: Vec::new(),
            selected_alpha: None,
            active_features: None,
        }],
        feature_importance: vec![FeatureImportanceRow {
            active_folds: 1,
            total_folds: 1,
            factor_id: Some(legacy.id),
            name: "legacy".into(),
            expr_hash: legacy.expr_hash.clone(),
            gain: 10.0,
            gain_share: 1.0,
            split: 5.0,
            split_share: 1.0,
            mean_coef: None,
            coef_std: None,
            is_extra: false,
        }],
        fold_models: Vec::new(),
        oos_predicted_cells: 7,
    };

    let parents = [legacy.id, momentum.id];
    let snapshots = [
        LgbmInputFactorSnapshot {
            id: Some(legacy.id),
            name: "legacy".into(),
            expr_hash: legacy.expr_hash,
            warmup_days: 1,
            expr_toml: legacy.expr_toml.clone().unwrap_or_default(),
        },
        LgbmInputFactorSnapshot {
            id: Some(momentum.id),
            name: "momentum".into(),
            expr_hash: momentum.expr_hash,
            warmup_days: 5,
            expr_toml: momentum.expr_toml.clone().unwrap_or_default(),
        },
    ];
    let model_sha = "a".repeat(64);
    let input = |name, parent_ids, report| CreateLgbmFactorInput {
        factor_set_id: None,
        base_factor_id: None,
        name,
        description: Some("walk forward"),
        parent_ids,
        train_min_list_days: 30,
        input_factors: &snapshots,
        extra_factors: &[],
        model_blob_sha256: &model_sha,
        report,
    };

    assert!(matches!(
        store.create_lgbm_factor(input(Some("Invalid"), &parents, &combo)),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        store.create_lgbm_factor(input(Some("missing_parent"), &[999], &combo)),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let (factor, eval_id) = store
        .create_lgbm_factor(input(Some("lgbm_v1"), &parents, &combo))
        .unwrap();
    assert_eq!(factor.kind, FactorKind::Lgbm);
    let invalid =
        FactorServiceError::InvalidInput("curation applies only to expression factors".into());
    assert_eq!(store.get_factor_curation("lgbm_v1").unwrap_err(), invalid);
    assert_eq!(
        store.get_factor_curation_detail("lgbm_v1").unwrap_err(),
        invalid
    );
    assert_eq!(
        store.set_curation_override("lgbm_v1", None).unwrap_err(),
        invalid
    );
    assert_eq!(factor.status, FactorStatus::Evaluated);
    assert_eq!(factor.source, FactorSource::Combine);
    assert_eq!(factor.parent_ids, parents);
    assert!(factor.expr_toml.is_none());
    let listed = store.list_factors(&query).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].factor.id, factor.id);
    assert_eq!(listed[0].eval.as_ref().unwrap().id, eval_id);
    let page = store.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].factor.id, factor.id);
    assert_eq!(page.status_counts.total, 1);
    assert_eq!(page.status_counts.evaluated, 1);
    assert_eq!(
        store
            .list_factors_page(&ListFactorsQuery {
                kind: Some(FactorKind::Expr),
                ..Default::default()
            })
            .unwrap()
            .status_counts
            .total,
        2
    );

    let detail = store.get_factor_detail("lgbm_v1").unwrap();
    assert_eq!(detail.factor.description.as_deref(), Some("walk forward"));
    assert!(detail.parents.iter().all(|p| p.kind == FactorKind::Expr));
    assert_eq!(
        store.get_factor_detail("legacy").unwrap().children[0].kind,
        FactorKind::Lgbm
    );
    let spec = detail.lgbm_spec.unwrap();
    assert_eq!(spec.oos_predicted_cells, 7);
    assert_eq!(spec.train_universe, combo.eval.config.universe);
    assert_eq!(spec.train_benchmark, combo.eval.config.benchmark);
    assert_eq!(spec.train_min_list_days, 30);
    assert_eq!(spec.combine_config.train_window, 20);
    assert_eq!(spec.input_factors[1].expr_toml, snapshots[1].expr_toml);
    assert_eq!(spec.model_blob_sha256, model_sha);
    assert_eq!(spec.folds, combo.folds);
    assert_eq!(spec.feature_importance, combo.feature_importance);
    let full = store.get_factor_full_detail("lgbm_v1").unwrap();
    assert_eq!(full.evals[0].summary.id, eval_id);
    assert_eq!(full.evals[0].detail.yearly_breakdown[0].year, 2025);
    assert_eq!(full.lgbm_spec.unwrap().model_blob_sha256, model_sha);

    assert!(matches!(
        store.create_lgbm_factor(input(Some("lgbm_v1"), &parents, &combo)),
        Err(FactorServiceError::DuplicateName { existing_id, .. }) if existing_id == factor.id
    ));
    assert!(matches!(
        store.create_lgbm_factor(input(None, &parents, &combo)),
        Err(FactorServiceError::DuplicateExprHash { existing_id, .. }) if existing_id == factor.id
    ));
    let lgbm_parent = [factor.id];
    assert!(matches!(
        store.create_lgbm_factor(input(None, &lgbm_parent, &combo)),
        Err(FactorServiceError::InvalidInput(_))
    ));
    status(store, "lgbm_v1", FactorStatus::Accepted).unwrap();
    let mut refreshed_report = combo.eval.clone();
    refreshed_report.eval_config_hash = "different_config".into();
    let (evaluated, refreshed) = store
        .save_factor_eval("lgbm_v1", &refreshed_report)
        .unwrap();
    assert_eq!(evaluated.status, FactorStatus::Accepted);
    assert_ne!(refreshed, eval_id);
    assert_eq!(store.get_factor_detail("lgbm_v1").unwrap().evals.len(), 2);

    let mismatched = CombineReport {
        combo_hash: "mismatch".into(),
        ..combo.clone()
    };
    assert!(
        store
            .create_lgbm_factor(input(Some("bad_eval"), &parents, &mismatched))
            .is_err()
    );
    assert!(matches!(
        store.get_factor("bad_eval"),
        Err(FactorServiceError::NotFound(_))
    ));
    assert_eq!(store.list_factors(&query).unwrap().len(), 1);
}

fn test_range(store: &FactorService, name: &str) -> MiningArenaRecord {
    if let Ok(detail) = store.get_mining_arena(name) {
        return detail.arena;
    }
    store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2025-12-31",
            ..Default::default()
        })
        .unwrap()
}

fn mining_run(store: &FactorService) -> i64 {
    let range = test_range(store, "default_range");
    store
        .create_mining_run_in_arena(
            range.id,
            CreateMiningRunInput {
                model: "mock",
                endpoint: "http://localhost",
                config_hash: "hash",
                config_toml: "",
            },
        )
        .unwrap()
        .id
}

fn mining_factor_in_range(
    store: &FactorService,
    arena_id: i64,
    expr: &str,
    state: FactorStatus,
) -> FactorRecord {
    let factor = store
        .test_create_global_factor(
            "cn_a",
            CreateFactorInput {
                name: None,
                expr_toml: &format!("[steps]\noutput = '{expr}'\n"),
                description: None,
                parents: &[],
                source: FactorSource::Llm,
                source_model: None,
            },
            Some(arena_id),
            false,
        )
        .unwrap();
    let target = factor.id.to_string();
    let rf_status = if state == FactorStatus::Accepted {
        MiningArenaFactorStatus::Accepted
    } else {
        MiningArenaFactorStatus::Rejected
    };
    let (rec, eval_id) = store
        .save_factor_eval_in_arena(arena_id, &target, &report(&factor, "000300.SH"))
        .unwrap();
    store
        .write_tx(|tx| {
            FactorService::upsert_mining_arena_factor_in(
                tx,
                arena_id,
                rec.id,
                eval_id,
                rf_status,
                None,
                MiningArenaFactorOrigin::Llm,
            )
        })
        .unwrap();
    store.get_factor_in_arena(arena_id, &target).unwrap()
}

#[test]
fn v3_migration_preserves_runs_with_empty_conversations() {
    let dir = Fixture::empty_dir();
    let conn = legacy_db_at(&dir, 3);
    conn.execute_batch("INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at) VALUES(1,'mock','http://localhost','hash','','running','start','end');").unwrap();
    let run_id = 1;
    let run = MiningRunRecord {
        id: 1,
        mining_arena_id: 1,
        model: "mock".into(),
        endpoint: "http://localhost".into(),
        config_hash: "hash".into(),
        config_toml: String::new(),
        status: MiningRunStatus::Running,
        started_at: "start".into(),
        updated_at: "end".into(),
        rounds_completed: 0,
        total_generated: 0,
        total_accepted: 0,
        prompt_tokens: 0,
        completion_tokens: 0,
    };
    assert_eq!(factor_version(&conn), 3);
    let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
    let fixture = Fixture { dir, store };
    let store = &fixture.store;
    assert!(store.list_mining_messages(run_id).unwrap().is_empty());
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    assert_eq!(store.get_mining_run(run_id).unwrap(), run);
}

#[test]
fn mining_messages_round_trip_by_sequence_then_id() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    assert!(store.list_mining_messages(1).unwrap().is_empty());
    seed_test_study(store, "test", false);
    let run_id = mining_run(store);
    let other_run = mining_run(store);
    let assistant = store
        .record_mining_message(CreateMiningMessageInput {
            run_id,
            round_no: 1,
            seq: 2,
            role: MiningMessageRole::Assistant,
            content: "  raw reply\n",
            reasoning_content: Some(" raw reasoning "),
            parse_error: Some("malformed JSON"),
            prompt_tokens: Some(17),
            cached_tokens: Some(8),
            completion_tokens: Some(3),
            llm_ms: Some(0),
        })
        .unwrap();
    let prompt = |run_id, role| CreateMiningMessageInput {
        run_id,
        round_no: 0,
        seq: 1,
        role,
        content: "prompt",
        reasoning_content: None,
        parse_error: None,
        prompt_tokens: None,
        cached_tokens: None,
        completion_tokens: None,
        llm_ms: None,
    };
    let system = store
        .record_mining_message(prompt(run_id, MiningMessageRole::System))
        .unwrap();
    let user = store
        .record_mining_message(prompt(run_id, MiningMessageRole::User))
        .unwrap();
    let other = store
        .record_mining_message(prompt(other_run, MiningMessageRole::User))
        .unwrap();
    assert_eq!(assistant.content, "  raw reply\n");
    assert_eq!(
        assistant.reasoning_content.as_deref(),
        Some(" raw reasoning ")
    );
    assert_eq!(assistant.parse_error.as_deref(), Some("malformed JSON"));
    assert_eq!(
        (
            assistant.prompt_tokens,
            assistant.cached_tokens,
            assistant.completion_tokens,
            assistant.llm_ms
        ),
        (Some(17), Some(8), Some(3), Some(0))
    );
    assert!(!assistant.created_at.is_empty());
    assert_eq!(
        store.list_mining_messages(run_id).unwrap(),
        [system, user, assistant]
    );
    assert_eq!(store.list_mining_messages(other_run).unwrap(), [other]);
    assert!(
        store
            .record_mining_message(prompt(other_run + 1, MiningMessageRole::User))
            .is_err()
    );
}

#[test]
fn recent_mining_attempts_selects_distinct_rounds_by_latest_attempt() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    assert!(
        store
            .list_recent_mining_attempts_in_arena(1, 2)
            .unwrap()
            .is_empty()
    );
    let range = test_range(store, "default_range");
    let first_run = mining_run(store);
    let second_run = mining_run(store);
    assert!(
        store
            .list_recent_mining_attempts_in_arena(range.id, 2)
            .unwrap()
            .is_empty()
    );

    let record = |run_id, round_no, candidate_index| {
        store
            .record_mining_attempt(CreateMiningAttemptInput {
                run_id,
                round_no,
                candidate_index,
                factor_id: None,
                expr_hash: None,
                canonical_hash: None,
                hypothesis: None,
                raw_expr_toml: "[",
                repair_count: 0,
                outcome: MiningOutcome::ParseError,
                diagnostic_json: "{}",
            })
            .unwrap()
    };
    let older = record(first_run, 1, 0);
    let late_candidate = record(first_run, 2, 2);
    let other_run = record(second_run, 2, 0);
    let early_candidate = record(first_run, 2, 0);
    assert_eq!(
        store
            .list_recent_mining_attempts_in_arena(range.id, 1)
            .unwrap(),
        [early_candidate.clone(), late_candidate.clone()]
    );
    assert_eq!(
        store
            .list_recent_mining_attempts_in_arena(range.id, 2)
            .unwrap(),
        [
            other_run.clone(),
            early_candidate.clone(),
            late_candidate.clone()
        ]
    );
    assert_eq!(
        store
            .list_recent_mining_attempts_in_arena(range.id, usize::MAX)
            .unwrap(),
        [older, other_run, early_candidate, late_candidate]
    );
    assert!(
        store
            .list_recent_mining_attempts_in_arena(range.id, 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn frequent_rejected_factors_ranks_llm_rejections_by_hash_duplicates() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    assert!(
        store
            .list_rejected_avoid_candidates_in_arena(1, 2)
            .unwrap()
            .is_empty()
    );
    let range = test_range(store, "default_range");
    let run_id = mining_run(store);
    let create = |expr, source, new_status| {
        let record = store
            .test_create_global_factor(
                "cn_a",
                CreateFactorInput {
                    name: None,
                    expr_toml: &formula("signal", expr),
                    description: None,
                    parents: &[],
                    source,
                    source_model: None,
                },
                Some(range.id),
                false,
            )
            .unwrap();
        let rf_status = if new_status == FactorStatus::Accepted {
            MiningArenaFactorStatus::Accepted
        } else {
            MiningArenaFactorStatus::Rejected
        };
        let (rec, eval_id) = store
            .save_factor_eval_in_arena(
                range.id,
                &record.id.to_string(),
                &report(&record, "000300.SH"),
            )
            .unwrap();
        if source == FactorSource::Llm {
            store
                .write_tx(|tx| {
                    FactorService::upsert_mining_arena_factor_in(
                        tx,
                        range.id,
                        rec.id,
                        eval_id,
                        rf_status,
                        None,
                        MiningArenaFactorOrigin::Llm,
                    )
                })
                .unwrap();
        }
        store
            .get_factor_in_arena(range.id, &record.id.to_string())
            .unwrap()
    };
    let repeated = create("open", FactorSource::Llm, FactorStatus::Rejected);
    let correlated = create("high", FactorSource::Llm, FactorStatus::Rejected);
    let no_attempts = create("low", FactorSource::Llm, FactorStatus::Rejected);
    let accepted = create("close", FactorSource::Llm, FactorStatus::Accepted);
    let manual = create("vwap", FactorSource::Manual, FactorStatus::Rejected);
    for (candidate_index, (factor, outcome)) in [
        (&repeated, MiningOutcome::QualityFailed),
        (&repeated, MiningOutcome::HashDup),
        (&repeated, MiningOutcome::HashDup),
        (&correlated, MiningOutcome::TooCorrelated),
        (&accepted, MiningOutcome::HashDup),
        (&manual, MiningOutcome::HashDup),
    ]
    .into_iter()
    .enumerate()
    {
        store
            .record_mining_attempt(CreateMiningAttemptInput {
                run_id,
                round_no: 1,
                candidate_index,
                factor_id: (candidate_index != 2).then_some(factor.id),
                expr_hash: Some(&factor.expr_hash),
                canonical_hash: factor.canonical_hash.as_deref(),
                hypothesis: None,
                raw_expr_toml: factor.expr_toml.as_deref().unwrap_or_default(),
                repair_count: 0,
                outcome,
                diagnostic_json: "{}",
            })
            .unwrap();
    }
    let entry = |factor: FactorRecord, dup_count, reason: &str| RejectedAvoidEntry {
        factor_id: factor.id,
        expr_toml: factor.expr_toml.unwrap_or_default(),
        dup_count,
        reason: reason.into(),
    };
    let expected = [
        entry(repeated, 2, "quality_failed"),
        entry(no_attempts, 0, "rejected"),
        entry(correlated, 0, "too_correlated"),
    ];
    assert_eq!(
        store
            .list_rejected_avoid_candidates_in_arena(range.id, 3)
            .unwrap(),
        expected
    );
    assert_eq!(
        store
            .list_rejected_avoid_candidates_in_arena(range.id, 1)
            .unwrap(),
        expected[..1]
    );
    assert!(
        store
            .list_rejected_avoid_candidates_in_arena(range.id, 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn v5_to_v6_preserves_mining_attempts_and_sequence() {
    use qsuite_storage::sqlite::migrate;
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..5]).unwrap();
    db.execute_batch(
        "INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
         VALUES (7,'model','endpoint','hash','config','completed','start','end');
         INSERT INTO mining_attempts VALUES
         (9,7,2,0,NULL,'hash','idea','raw',1,'gate1_failed','{}','created'),
         (10,7,2,1,NULL,NULL,NULL,'raw2',0,'gate2_dup','{}','created'),
         (11,7,2,2,NULL,NULL,NULL,'raw3',0,'hash_dup','{}','created'),
         (20,7,2,3,NULL,NULL,NULL,'raw4',0,'accepted','{}','created');
         DELETE FROM mining_attempts WHERE id = 20;"
    ).unwrap();
    migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..6]).unwrap();
    assert_eq!(factor_version(&db), 6);
    let outcomes: String = db
        .query_row(
            "SELECT group_concat(outcome, ',') FROM (
            SELECT outcome FROM mining_attempts INDEXED BY idx_mining_attempts_run
            WHERE run_id = 7 AND round_no = 2 ORDER BY id
         )",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(outcomes, "quality_failed,too_correlated,hash_dup");
    assert_eq!(
        db.query_row(
            "SELECT seq FROM sqlite_sequence WHERE name = 'mining_attempts'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        20
    );
    assert!(
        db.execute(
            "UPDATE mining_attempts SET outcome = 'gate1_failed' WHERE id = 9",
            []
        )
        .is_err()
    );
}

#[test]
fn fresh_database_accepts_canonical_mining_outcomes() {
    let fixture = Fixture::new();
    let run_id = mining_run(&fixture.store);
    let db = Connection::open(fixture.store.path()).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    for outcome in ["quality_failed", "too_correlated"] {
        db.execute(
            "INSERT INTO mining_attempts (run_id,round_no,candidate_index,raw_expr_toml,outcome,diagnostic_json,created_at)
             VALUES (?1,1,0,'raw',?2,'{}','created')",
            rusqlite::params![run_id, outcome],
        ).unwrap();
    }
}

fn mining_attempt(
    store: &FactorService,
    run_id: i64,
    candidate_index: usize,
    factor: &FactorRecord,
    outcome: MiningOutcome,
    diagnostic_json: &str,
) {
    store
        .record_mining_attempt(CreateMiningAttemptInput {
            run_id,
            round_no: 1,
            candidate_index,
            factor_id: Some(factor.id),
            expr_hash: Some(&factor.expr_hash),
            canonical_hash: factor.canonical_hash.as_deref(),
            hypothesis: None,
            raw_expr_toml: factor.expr_toml.as_deref().unwrap_or_default(),
            repair_count: 0,
            outcome,
            diagnostic_json,
        })
        .unwrap();
}

#[test]
fn rejected_avoid_candidates_order_by_dup_count_and_id_desc() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let range = test_range(store, "default_range");
    let run = mining_run(store);
    let factors = [
        "cs_rank(evt_forecast_pchg) + cs_rank(margin_buy)",
        "margin_balance",
        "fin_roe",
        "mf_net_amount",
        "etf_share",
        "open",
        "high",
        "low",
    ]
    .map(|expr| mining_factor_in_range(store, range.id, expr, FactorStatus::Rejected));
    for (i, index) in [5, 5, 6, 6, 7, 2].into_iter().enumerate() {
        mining_attempt(store, run, i, &factors[index], MiningOutcome::HashDup, "{}");
    }
    let ids = store
        .list_rejected_avoid_candidates_in_arena(range.id, 7)
        .unwrap()
        .into_iter()
        .map(|e| e.factor_id)
        .collect::<Vec<_>>();
    assert_eq!(ids, [6, 5, 7, 2, 4, 3, 1].map(|i| factors[i].id));
}

#[test]
fn crowded_factors_count_only_correlated_conflicts_with_accepted_factors() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let range = test_range(store, "default_range");
    assert!(
        store
            .list_crowded_accepted_factors_in_arena(range.id, 1)
            .unwrap()
            .is_empty()
    );
    let run = mining_run(store);
    let [a, b, c] = ["open", "high", "low"]
        .map(|expr| mining_factor_in_range(store, range.id, expr, FactorStatus::Accepted));
    let rejected = mining_factor_in_range(store, range.id, "close", FactorStatus::Rejected);
    for (i, target) in [&a, &a, &b, &c, &rejected, &b].into_iter().enumerate() {
        let outcome = if i == 5 {
            MiningOutcome::QualityFailed
        } else {
            MiningOutcome::TooCorrelated
        };
        mining_attempt(
            store,
            run,
            i,
            &rejected,
            outcome,
            &format!(r#"{{"detail":{{"conflict_id":{}}}}}"#, target.id),
        );
    }
    let expected = [(a, 2), (c, 1), (b, 1)].map(|(factor, blocked_count)| CrowdedFactorEntry {
        factor_id: factor.id,
        expr_toml: factor.expr_toml.unwrap_or_default(),
        blocked_count,
    });
    assert_eq!(
        store
            .list_crowded_accepted_factors_in_arena(range.id, 10)
            .unwrap(),
        expected
    );
    assert_eq!(
        store
            .list_crowded_accepted_factors_in_arena(range.id, 1)
            .unwrap(),
        expected[..1]
    );
    assert!(
        store
            .list_crowded_accepted_factors_in_arena(range.id, 0)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn v8_backfills_non_unique_canonical_history_and_repairs_raw_migrations() {
    use qsuite_factor::{FactorSpec, check_factor};
    use qsuite_storage::sqlite::migrate;
    for raw in [false, true] {
        let dir = Fixture::empty_dir();
        let mut db = legacy_db_at(&dir, 7);
        let a = "[steps]\noutput='ts_corr(close, volume, 3)'";
        let b = "[steps]\noutput='ts_corr(volume, close, 3)'";
        let check = |raw| check_factor(&FactorSpec::parse_toml(raw).unwrap()).unwrap();
        let ca = check(a);
        let cb = check(b);
        assert_ne!(ca.expr_hash, cb.expr_hash);
        assert_eq!(ca.canonical_hash, cb.canonical_hash);
        db.execute("INSERT INTO factors (id,expr_toml,expr_hash,kind,status,source,created_at,updated_at) VALUES
            (1,?1,?2,'expr','draft','manual','a','b'),
            (2,?3,?4,'expr','accepted','llm','a','b'),
            (3,'model','model-hash','lgbm','draft','manual','a','b'),
            (4,'[','legacy','expr','draft','manual','a','b')",
            [a, &ca.expr_hash, b, &cb.expr_hash]).unwrap();
        db.execute_batch("INSERT INTO mining_runs (id,model,endpoint,config_hash,config_toml,status,started_at,updated_at)
            VALUES (1,'model','endpoint','hash','','completed','a','b');").unwrap();
        db.execute("INSERT INTO mining_attempts (run_id,round_no,candidate_index,expr_hash,raw_expr_toml,outcome,diagnostic_json,created_at) VALUES
            (1,1,0,?1,?2,'quality_failed','{}','a'),
            (1,1,1,'fallback','[','complexity_exceeded','{}','a'),
            (1,1,2,NULL,'[','parse_error','{}','a')", [&ca.expr_hash, a]).unwrap();
        if raw {
            migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..13]).unwrap();
        } else {
            migrate_factor_schema(&mut db).unwrap();
        }
        let fixture = Fixture {
            store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
            dir,
        };
        let store = &fixture.store;
        assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
        assert_eq!(store.get_factor("3").unwrap().canonical_hash, None);
        assert_eq!(
            store.get_factor("4").unwrap().canonical_hash.as_deref(),
            Some("legacy")
        );
        let attempts = store.list_mining_attempts(1).unwrap();
        assert_eq!(
            attempts[0].canonical_hash.as_ref(),
            Some(&ca.canonical_hash)
        );
        assert_eq!(attempts[1].canonical_hash.as_deref(), Some("fallback"));
        assert_eq!(attempts[2].canonical_hash, None);
        // Decoupled check_candidates ignores legacy mining_attempts rows.
        assert_eq!(
            store.check_candidates(1, &[&ca], false).unwrap(),
            vec![None]
        );
    }
}
fn legacy_db_at(dir: &Path, version: usize) -> Connection {
    std::fs::create_dir_all(dir).unwrap();
    let mut db = Connection::open(dir.join("factors.db")).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..version]).unwrap();
    db
}

fn binding(phase_kind: PhaseKind, segment_seq: i32) -> StudyPhaseBinding {
    StudyPhaseBinding {
        phase_kind,
        segment_seq,
    }
}
fn test_segments() -> [StudySegmentInput; 2] {
    [
        StudySegmentInput {
            name: "train".into(),
            start_date: "2020-01-01".into(),
            end_date: Some("2025-12-31".into()),
        },
        StudySegmentInput {
            name: "combine".into(),
            start_date: "2026-01-01".into(),
            end_date: None,
        },
    ]
}
fn study_input<'a>(
    name: &'a str,
    segments: &'a [StudySegmentInput],
    phases: &'a [StudyPhaseBinding],
) -> CreateStudyInput<'a> {
    CreateStudyInput {
        market: "cn_a",
        bar_interval: "1d",
        fee_bps: 0.0,
        name,
        description: "",
        universe: "all-stock",
        benchmark: "000300.SH",
        min_list_days: 60,
        neutralize: "sector",
        exec_price: "open",
        segments,
        phases,
        ignore_discovery_watermark: false,
        holdout_policy: HoldoutCombinePolicy::default(),
        set_default: false,
    }
}
fn seed_test_study(store: &FactorService, name: &str, split: bool) -> StudyRecord {
    let mut segments = test_segments().to_vec();
    if !split {
        segments.truncate(1);
        segments[0].end_date = None;
    }
    store
        .create_study(study_input(
            name,
            &segments,
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, if split { 2 } else { 1 }),
            ],
        ))
        .unwrap()
}
fn assert_fk(db: &Connection) {
    assert!(
        !db.prepare("PRAGMA foreign_key_check")
            .unwrap()
            .exists([])
            .unwrap()
    );
}
#[test]
fn templates_on_fresh_install_and_empty_v7() {
    for migrate in [false, true] {
        let dir = Fixture::empty_dir();
        if migrate {
            legacy_db_at(&dir, 7);
        } else {
            std::fs::create_dir_all(&dir).unwrap();
        }
        let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        let f = Fixture { dir, store };
        let s = &f.store;
        let templates = s.list_study_templates().unwrap();
        assert_eq!(templates.len(), 4);
        for (template, (key, seqs)) in templates.iter().zip([
            ("standard_2seg", vec![1, 1, 1, 2]),
            ("staged_3seg", vec![1, 2, 2, 3]),
            ("strict_4seg", vec![1, 2, 3, 4]),
            ("direct_3seg", vec![1, 2, 3]),
        ]) {
            assert_eq!(template.key, key);
            assert_eq!(template.is_default, key == "standard_2seg");
            assert_eq!(template.segments.len(), *seqs.last().unwrap() as usize);
            assert_eq!(
                template
                    .phases
                    .iter()
                    .map(|p| p.segment_seq)
                    .collect::<Vec<_>>(),
                seqs
            );
            assert_eq!(
                template
                    .phases
                    .iter()
                    .map(|p| p.phase_kind)
                    .collect::<Vec<_>>(),
                PhaseKind::ALL
                    .into_iter()
                    .filter(|p| key != "direct_3seg" || *p != PhaseKind::FactorCombine)
                    .collect::<Vec<_>>()
            );
        }
        assert_eq!(s.list_studies(&Default::default()).unwrap().total, 0);
        assert!(matches!(
            create(s, "a", "close", &[]),
            Err(FactorServiceError::StudyNotFound(_))
        ));
        assert_fk(&Connection::open(s.path()).unwrap());
    }
}

#[test]
fn populated_v8_preserves_hash_and_backfills_missing_hash() {
    let dir = Fixture::empty_dir();
    let db = legacy_db_at(&dir, 8);
    db.execute_batch("INSERT INTO factors(id,expr_toml,expr_hash,canonical_hash,status,source,created_at,updated_at) VALUES
    (7,'formula','h','canonical','accepted','llm','old','new'),
    (8,'[','fallback',NULL,'draft','manual','old','new');").unwrap();
    let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
    let f = Fixture { dir, store };
    let study = f.store.resolve_study(None).unwrap();
    assert_eq!(study.name, "legacy_baseline");
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_eq!(
        f.store.get_factor("7").unwrap().status,
        FactorStatus::Accepted
    );
    assert_eq!(f.store.get_factor("8").unwrap().status, FactorStatus::Draft);
    assert_fk(&db);
}

fn migrate_legacy_model_fixture(dir: &Path, db: &mut Connection) {
    use sha2::{Digest, Sha256};

    let legacy = dir.join("artifacts/models");
    let blobs = dir.join("blobs");
    let text = b"tree\nversion=v4\n";
    std::fs::create_dir_all(legacy.join("combo")).unwrap();
    std::fs::write(legacy.join("combo/fold_0.txt"), text).unwrap();
    let artifacts = serde_json::json!([{
        "fold_index": 0, "pred_start": "2021-01-04", "pred_end": "2021-01-05",
        "best_iteration": 1, "model_path": "combo/fold_0.txt",
        "sha256": format!("{:x}", Sha256::digest(text))
    }]);
    db.execute(
        "UPDATE factor_lgbm_specs SET model_artifacts_json=?1",
        [artifacts.to_string()],
    )
    .unwrap();
    migrate_factor_namespace_with_paths(db, Some(&legacy), Some(&blobs)).unwrap();
    let hashes = FactorService::active_model_blob_hashes_in(db).unwrap();
    assert_eq!(hashes.len(), 1);
    qsuite_storage::blobs::verify_blob(&blobs, hashes.first().unwrap()).unwrap();
}

#[test]
fn populated_v7_preserves_assets_and_anchors_dominant_universe() {
    let dir = Fixture::empty_dir();
    let mut db = legacy_db_at(&dir, 7);
    db.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,status,status_note,source,created_at,updated_at) VALUES
 (7,'expr','formula','h','accepted','keep','llm','old','new'),
 (9,'lgbm','','combo','rejected','drop','manual','old','new'),
 (10,'expr','manual','h2','draft',NULL,'manual','old','new');
 INSERT INTO factor_parents VALUES(9,7);
 INSERT INTO factor_lgbm_specs VALUES(9,'all-stock','000300.SH',30,'2020-01-01','2021-01-01','{}','[]','[]','[]','[]',123);
 INSERT INTO factor_fingerprints VALUES(4,7,'fp','d','s','e','u','sector',1,1,1,X'02','created');
 INSERT INTO mining_runs(id,model,endpoint,config_hash,config_toml,status,started_at,updated_at) VALUES(5,'m','e','h','','completed','s','e');
 INSERT INTO mining_attempts VALUES(6,5,1,1,7,'h','idea','raw',0,'accepted','{}','created');
 INSERT INTO mining_messages(id,run_id,round_no,seq,role,content,created_at) VALUES(8,5,1,1,'user','msg','created');
 WITH data(id,fid,u,d) AS (VALUES(11,7,'all-etf','2019-01-01'),(12,7,'all-etf','2020-01-01'),(13,7,'all-etf','2021-01-01'),(14,7,'all-stock','2022-01-01'),(15,9,'all-stock','2023-01-01'))
 INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
 SELECT id,fid,id,d,d,d,1,u,'000905.SH',30,'market','vwap',0,0,1,1,'{}',1,0,0,0,0,0,0,0,0,0,0,0,0,0,'{}',d FROM data;").unwrap();
    migrate_legacy_model_fixture(&dir, &mut db);
    let f = Fixture {
        store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
        dir,
    };
    let fp_hashes = active_fingerprint_blob_hashes_in(&db).unwrap();
    assert_eq!(fp_hashes.len(), 1);
    assert_eq!(
        qsuite_storage::blobs::read_blob(&f.dir.join("blobs"), fp_hashes.first().unwrap()).unwrap(),
        [2]
    );
    let mut expected = active_model_blob_hashes_in(&db).unwrap();
    expected.extend(fp_hashes);
    assert_eq!(FactorService::active_blob_hashes_in(&db).unwrap(), expected);
    let study = f.store.resolve_study(None).unwrap();
    assert_eq!(study.id, 1);
    assert_eq!(study.name, "legacy_baseline");
    assert!(study.is_default);
    assert_eq!(study.universe, "all-etf");
    assert_eq!(study.benchmark, "000905.SH");
    assert_eq!(study.min_list_days, 30);
    assert_eq!(study.neutralize, "market");
    assert_eq!(study.exec_price, "vwap");
    assert_eq!(study.segments[0].start_date, "2019-01-01");
    assert!(study.segments[0].end_date.is_none());
    assert_eq!(study.phases.len(), 3);
    assert_eq!(f.store.get_mining_run(5).unwrap().mining_arena_id, 1);
    assert_eq!(f.store.list_mining_messages(5).unwrap()[0].content, "msg");
    assert_eq!(
        f.store.list_mining_attempts(5).unwrap()[0].factor_id,
        Some(7)
    );
    assert_eq!(f.store.get_factor("9").unwrap().parent_ids, [7]);
    for (sql, want) in [
        (
            "SELECT group_concat(factor_id||':'||origin||':'||status||':'||coalesce(status_note,'') ORDER BY factor_id) FROM study_factors",
            "7:mined:accepted:keep,9:combined:rejected:drop,10:manual:draft:",
        ),
        (
            "SELECT group_concat(eval_id ORDER BY factor_id) FROM study_segment_evals",
            "13,15",
        ),
        (
            "SELECT group_concat(id ORDER BY id) FROM factor_evals",
            "11,12,13,14,15",
        ),
        (
            "SELECT CAST(oos_predicted_cells AS TEXT) FROM factor_combine_specs WHERE factor_id=9",
            "123",
        ),
        (
            "SELECT CAST(count(*) AS TEXT) FROM pragma_table_info('factors') WHERE name IN ('status','status_note')",
            "0",
        ),
    ] {
        assert_eq!(
            db.query_row(sql, [], |r| r.get::<_, String>(0)).unwrap(),
            want
        );
    }
    assert_fk(&db);
}
#[test]
fn study_invariants_and_lifecycle() {
    use PhaseKind::*;
    let f = Fixture::empty();
    let s = &f.store;
    let segments = test_segments();
    let phases = [binding(FactorScreening, 1), binding(FactorCombine, 2)];
    let base = study_input("research", &segments, &phases);
    for input in [
        CreateStudyInput { name: " ", ..base },
        CreateStudyInput {
            universe: "",
            ..base
        },
        CreateStudyInput {
            benchmark: "invalid",
            ..base
        },
        CreateStudyInput {
            min_list_days: -1,
            ..base
        },
        CreateStudyInput {
            neutralize: "bad",
            ..base
        },
        CreateStudyInput {
            exec_price: "close",
            ..base
        },
        CreateStudyInput {
            segments: &[],
            ..base
        },
        CreateStudyInput {
            phases: &[],
            ..base
        },
    ] {
        assert!(matches!(
            s.create_study(input),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    for end in [
        None,
        Some("2026-01-01"),
        Some("2025-02-29"),
        Some("2019-12-31"),
        Some("2025-1-01"),
    ] {
        let mut invalid = segments.clone();
        invalid[0].end_date = end.map(String::from);
        assert!(matches!(
            s.create_study(CreateStudyInput {
                segments: &invalid,
                ..base
            }),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    for invalid in [
        vec![binding(FactorScreening, 2), binding(FactorCombine, 1)],
        vec![binding(FactorScreening, 1), binding(HoldoutAudit, 1)],
        vec![
            binding(FactorScreening, 1),
            binding(FactorCombine, 2),
            binding(HoldoutAudit, 2),
        ],
        vec![binding(FactorScreening, 1), binding(FactorScreening, 2)],
        vec![binding(FactorScreening, 1), binding(FactorCombine, 3)],
        vec![binding(FactorScreening, 1)],
        vec![binding(HoldoutAudit, 2)],
    ] {
        assert!(matches!(
            s.create_study(CreateStudyInput {
                phases: &invalid,
                ..base
            }),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    for mode in [
        "sector",
        "industry",
        "subindustry",
        "market_size",
        "sector_size",
        "industry_size",
    ] {
        assert!(matches!(
            s.create_study(CreateStudyInput {
                universe: "all-etf",
                neutralize: mode,
                ..base
            }),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    let a = s.create_study(base).unwrap();
    assert!(a.is_default);
    assert_eq!(a.segments[0].unlocked_at.as_ref(), Some(&a.created_at));
    assert!(a.segments[1].unlocked_at.is_none());
    assert!(matches!(
        s.create_study(base),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(s.get_study_detail("research").unwrap().is_draft);
    let b = s
        .create_study(CreateStudyInput {
            name: " 999 ",
            set_default: true,
            ..base
        })
        .unwrap();
    assert_eq!(s.resolve_study(Some("999")).unwrap(), b);
    assert_eq!(s.resolve_study(None).unwrap(), b);
    assert!(s.set_default_study("1").unwrap().is_default);
    let change = UpdateStudyInput {
        neutralize: Some("none"),
        phases: Some(&phases),
        ..Default::default()
    };
    assert_eq!(
        s.update_study("research", change).unwrap().neutralize,
        "none"
    );
    let complete = UpdateStudyInput {
        status: Some(StudyStatus::Completed),
        ..Default::default()
    };
    assert!(matches!(
        s.update_study("research", complete),
        Err(FactorServiceError::InvalidStatusTransition(_))
    ));
    mining_run(s);
    assert!(s.get_mining_arena("default_range").unwrap().is_locked);
    assert!(s.get_study_detail("research").unwrap().is_draft);
    s.test_create_factor_in_study(a.id, expr_input("[steps]\noutput='open'"))
        .unwrap();
    assert!(!s.get_study_detail("research").unwrap().is_draft);
    assert!(matches!(
        s.update_study("research", change),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    s.advance_study("research").unwrap();
    assert!(matches!(
        s.advance_study("research"),
        Err(FactorServiceError::InvalidStatusTransition(_))
    ));
    s.update_study("research", complete).unwrap();
    s.update_study(
        "999",
        UpdateStudyInput {
            status: Some(StudyStatus::Voided),
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        s.set_default_study("999"),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.set_default_study("research"),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    for target in ["research", "999"] {
        assert!(matches!(
            s.update_study(
                target,
                UpdateStudyInput {
                    status: Some(StudyStatus::Active),
                    ..Default::default()
                }
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.advance_study(target),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
    }
    let page = s
        .list_studies(&ListStudiesQuery {
            query: Some("search".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].study.status, StudyStatus::Completed);
    assert_eq!(page.status_counts.voided, 1);
}

fn expr_input(expr_toml: &str) -> CreateFactorInput<'_> {
    CreateFactorInput {
        expr_toml,
        name: None,
        description: None,
        parents: &[],
        source: FactorSource::Llm,
        source_model: None,
    }
}
fn review(target: &str, new_status: FactorStatus) -> UpdateStatusInput<'_> {
    UpdateStatusInput {
        target,
        new_status,
        status_note: Some("note"),
        description: None,
        name: None,
    }
}
fn run_input() -> CreateMiningRunInput<'static> {
    CreateMiningRunInput {
        model: "mock",
        endpoint: "local",
        config_hash: "config",
        config_toml: "",
    }
}

#[test]
fn segment_visibility_and_production_locks() {
    use FactorServiceError::StudyBoundaryViolation;
    let f = Fixture::empty();
    let s = &f.store;
    let id = seed_test_study(s, "split", true).id;
    let a = create(s, "a", "open", &[]).unwrap();
    let first = report(&a, "first");
    let first_id = s.save_factor_eval("a", &first).unwrap().1;
    let mut later = report(&a, "later");
    later.config.start_date = "2026-01-02".parse().unwrap();
    later.config.end_date = later.config.start_date;
    later.config.data_latest_date = later.config.end_date;
    for seq in [None, Some(0), Some(1), Some(2)] {
        assert!(matches!(
            s.save_factor_eval_in_study(id, seq, "a", &later),
            Err(StudyBoundaryViolation(_))
        ));
    }
    let page = |segment_seq| {
        s.list_factors_page(&ListFactorsQuery {
            study_id: Some(id),
            segment_seq,
            ..Default::default()
        })
    };
    assert!(matches!(page(Some(2)), Err(StudyBoundaryViolation(_))));
    let other = seed_test_study(s, "other", false);
    let other_eval = s
        .save_factor_eval_in_study(other.id, None, "a", &later)
        .unwrap()
        .1;
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "INSERT INTO study_segment_evals VALUES(?,?,2,?)",
        [id, a.id, other_eval],
    )
    .unwrap();
    let detail = s.get_factor_full_detail_in_study(Some(id), "a").unwrap();
    assert_eq!(detail.evals.len(), 1);
    assert_eq!(detail.evals[0].summary.id, first_id);
    assert_eq!(detail.segment_history.len(), 1);
    let before = page(None).unwrap();
    assert_eq!(before.items[0].segment_history.len(), 1);
    assert_eq!(before.items[0].eval.as_ref().unwrap().id, first_id);
    assert_eq!(before.universes, ["first"]);
    let mut combo = qsuite_factor_types::combine::CombineReport {
        combo_hash: "combo".into(),
        factors: vec![],
        extra_factors: vec![],
        combine_config: Default::default(),
        eval: later.clone(),
        folds: vec![],
        feature_importance: vec![],
        fold_models: vec![],
        oos_predicted_cells: 1,
    };
    combo.eval.expr_hash = combo.combo_hash.clone();
    let parents = [a.id];
    let register = |sid| {
        s.create_lgbm_factor_in_study(
            sid,
            CreateLgbmFactorInput {
                factor_set_id: None,
                base_factor_id: None,
                name: Some("model"),
                description: None,
                parent_ids: &parents,
                train_min_list_days: 60,
                input_factors: &[],
                extra_factors: &[],
                model_blob_sha256: &"b".repeat(64),
                report: &combo,
            },
        )
    };
    assert!(matches!(register(id), Err(StudyBoundaryViolation(_))));
    let d = s.get_study_detail("split").unwrap();
    assert_eq!(d.advance_warnings[0].code, "insufficient_accepted_factors");
    assert!(!d.is_draft);
    assert!(matches!(
        s.update_study(
            "split",
            UpdateStudyInput {
                min_list_days: Some(1),
                ..Default::default()
            }
        ),
        Err(StudyBoundaryViolation(_))
    ));
    let advanced = s.advance_study("split").unwrap();
    assert_eq!(advanced.current_segment_seq, 2);
    assert!(advanced.segments[1].unlocked_at.is_some());
    assert!(matches!(
        s.attach_factor_to_study(id, a.id, StudyFactorOrigin::Manual),
        Err(StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.update_factor_status_in_study(id, review("a", FactorStatus::Accepted)),
        Err(StudyBoundaryViolation(_))
    ));
    let model = register(id).unwrap().0;
    assert_eq!(model.id, register(other.id).unwrap().0.id);
    assert_eq!(
        s.get_factor_detail("model").unwrap().segment_history[0].segment_seq,
        2
    );
    let (_, second_id) = s
        .save_factor_eval_in_study(id, Some(2), "a", &later)
        .unwrap();
    let after = page(None).unwrap();
    assert_eq!(after.items[0].eval.as_ref().unwrap().id, second_id);
    assert_eq!(
        page(Some(1)).unwrap().items[0].eval.as_ref().unwrap().id,
        first_id
    );
    assert_eq!(after.items[0].segment_history.len(), 2);
    let full = s.get_factor_full_detail("a").unwrap();
    assert_eq!(full.segment_history[0].segment_name, "train");
    assert_eq!(full.segment_history[1].segment_name, "combine");
    assert_eq!(full.evals[0].summary.id, second_id);
}

#[test]
fn suppressed_history_is_local_even_when_another_range_persisted_the_formula() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "range_a").id;
    let b = test_range(s, "range_b").id;
    let factor = mining_factor_in_range(s, a, "close", FactorStatus::Accepted);
    let checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        factor.expr_toml.as_deref().unwrap(),
    )
    .unwrap();
    let hash = factor.canonical_hash.as_deref().unwrap();
    assert_eq!(
        s.check_candidates(b, &[&checked], false).unwrap(),
        vec![None]
    );
    let run = s.create_mining_run_in_arena(b, run_input()).unwrap();
    let cand_id = s
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: b,
            job_id: None,
            checked: &checked,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m1"),
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();
    for (candidate_index, outcome) in [MiningOutcome::QualityFailed, MiningOutcome::HashDup]
        .into_iter()
        .enumerate()
    {
        s.record_mining_attempt(CreateMiningAttemptInput {
            run_id: run.id,
            round_no: 1,
            candidate_index,
            factor_id: None,
            expr_hash: Some(&factor.expr_hash),
            canonical_hash: Some(hash),
            hypothesis: None,
            raw_expr_toml: factor.expr_toml.as_deref().unwrap_or_default(),
            repair_count: 0,
            outcome,
            diagnostic_json: "{}",
        })
        .unwrap();
    }
    assert_eq!(
        s.check_candidates(b, &[&checked], false).unwrap(),
        vec![Some(ArenaCandidateMatch::Rejected {
            candidate_id: cand_id,
            reason: ArenaRejectReason::QualityFailed,
        })]
    );
    assert_eq!(
        s.check_candidates(a, &[&checked], false).unwrap(),
        vec![Some(ArenaCandidateMatch::InArena {
            factor_id: factor.id,
            status: MiningArenaFactorStatus::Accepted,
        })]
    );
    assert_eq!(
        s.list_rejected_avoid_candidates_in_arena(b, 5).unwrap()[0].dup_count,
        1
    );
    assert!(
        s.list_rejected_avoid_candidates_in_arena(a, 5)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn shared_formula_has_independent_reviews_fingerprints_and_mining_memory() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "range_a").id;
    let b = test_range(s, "range_b").id;
    let factor = mining_factor_in_range(s, a, "close", FactorStatus::Accepted);
    let target = factor.id.to_string();
    assert!(
        s.lookup_factor_hashes_in_arena(b, &[&factor.expr_hash])
            .unwrap()
            .is_empty()
    );
    s.write_tx(|tx| {
        let (_, eval_id) = FactorService::save_factor_eval_in_arena_in(
            tx,
            b,
            &target,
            &report(&factor, "000300.SH"),
        )?;
        FactorService::upsert_mining_arena_factor_in(
            tx,
            b,
            factor.id,
            eval_id,
            MiningArenaFactorStatus::Rejected,
            None,
            MiningArenaFactorOrigin::Llm,
        )
    })
    .unwrap();
    let fp = fingerprint("shared");
    s.upsert_fingerprint(factor.id, &fp).unwrap();
    let conflict = format!(r#"{{"detail":{{"conflict_id":{}}}}}"#, factor.id);
    for (rid, count) in [(a, 1), (b, 2)] {
        let run = s.create_mining_run_in_arena(rid, run_input()).unwrap();
        assert_eq!(run.mining_arena_id, rid);
        for i in 0..count {
            mining_attempt(
                s,
                run.id,
                i,
                &factor,
                MiningOutcome::TooCorrelated,
                &conflict,
            );
            mining_attempt(s, run.id, i + count, &factor, MiningOutcome::HashDup, "{}");
        }
    }
    for (rid, state, n) in [
        (a, FactorStatus::Accepted, 1),
        (b, FactorStatus::Rejected, 0),
    ] {
        assert_eq!(
            s.lookup_factor_hashes_in_arena(rid, &[&factor.expr_hash])
                .unwrap()[&factor.expr_hash]
                .1,
            state
        );
        assert_eq!(s.list_accepted_expressions_in_arena(rid).unwrap().len(), n);
    }
    assert_eq!(
        s.list_recent_mining_attempts_in_arena(a, 5).unwrap().len(),
        2
    );
    assert_eq!(
        s.list_recent_mining_attempts_in_arena(b, 5).unwrap().len(),
        4
    );
    assert_eq!(
        s.list_crowded_accepted_factors_in_arena(a, 5).unwrap()[0].blocked_count,
        1
    );
    assert!(
        s.list_crowded_accepted_factors_in_arena(b, 5)
            .unwrap()
            .is_empty()
    );
    assert!(
        s.list_rejected_avoid_candidates_in_arena(a, 5)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s.list_rejected_avoid_candidates_in_arena(b, 5).unwrap()[0].dup_count,
        2
    );
}

#[test]
fn seed_run_cancellation_survives_late_failure_and_study_transitions() {
    let f = Fixture::new();
    let store = &f.store;
    for (name, advance) in [("advance_seed", true), ("void_seed", false)] {
        seed_test_study(store, name, true);
        let id = store
            .create_study_seed_run(Some(name), &Default::default())
            .unwrap()
            .id;
        store.mark_study_seed_run_running(id, false).unwrap();
        if advance {
            store.advance_study(name).unwrap();
        } else {
            store
                .update_study(
                    name,
                    UpdateStudyInput {
                        status: Some(StudyStatus::Voided),
                        ..Default::default()
                    },
                )
                .unwrap();
        }
        let run = store
            .record_study_seed_run_failure(id, "late exit", true)
            .unwrap();
        assert_eq!(run.status, StudySeedRunStatus::Cancelled);
        assert_eq!(run.consecutive_failures, 0);
        assert!(store.retry_study_seed_run(id).is_err());
    }
    assert!(store.list_active_study_seed_runs().unwrap().is_empty());
}

#[test]
fn v12_preserves_model_specs_and_allows_queued_runs() {
    let dir = Fixture::empty_dir();
    let mut db = legacy_db_at(&dir, 11);
    db.execute_batch("INSERT INTO factors(id,name,expr_toml,expr_hash,kind,source,created_at,updated_at) VALUES(1,'old','','old','lgbm','manual','d','d');
 INSERT INTO factor_lgbm_specs VALUES(1,'all-stock','000300.SH',30,'s','e','{}','[]','[]','[]','[]',17);").unwrap();
    migrate_legacy_model_fixture(&dir, &mut db);
    migrate_factor_schema(&mut db).unwrap();
    let _f = Fixture {
        store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
        dir,
    };
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_eq!(
        db.query_row(
            "SELECT oos_predicted_cells,base_factor_id FROM factor_combine_specs",
            [],
            |r| Ok((r.get::<_, usize>(0)?, r.get::<_, Option<i64>>(1)?))
        )
        .unwrap(),
        (17, None)
    );
    assert_fk(&db);
}

#[test]
fn combine_queue_validates_reservations_and_study_boundaries() {
    use StudyCombineRunStatus::*;
    let f = Fixture::empty();
    let s = &f.store;
    let study = s
        .create_study(study_input(
            "queue",
            &test_segments(),
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
        ))
        .unwrap();
    let mut input = CreateStudyCombineRunInput::default();
    let queue = |i: &CreateStudyCombineRunInput| s.create_study_combine_run(Some("queue"), i);
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let a = create_accepted(s, "a", "open");
    let b = create_accepted(s, "b", "high");
    let c = create(s, "c", "low", &[]).unwrap();
    for ids in [vec![a.id, a.id], vec![a.id, c.id], vec![a.id, b.id, 999]] {
        input.input_factor_ids = Some(ids);
        assert!(matches!(
            queue(&input),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    input.input_factor_ids = None;
    input.combine_config.train_window = 0;
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::InvalidInput(_))
    ));
    input = Default::default();
    input.base_factor_id = Some(a.id);
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::InvalidInput(_))
    ));
    input.base_factor_id = None;
    input.target_name = Some("BAD".into());
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::InvalidInput(_))
    ));
    input.target_name = Some(" a ".into());
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::DuplicateName { .. })
    ));
    input.target_name = Some(" combo ".into());
    let first = queue(&input).unwrap();
    assert_eq!(first.input_factor_ids, [a.id, b.id]);
    assert_eq!(first.target_name.as_deref(), Some("combo"));
    input.target_name = None;
    input.input_factor_ids = Some(vec![b.id, a.id, b.id]);
    assert!(
        matches!(queue(&input),Err(FactorServiceError::Conflict(m)) if m.contains(&format!("#{}",first.id)))
    );
    input.combine_config.label_horizon += 1;
    input.target_name = Some("combo".into());
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::Conflict(_))
    ));
    input.target_name = None;
    let next = queue(&input).unwrap();
    assert_eq!(s.next_pending_combine_run().unwrap().unwrap().id, first.id);
    let rows = s
        .list_study_combine_runs(study.id, Some(Queued), 100)
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].input_factor_ids, [a.id, b.id]);
    assert!(
        serde_json::to_value(&rows[0])
            .unwrap()
            .get("log_text")
            .is_none()
    );
    let detail = serde_json::to_value(s.get_study_combine_run(next.id).unwrap()).unwrap();
    assert_eq!(detail["id"], next.id);
    assert_eq!(detail["log_text"], "");
    let retry = s
        .record_study_combine_run_failure(next.id, "retry", false)
        .unwrap();
    assert_eq!(retry.consecutive_failures, 1);
    assert_eq!(s.next_pending_combine_run().unwrap().unwrap().id, next.id);
    assert_eq!(
        s.record_study_combine_run_failure(next.id, "failed", true)
            .unwrap()
            .status,
        Failed
    );
    let extra = queue(&input).unwrap();
    assert_eq!(
        s.cancel_study_combine_run(Some("queue"), extra.id)
            .unwrap()
            .status,
        Cancelled
    );
    assert_eq!(
        s.record_study_combine_run_failure(extra.id, "late", true)
            .unwrap()
            .status,
        Cancelled
    );
    assert!(
        !s.record_study_combine_run_progress(extra.id, 1, 2, "late progress")
            .unwrap()
    );
    assert_eq!(s.list_active_study_combine_runs().unwrap().len(), 1);
    let warnings = s.get_study_detail("queue").unwrap().advance_warnings;
    assert!(warnings.iter().any(|w| w.code == "active_combine_runs"));
    assert!(
        warnings
            .iter()
            .any(|w| w.code == "no_accepted_combo_models")
    );
    s.advance_study("queue").unwrap();
    assert_eq!(
        s.get_study_combine_run(first.id).unwrap().run.status,
        Cancelled
    );
    assert!(s.next_pending_combine_run().unwrap().is_none());
    assert!(matches!(
        queue(&input),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn benchmark_orders_evaluated_and_accepted_expressions_within_unlocked_segment() {
    let f = Fixture::empty();
    let s = &f.store;
    let id = seed_test_study(s, "split", true).id;
    assert!(s.study_single_factor_benchmark(id, None).unwrap().is_none());
    assert!(matches!(
        s.study_single_factor_benchmark(id, Some(2)),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    for (name, expr, ir, fitness) in [
        ("a", "open", 1.0, 5.0),
        ("b", "high", 2.0, 2.0),
        ("c", "low", 2.0, 3.0),
        ("d", "open + high", 2.0, 3.0),
        ("e", "high + low", 5.0, 9.0),
    ] {
        let factor = create(s, name, expr, &[]).unwrap();
        let mut eval = report(&factor, "stocks");
        eval.portfolio.ir = Some(ir);
        eval.portfolio.fitness = Some(fitness);
        s.save_factor_eval(name, &eval).unwrap();
        if name != "e" {
            status(s, name, FactorStatus::Accepted).unwrap();
        }
    }
    let best = s.study_single_factor_benchmark(id, None).unwrap().unwrap();
    assert_eq!(best.name.as_deref(), Some("e"));
    assert_eq!(best.segment_seq, 1);
    assert_eq!(best.rank_ic_ir, Some(0.4));
    s.advance_study("split").unwrap();
    assert!(s.study_single_factor_benchmark(id, None).unwrap().is_none());
    assert_eq!(
        s.study_single_factor_benchmark(id, Some(1))
            .unwrap()
            .unwrap()
            .factor_id,
        best.factor_id
    );
}

#[test]
fn pooled_stores_see_concurrent_commits() {
    use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
    let fixture = Fixture::empty();
    let cfg = SqliteConfig {
        busy_timeout_ms: 0,
        ..Default::default()
    };
    let pool =
        SqlitePool::open_with_init(fixture.store.path(), &cfg, 2, migrate_factor_schema).unwrap();
    let store = FactorService::from_pool(pool.clone());
    let barrier = std::sync::Barrier::new(6);
    std::thread::scope(|scope| {
        for index in 0..6 {
            let writer = store.clone();
            let reader = FactorService::from_pool(pool.clone());
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for round in 0..4 {
                    let name = format!("study_{index}_{round}");
                    let saved = seed_test_study(&writer, &name, false);
                    assert_eq!(reader.resolve_study(Some(&name)).unwrap().id, saved.id);
                }
            });
        }
    });
    assert_eq!(store.list_studies(&Default::default()).unwrap().total, 24);
}

#[test]
fn study_changes_and_seed_cancellation_roll_back_together() {
    use qsuite_storage::sqlite::SqlitePool;
    let fixture = Fixture::empty();
    let pool = SqlitePool::open_with_init(
        fixture.store.path(),
        &Default::default(),
        1,
        migrate_factor_schema,
    )
    .unwrap();
    let store = FactorService::from_pool(pool.clone());
    seed_test_study(&store, "split", true);
    let run = store
        .create_study_seed_run(Some("split"), &Default::default())
        .unwrap();
    for advance in [true, false] {
        let result = pool.write_tx(|tx| {
            if advance {
                FactorService::advance_study_in(tx, "split")?;
            } else {
                FactorService::update_study_in(
                    tx,
                    "split",
                    UpdateStudyInput {
                        status: Some(StudyStatus::Voided),
                        ..Default::default()
                    },
                )?;
            }
            let status: String = tx.query_row(
                "SELECT status FROM tasks WHERE task_id=?",
                [run.id],
                |row| row.get(0),
            )?;
            assert_eq!(status, StudySeedRunStatus::Cancelled.to_string());
            Err::<(), _>(FactorServiceError::InvalidInput("abort".into()))
        });
        assert!(matches!(result,Err(FactorServiceError::InvalidInput(msg)) if msg=="abort"));
        let study = store.resolve_study(Some("split")).unwrap();
        assert_eq!(study.current_segment_seq, 1);
        assert_eq!(study.status, StudyStatus::Active);
        assert_eq!(store.get_study_seed_run(run.id).unwrap().status, run.status);
    }
}

#[test]
fn v13_backfills_only_completed_accepted_expression_members() {
    let dir = Fixture::empty_dir();
    let mut db = legacy_db_at(&dir, 12);
    db.execute_batch(r#"
 INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at) VALUES(1,'study','all-stock','index','sector','open','d','d');
 INSERT INTO factors(id,kind,expr_toml,expr_hash,source,canonical_hash,created_at,updated_at)
 VALUES(1,'expr','[steps]\noutput=''close''','one','manual','one','d','d'),(2,'expr','[steps]\noutput=''open''','two','manual','two','d','d'),(3,'lgbm','','three','manual',NULL,'d','d');
 INSERT INTO study_factors VALUES(1,1,'accepted',NULL,'seeded','d','d'),(1,2,'rejected',NULL,'manual','d','d'),(1,3,'accepted',NULL,'combined','d','d');
 INSERT INTO study_seed_runs(study_id,segment_seq,status,options_json,report_json,created_at,updated_at)
 VALUES(1,1,'completed','{}','{"accepted_factor_ids":[1,1,2,3,999]}','d','d'),
 (1,1,'completed','{}','broken','d','d'),(1,1,'failed','{}','{"accepted_factor_ids":[1]}','d','d'),
 (1,1,'completed','{}','{"accepted_factor_ids":[2]}','d','d');
 "#).unwrap();
    migrate_factor_schema(&mut db).unwrap();
    let _f = Fixture {
        store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
        dir,
    };
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_eq!(
        db.query_row("SELECT count(*) FROM study_seed_runs", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        4
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM study_factor_sets", [], |r| r
            .get::<_, usize>(0))
            .unwrap(),
        1
    );
    assert!(db.prepare("SELECT 1 FROM study_factor_sets s JOIN study_factor_set_items i ON s.id=i.set_id WHERE s.name='导入批次 #1' AND s.source_kind='seed_import' AND source_seed_run_id=1 AND factor_count=1 AND i.factor_id=1").unwrap().exists([]).unwrap());
    assert_fk(&db);
}

#[test]
fn factor_set_metrics_clustering_and_operations() {
    use serde_json::json;
    let f = Fixture::new();
    let s = &f.store;
    let a = create_accepted(s, "alpha", "open").id;
    let b = create_accepted(s, "beta", "high").id;
    let c = create_accepted(s, "gamma", "low").id;
    let d = create_accepted(s, "delta", "close").id;
    for name in ["alpha", "beta", "gamma"] {
        s.set_curation_override(name, Some(CurationOverride::ForceKeep))
            .unwrap();
    }
    let db = Connection::open(s.path()).unwrap();
    db.execute_batch(r#"UPDATE factor_curations SET rank_autocorr_1d=0.6;
 UPDATE factor_evals SET two_sided_turnover=0.25,detail_json='{"yearly_breakdown":[{"trading_days":3,"ann_excess_return":1},{"trading_days":2,"ann_excess_return":-1},{"trading_days":0,"ann_excess_return":0}]}';"#).unwrap();
    let mut fp = fingerprint("main");
    fp.neutralize = NeutralizeMode::Sector;
    let mut other_fp = fingerprint("other");
    other_fp.neutralize = NeutralizeMode::Sector;
    s.upsert_fingerprints(&[(a, &fp), (b, &fp), (c, &other_fp)])
        .unwrap();
    let spec = FactorSetFilterSpec {
        min_ir: Some(1.),
        max_two_sided_turnover: Some(0.25),
        min_autocorr: Some(0.6),
        min_positive_year_ratio: Some(0.5),
        max_abs_rank_corr: Some(0.9),
        ..Default::default()
    };
    let p = s.preview_study_factor_set(None, &spec).unwrap();
    assert_eq!(
        (
            p.source_count,
            p.metric_passed_count,
            p.corr_folded_count,
            p.missing_fingerprint_count,
            p.selected_count
        ),
        (4, 3, 0, 0, 3)
    );
    assert_eq!(p.items[0].factor_id, a);
    assert_eq!(p.items[0].folded_count, 0);
    assert!(p.items[1].has_fingerprint);
    assert_eq!(p.items[1].positive_year_ratio, Some(0.5));
    let make = |v| s.create_study_factor_set(None, &serde_json::from_value(v).unwrap());
    let manual = json!({"name":" 组合 #1 ","spec":spec,"factor_ids":[a,c]});
    assert!(matches!(
        make(manual),
        Err(FactorServiceError::InvalidInput(msg)) if msg.contains("max_abs_rank_corr")
    ));
    let reopened = Connection::open(s.path()).unwrap();
    for table in ["study_factor_sets", "study_factor_set_items", "tasks"] {
        assert!(
            !reopened
                .prepare(&format!("SELECT 1 FROM {table}"))
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
    let scalar_spec = FactorSetFilterSpec {
        max_abs_rank_corr: None,
        ..spec.clone()
    };
    let first = make(json!({"name":" 组合 #1 ","spec":scalar_spec,"factor_ids":[a,c]})).unwrap();
    assert_eq!(first.factor_ids, [a, c]);
    assert_eq!(first.items[0].folded_count, 0);
    assert!(matches!(
        make(json!({"name":"组合 #1"})),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        make(json!({"name":"bad","factor_ids":[a,999]})),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let second = make(json!({"name":"manual","source_kind":"manual","factor_ids":[c,d]})).unwrap();
    use FactorSetCombineOp::*;
    for (op, expected) in [
        (Union, vec![a, c, d]),
        (Intersect, vec![c]),
        (Subtract, vec![a]),
    ] {
        let filter = FactorSetFilterSpec {
            parent_set_id: Some(first.set.id),
            secondary_set_id: Some(second.set.id),
            combine_op: Some(op),
            ..Default::default()
        };
        let p = s.preview_study_factor_set(None, &filter).unwrap();
        assert_eq!(p.source_count, expected.len());
        assert_eq!(
            p.items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
            expected
        );
    }
    let adjusted = FactorSetFilterSpec {
        exclude_ids: vec![a],
        include_ids: vec![d],
        ..spec
    };
    let p = s.preview_study_factor_set(None, &adjusted).unwrap();
    assert_eq!(
        p.items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
        [b, c, d]
    );
    let other = seed_test_study(s, "another", false);
    assert!(matches!(
        s.preview_study_factor_set(
            Some(&other.name),
            &FactorSetFilterSpec {
                parent_set_id: Some(first.set.id),
                ..Default::default()
            }
        ),
        Err(FactorServiceError::NotFound(_))
    ));
    db.execute(
        "UPDATE studies SET status='completed' WHERE name='test'",
        [],
    )
    .unwrap();
    assert!(matches!(
        s.delete_study_factor_set(None, first.set.id),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn sync_phase_depends_on_mining_binding() {
    let f = Fixture::empty();
    let s = &f.store;
    let combine = s
        .create_study(study_input(
            "combine",
            &test_segments(),
            &[
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
        ))
        .unwrap();
    assert!(combine.can_sync_factors());
    s.create_study_seed_run(Some("combine"), &Default::default())
        .unwrap();
    let staged = s
        .create_study(study_input(
            "staged",
            &test_segments(),
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 2),
            ],
        ))
        .unwrap();
    assert!(staged.can_sync_factors());
    assert!(!s.advance_study("staged").unwrap().can_sync_factors());
    assert!(matches!(
        s.create_study_seed_run(Some("staged"), &Default::default()),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn factor_set_bounds_visibility_and_combine_membership() {
    let f = Fixture::empty();
    let s = &f.store;
    let study = s
        .create_study(study_input(
            "bounded",
            &test_segments(),
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
        ))
        .unwrap();
    let a = create_accepted(s, "alpha", "open");
    let b = create_accepted(s, "beta", "high");
    create_accepted(s, "gamma", "low");
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factor_evals SET end_date='2026-01-02' WHERE factor_id=?",
        [b.id],
    )
    .unwrap();
    let p = s
        .preview_study_factor_set(
            None,
            &FactorSetFilterSpec {
                min_ir: Some(0.),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(p.metric_passed_count, 2);
    assert!(p.items.iter().all(|i| i.factor_id != b.id));
    for spec in [
        FactorSetFilterSpec {
            min_ir: Some(f64::NAN),
            ..Default::default()
        },
        FactorSetFilterSpec {
            max_abs_rank_corr: Some(0.),
            ..Default::default()
        },
        FactorSetFilterSpec {
            min_two_sided_turnover: Some(-0.1),
            ..Default::default()
        },
        FactorSetFilterSpec {
            min_autocorr: Some(0.9),
            max_autocorr: Some(0.2),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            s.preview_study_factor_set(None, &spec),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    let input = |name: &str, ids: Vec<i64>| CreateStudyFactorSetInput {
        name: name.into(),
        description: None,
        tags: Vec::new(),
        source_kind: FactorSetSourceKind::Manual,
        source_model_id: None,
        spec: Default::default(),
        factor_ids: Some(ids),
    };
    for name in ["  ", "a\nb", &"长".repeat(81)] {
        assert!(matches!(
            s.create_study_factor_set(None, &input(name, vec![a.id])),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    db.execute(
        "UPDATE study_factors SET status='evaluated' WHERE factor_id IN (?,?)",
        [a.id, b.id],
    )
    .unwrap();
    assert_eq!(
        s.preview_study_factor_set(None, &Default::default())
            .unwrap()
            .selected_count,
        3
    );
    assert_eq!(
        s.preview_study_factor_set(
            None,
            &FactorSetFilterSpec {
                accepted_only: true,
                ..Default::default()
            }
        )
        .unwrap()
        .selected_count,
        1
    );
    assert!(
        s.create_study_combine_run(None, &Default::default())
            .is_err()
    );
    let set = s
        .create_study_factor_set(None, &input("pool", vec![a.id, b.id]))
        .unwrap();
    let run = CreateStudyCombineRunInput {
        factor_set_id: Some(set.set.id),
        ..Default::default()
    };
    assert_eq!(
        s.create_study_combine_run(None, &run)
            .unwrap()
            .input_factor_ids,
        [a.id, b.id]
    );
    db.execute(
        "UPDATE study_factors SET status='rejected'  WHERE factor_id=?",
        [b.id],
    )
    .unwrap();
    assert!(matches!(
        s.create_study_combine_run(None, &run),
        Err(FactorServiceError::InvalidInput(_))
    ));
    db.execute(
        "UPDATE studies SET current_segment_seq=2 WHERE id=?",
        [study.id],
    )
    .unwrap();
    assert!(matches!(
        s.update_study_factor_set(None, set.set.id, &Default::default()),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.create_study_factor_set(None, &input("locked", vec![a.id])),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert_eq!(
        s.get_study_factor_set(None, set.set.id)
            .unwrap()
            .factor_ids
            .len(),
        2
    );
}

#[test]
fn representative_metadata_skips_corrupt_blobs_and_checks_config() {
    let f = Fixture::new();
    let s = &f.store;
    let a = expression(s, "close", FactorSource::Manual);
    let b = expression(s, "open", FactorSource::Manual);
    s.upsert_fingerprints(&[(a, &fingerprint("x")), (b, &fingerprint("other"))])
        .unwrap();
    let conn = Connection::open(s.path()).unwrap();
    conn.execute(
        "INSERT INTO factor_curations(factor_id, curation_version, verdict,
        canonical_hash,oriented_canonical_hash,canonical_factor_id,asset_scope,
        ast_nodes,ast_depth,warmup_days,fp_config_hash,curated_at)
        SELECT id,?,'keep','c','c',id,'universal',1,1,0,'x','d' FROM factors",
        [CURATION_VERSION],
    )
    .unwrap();
    let sha = s
        .active_fingerprint_blob_hashes()
        .unwrap()
        .pop_first()
        .unwrap();
    std::fs::write(
        qsuite_storage::blobs::blob_path(&s.blobs_dir(), &sha).unwrap(),
        [0],
    )
    .unwrap();
    let mut reps = Vec::new();
    s.research_session(true)
        .unwrap()
        .visit_representative_metadata(&Default::default(), |c, source, has| {
            reps.push((c.factor_id, source, has))
        })
        .unwrap();
    assert_eq!(
        reps,
        [
            (a, FactorSource::Manual, true),
            (b, FactorSource::Manual, false)
        ]
    );
    // `list_fingerprints` is pure SQLite metadata and succeeds even when the CAS blob is corrupted.
    let records = s.list_fingerprints("x", &[a, b]).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].factor_id, a);
    assert_eq!(records[0].blob_sha256.as_str(), sha);
    assert!(matches!(
        qsuite_storage::blobs::read_blob(&s.blobs_dir(), records[0].blob_sha256.as_str()),
        Err(qsuite_storage::StorageError::BlobHashMismatch { .. })
    ));
}

fn decode_fingerprint_record(
    blobs_dir: &std::path::Path,
    rec: &qsuite_factor_types::FingerprintRecord,
) -> FactorFingerprint {
    use std::io::Read;
    let compressed = qsuite_storage::blobs::read_blob(blobs_dir, rec.blob_sha256.as_str()).unwrap();
    let expected = rec.sample_days.checked_mul(rec.security_count).unwrap();
    let mut bytes = Vec::with_capacity(expected);
    flate2::read::ZlibDecoder::new(compressed.as_slice())
        .read_to_end(&mut bytes)
        .unwrap();
    assert_eq!(bytes.len(), expected);
    FactorFingerprint {
        fp_config_hash: rec.fp_config_hash.clone(),
        data_latest_date: rec.data_latest_date,
        start_date: rec.start_date,
        end_date: rec.end_date,
        universe: rec.universe.clone(),
        neutralize: rec.neutralize,
        sample_days: rec.sample_days,
        security_count: rec.security_count,
        coverage_ratio: rec.coverage_ratio,
        data: bytes.into_iter().map(|b| b as i8).collect(),
    }
}

#[test]
fn fingerprint_metadata_reads_pure_sqlite_and_decodes_from_cas() {
    let f = Fixture::new();
    let s = &f.store;
    let a = expression(s, "close", FactorSource::Manual);
    let b = expression(s, "open", FactorSource::Manual);
    let fp = fingerprint("config");
    s.upsert_fingerprints(&[(a, &fp), (b, &fp)]).unwrap();
    let ids: Vec<_> = std::iter::once(a).chain(-510..0).chain([b]).collect();
    let records = s.list_fingerprints("config", &ids).unwrap();
    assert_eq!(records.len(), 2);
    for (rec, id) in records.into_iter().zip([a, b]) {
        assert_eq!(rec.factor_id, id);
        let decoded = decode_fingerprint_record(&s.blobs_dir(), &rec);
        assert_fingerprint_eq(&decoded, &fp);
    }
}

#[test]
fn source_specs_and_fingerprints_load_pure_sqlite_without_touching_blobs() {
    let f = Fixture::new();
    let s = &f.store;
    let expr = create(s, "spec_expr", "close", &[]).unwrap();
    let fp = fingerprint("spec_cfg");
    s.upsert_fingerprints(&[(expr.id, &fp)]).unwrap();

    // Seed combine and gru metadata referencing non-existent CAS blobs; pure-SQLite reads must succeed.
    let missing_sha = "a".repeat(64);
    let (combine_id, gru_id) = s
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(market,name,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                 VALUES('cn_a','spec_comb','linear',NULL,'h_sc',NULL,NULL,'combine','2025-01-01','2025-01-01')",
                [],
            )?;
            let comb_id = tx.last_insert_rowid();
            let cfg = qsuite_factor_types::combine::CombineConfig {
                linear: Some(qsuite_factor_types::combine::LinearTrainParams {
                    method: qsuite_factor_types::combine::LinearMethod::EqualRank,
                    ..Default::default()
                }),
                ..Default::default()
            };
            let snap = LgbmInputFactorSnapshot {
                id: Some(expr.id),
                name: "spec_expr".into(),
                expr_hash: expr.expr_hash.clone(),
                warmup_days: 0,
                expr_toml: expr.expr_toml.clone().unwrap(),
            };
            tx.execute(
                "INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,extra_factors_json,model_blob_sha256,folds_json,feature_importance_json,oos_predicted_cells)
                 VALUES(?1,'all-stock','000300.SH',0,'2024-01-01','2024-01-10',?2,?3,'[]',?4,'[]','[]',10)",
                rusqlite::params![
                    comb_id,
                    serde_json::to_string(&cfg).unwrap(),
                    serde_json::to_string(&[snap]).unwrap(),
                    missing_sha,
                ],
            )?;
            tx.execute(
                "INSERT INTO factors(market,name,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                 VALUES('cn_a','spec_gru','gru',NULL,'h_sg',NULL,NULL,'gru','2025-01-01','2025-01-01')",
                [],
            )?;
            let g_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells)
                 VALUES(?1,'all-stock','000300.SH',0,'2024-01-01','2024-01-10',?2,'[]',?3,'[]',10)",
                rusqlite::params![
                    g_id,
                    serde_json::to_string(&qsuite_factor_types::gru::GruTrainConfig::default()).unwrap(),
                    missing_sha,
                ],
            )?;
            Ok((comb_id, g_id))
        })
        .unwrap();

    // Remove the expression fingerprint blob to prove `list_fingerprints` never touches disk.
    let sha = s
        .list_fingerprints("spec_cfg", &[expr.id])
        .unwrap()
        .pop()
        .unwrap()
        .blob_sha256;
    std::fs::remove_file(qsuite_storage::blobs::blob_path(&s.blobs_dir(), sha.as_str()).unwrap())
        .unwrap();
    let meta = s.list_fingerprints("spec_cfg", &[expr.id]).unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0].blob_sha256, sha);

    assert!(matches!(
        s.get_factor_source_spec(expr.id).unwrap(),
        qsuite_factor_types::FactorSourceSpec::Expr { factor_id, .. } if factor_id == expr.id
    ));
    assert!(matches!(
        s.get_factor_source_spec(combine_id).unwrap(),
        qsuite_factor_types::FactorSourceSpec::Combine { factor_id, model_blob_sha256, .. }
            if factor_id == combine_id && model_blob_sha256.as_str() == missing_sha
    ));
    assert!(matches!(
        s.get_factor_source_spec(gru_id).unwrap(),
        qsuite_factor_types::FactorSourceSpec::Gru { factor_id, model_blob_sha256, .. }
            if factor_id == gru_id && model_blob_sha256.as_str() == missing_sha
    ));
    let batch = s
        .list_factor_source_specs(&[gru_id, expr.id, combine_id])
        .unwrap();
    assert_eq!(batch.len(), 3);

    // Malformed stored neutralize / date / universe / benchmark rows are rejected at the SQLite boundary.
    for (col, val) in [
        ("neutralize", "not_a_mode"),
        ("data_latest_date", "bad-date"),
        ("start_date", "bad-date"),
        ("end_date", "bad-date"),
    ] {
        s.write_tx(|tx| {
            tx.execute(
                &format!("UPDATE factor_fingerprints SET {col} = ?1 WHERE factor_id = ?2"),
                rusqlite::params![val, expr.id],
            )?;
            Ok(())
        })
        .unwrap();
        assert!(
            s.list_fingerprints("spec_cfg", &[expr.id]).is_err(),
            "{col}"
        );
        s.write_tx(|tx| {
            let restore = if col == "neutralize" {
                "none"
            } else {
                "2024-01-02"
            };
            tx.execute(
                &format!("UPDATE factor_fingerprints SET {col} = ?1 WHERE factor_id = ?2"),
                rusqlite::params![restore, expr.id],
            )?;
            Ok(())
        })
        .unwrap();
    }
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE factor_combine_specs SET train_universe = 'bad-univ' WHERE factor_id = ?1",
            [combine_id],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(s.get_factor_source_spec(combine_id).is_err());
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE factor_combine_specs SET train_universe = 'all-stock', train_benchmark = 'bad-bench' WHERE factor_id = ?1",
            [combine_id],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(s.get_factor_source_spec(combine_id).is_err());
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE factor_gru_specs SET train_benchmark = 'bad-bench' WHERE factor_id = ?1",
            [gru_id],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(s.get_factor_source_spec(gru_id).is_err());
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE factor_gru_specs SET train_universe = 'bad-univ', train_benchmark = '000300.SH' WHERE factor_id = ?1",
            [gru_id],
        )?;
        Ok(())
    })
    .unwrap();
    assert!(s.get_factor_source_spec(gru_id).is_err());
}

#[test]
fn v13_models_migrate_losslessly_and_failures_roll_back() {
    use qsuite_factor_types::combine::{FoldModelSnapshot, decode_fold_models_blob};
    use qsuite_storage::blobs::{blob_path, read_blob};
    use sha2::{Digest, Sha256};

    let f = Fixture::empty();
    let legacy = f.dir.join("artifacts/models");
    let blobs = f.dir.join("blobs");
    let relative = "0123456789abcdef/fold_0.txt";
    let path = legacy.join(relative);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::create_dir_all(f.dir.join("db")).unwrap();
    let db_path = f.dir.join("db/qsuite.db");
    let mut db = Connection::open(&db_path).unwrap();
    assert!(active_model_blob_hashes_in(&db).unwrap().is_empty());
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..13]).unwrap();
    db.execute_batch(
        "INSERT INTO factors(id,kind,expr_toml,expr_hash,source,created_at,updated_at)
        VALUES(7,'lgbm','','combo','manual','d','d');",
    )
    .unwrap();
    let text = "tree\nversion=v4\n";
    let raw = serde_json::json!([{
        "fold_index":0,"pred_start":"2025-01-02","pred_end":"2025-01-03","best_iteration":3,
        "model_path": relative,"sha256": format!("{:x}", Sha256::digest(text.as_bytes()))
    }])
    .to_string();
    db.execute("INSERT INTO factor_lgbm_specs(factor_id, train_universe, train_benchmark, train_min_list_days,
        train_start_date,train_end_date,combine_config_json,input_factors_json,model_artifacts_json,
        folds_json,feature_importance_json,oos_predicted_cells) VALUES(7,'all-stock','index',30,'s','e','{}','[]',?1,'[]','[]',1)",[&raw]).unwrap();
    assert!(active_model_blob_hashes_in(&db).unwrap().is_empty());
    assert!(active_blob_hashes_in(&db).unwrap().is_empty());
    assert!(migrate_factor_namespace_with_paths(&mut db, None, None).is_err());
    std::fs::write(&path, "corrupt").unwrap();
    assert!(
        migrate_factor_namespace(&mut db)
            .unwrap_err()
            .to_string()
            .contains("SHA-256 mismatch")
    );
    assert_eq!(factor_version(&db), 13);
    assert!(
        db.prepare("SELECT model_blob_sha256 FROM factor_lgbm_specs")
            .is_err()
    );
    assert_eq!(
        db.query_row(
            "SELECT model_artifacts_json FROM factor_lgbm_specs",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        raw
    );

    std::fs::write(&path, text).unwrap();
    migrate_factor_namespace(&mut db).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert!(
        db.prepare("SELECT model_artifacts_json FROM factor_lgbm_specs")
            .is_err()
    );
    let sha: String = db
        .query_row(
            "SELECT model_blob_sha256 FROM factor_combine_specs WHERE factor_id=7",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        blob_path(&blobs, &sha).unwrap(),
        blobs.join(&sha[..2]).join(&sha)
    );
    let bundle = read_blob(&blobs, &sha).unwrap();
    assert_eq!(
        decode_fold_models_blob(&bundle).unwrap(),
        [FoldModelSnapshot {
            fold_index: 0,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-01-03".parse().unwrap(),
            best_iteration: 3,
            model_str: text.into(),
            members: Vec::new(),
            linear: None,
            active_input_indices: None,
        }]
    );
    assert_eq!(std::fs::read_to_string(path).unwrap(), text);
    assert_eq!(
        FactorService::open_pool_default(db_path)
            .unwrap()
            .active_model_blob_hashes()
            .unwrap(),
        std::collections::BTreeSet::from([sha])
    );
}

#[test]
fn populated_v14_preserves_studies_models_and_factor_sequence() {
    let (_fixture, mut db) = populated_v8();
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..14]).unwrap();
    db.execute_batch("ALTER TABLE factor_lgbm_specs DROP COLUMN model_artifacts_json;
UPDATE factors SET source_model='model' WHERE id=7;
INSERT INTO factors(id,kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES(9,'lgbm','','combo','manual','old','new');
INSERT INTO factor_parents VALUES(9,7);
INSERT INTO factor_fingerprints VALUES(4,7,'fp','d','s','e','u','sector',1,1,1,X'02','created');
INSERT INTO study_factor_sets(id,study_id,name,source_kind,created_at,updated_at) VALUES(5,1,'inputs','manual','old','new');
INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(5,7);
INSERT INTO factor_lgbm_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,folds_json,feature_importance_json,oos_predicted_cells,factor_set_id,model_blob_sha256)
VALUES(9,'all-stock','000300.SH',30,'2020-01-01','2021-01-01','{}','[]','[]','[]',123,5,'lgbm-blob');
UPDATE sqlite_sequence SET seq=99 WHERE name='factors';").unwrap();
    assert_eq!(factor_version(&db), 14);
    assert_eq!(
        active_blob_hashes_in(&db).unwrap(),
        ["lgbm-blob".to_string()].into()
    );
    let blobs = Fixture::empty();
    migrate_factor_namespace_with_paths(&mut db, None, Some(&blobs.dir.join("blobs"))).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_fk(&db);
    assert!(db.prepare("SELECT 1 FROM factors f JOIN study_factors sf ON sf.factor_id=f.id JOIN studies s ON s.id=sf.study_id
JOIN factor_evals e ON e.factor_id=f.id JOIN factor_fingerprints fp ON fp.factor_id=f.id
JOIN study_factor_set_items i ON i.factor_id=f.id JOIN study_factor_sets fs ON fs.id=i.set_id
JOIN factor_parents p ON p.parent_id=f.id JOIN factor_combine_specs l ON l.factor_id=p.child_id AND l.factor_set_id=fs.id
JOIN factors m ON m.id=l.factor_id
WHERE f.kind='expr' AND f.source_model='model' AND f.canonical_hash='h' AND sf.status='accepted' AND sf.status_note='keep' AND e.id=11 AND fp.id=4 AND m.kind='lgbm' AND l.model_blob_sha256='lgbm-blob'").unwrap().exists([]).unwrap());
    db.execute_batch("INSERT INTO factors(kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES('gru',NULL,'gru-hash','gru','old','new');").unwrap();
    assert_eq!(db.last_insert_rowid(), 100);
    db.execute_batch("INSERT INTO factor_gru_specs VALUES(100,'all-stock','000300.SH',30,'2020-01-01','2021-01-01','{}','[]','gru-blob','[]',123,5)").unwrap();
    assert_eq!(
        active_model_blob_hashes_in(&db).unwrap(),
        ["gru-blob".to_string(), "lgbm-blob".to_string()].into()
    );
    assert_fk(&db);
}

#[test]
fn accepted_ids_use_a_reader_and_are_rechecked_at_commit() {
    use qsuite_storage::sqlite::SqlitePool;
    let f = Fixture::new();
    let pool = SqlitePool::open_with_init(
        f.store.path(),
        &Default::default(),
        1,
        migrate_factor_schema,
    )
    .unwrap();
    let store = FactorService::from_pool(pool.clone());
    let sid = store.resolve_study(None).unwrap().id;
    let a = create_accepted(&store, "first", "close");
    let b = create_accepted(&store, "second", "open");
    // A missing task fails every fenced write, but must not prevent this read.
    let reader = FactorService::from_pool(pool.for_task(i64::MAX, 1));
    let history = reader.accepted_factor_ids_in_study(sid).unwrap();
    assert_eq!(history, [a.id, b.id]);
    pool.write_tx(|tx| -> Result<_, FactorServiceError> {
        assert!(FactorService::accepted_factor_ids_match_in(
            tx, sid, &history
        )?);
        tx.execute(
            "UPDATE study_factors SET status='evaluated' WHERE factor_id=?",
            [a.id],
        )?;
        assert!(!FactorService::accepted_factor_ids_match_in(
            tx, sid, &history
        )?);
        assert!(!FactorService::accepted_factor_ids_match_in(tx, sid, &[])?);
        assert!(FactorService::accepted_factor_ids_match_in(
            tx,
            sid,
            &[b.id]
        )?);
        Ok(())
    })
    .unwrap();
    assert_eq!(store.accepted_factor_ids_in_study(sid).unwrap(), [b.id]);
}

#[test]
fn gru_mining_archives_atomically_in_shared_pool() {
    use qsuite_storage::sqlite::SqlitePool;
    let f = Fixture::new();
    let pool = SqlitePool::open_with_init(
        f.store.path(),
        &Default::default(),
        2,
        migrate_factor_schema,
    )
    .unwrap();
    let store = FactorService::from_pool(pool.clone());
    let range = test_range(&store, "gru_range");
    let parent = create_accepted(&store, "parent", "open");
    let mut eval = report(&parent, "000300.SH");
    eval.expr_hash = "gru-hash".into();
    let run = store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(range.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "config",
            config_toml: "",
        })
        .unwrap();
    let update = |status| {
        store
            .update_gru_mining_run(UpdateGruMiningRunInput {
                run_id: run.id,
                status,
                error_message: None,
            })
            .unwrap()
    };
    update(GruMiningRunStatus::Running);
    let sha = "a".repeat(64);
    let save = |trial_index| {
        let fp = fingerprint("gru-fp");
        let prepared = store.prepare_fingerprint_blob(&fp).unwrap();
        pool.write_tx(|tx| -> Result<_, FactorServiceError> {
            let (factor, _) = FactorService::create_gru_factor_with_prepared_fp_in(
                tx,
                CreateGruFactorInput {
                    name: Some("net"),
                    description: None,
                    status: FactorStatus::Accepted,
                    source: FactorSource::Gru,
                    mining_arena_id: run.mining_arena_id,
                    job_id: None,
                    study_id: None,
                    segment_seq: None,
                    model_blob_sha256: &sha,
                    factor_set_id: None,
                    gru_config: &Default::default(),
                    extra_factors: &[],
                    folds: &[],
                    oos_predicted_cells: 3,
                    report: &eval,
                    fingerprint: Some(&fp),
                },
                Some(&prepared),
            )?;
            FactorService::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: run.id,
                    trial_index,
                    factor_id: Some(factor.id),
                    spec_hash: &eval.expr_hash,
                    candidate_json: "{}",
                    outcome: GruMiningOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 42,
                },
            )
        })
    };
    assert!(save(1).is_err());
    assert!(store.get_global_factor_detail("net").is_err());
    let attempt = save(0).unwrap();
    let detail = store.get_global_factor_detail("net").unwrap();
    assert_eq!(detail.factor.kind, FactorKind::Gru);
    assert_eq!(
        detail.factor.discovery_end_date.as_deref(),
        Some("2025-12-31")
    );
    assert_eq!(detail.evals.len(), 1);
    assert_eq!(detail.arena_memberships.len(), 1);
    assert_eq!(detail.gru_spec.unwrap().model_blob_sha256, sha);
    assert_eq!(store.list_gru_mining_attempts(run.id).unwrap(), [attempt]);
    let done = update(GruMiningRunStatus::Completed);
    assert_eq!(store.get_gru_mining_run(run.id).unwrap(), done);
    assert_eq!((done.total_accepted, done.trials_completed), (1, 1));
    assert!(done.finished_at.is_some());
    let mut rows = store
        .list_fingerprints("gru-fp", &[detail.factor.id])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_fingerprint_eq(
        &decode_fingerprint_record(&store.blobs_dir(), &rows.pop().unwrap()),
        &fingerprint("gru-fp"),
    );
    let mut hashes = store.active_fingerprint_blob_hashes().unwrap();
    assert_eq!(hashes.len(), 1);
    hashes.insert(sha);
    assert_eq!(store.active_blob_hashes().unwrap(), hashes);
}

#[test]
fn large_pool_scalar_preview_and_cancel() {
    use rusqlite::params;
    use std::sync::atomic::AtomicBool;
    let f = Fixture::new();
    let s = &f.store;
    let study_id = s.resolve_study(None).unwrap().id;
    let tpl = create_accepted(s, "tpl", "open").id;
    let total = 40_219usize;
    {
        let mut db = Connection::open(s.path()).unwrap();
        let tx = db.transaction().unwrap();
        tx.execute(
            "UPDATE study_factors SET status='evaluated' WHERE factor_id=?1",
            [tpl],
        )
        .unwrap();
        {
            let mut ins_f = tx
                .prepare(
                    "INSERT INTO factors(id,kind,name,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES(?1,'expr',?2,'open',?3,?3,?3,'llm','2025-01-01','2025-01-01')",
                )
                .unwrap();
            let mut ins_sf = tx
                .prepare(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'evaluated','seeded','2025-01-01','2025-01-01')",
                )
                .unwrap();
            let mut ins_ev = tx
                .prepare(
                    "INSERT INTO factor_evals(
                        id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,
                        trading_days,universe,benchmark,min_list_days,neutralize,exec_price,
                        truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,
                        rank_ic_mean,rank_ic_ir,excess_pnl,total_excess_return,ann_excess_return,
                        ann_raw_return,ir,max_drawdown,max_dd_days,win_days_ratio,fitness,
                        avg_long_count,avg_pool_count,two_sided_turnover,
                        limit_up_blocked_count,limit_up_blocked_ratio,
                        limit_down_blocked_count,suspended_blocked_count,
                        detail_json,evaluated_at
                     )
                     SELECT ?1,?1,eval_config_hash,data_latest_date,start_date,end_date,
                            trading_days,universe,benchmark,min_list_days,neutralize,exec_price,
                            truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,
                            rank_ic_mean,rank_ic_ir,excess_pnl,total_excess_return,ann_excess_return,
                            ann_raw_return,?2,max_drawdown,max_dd_days,win_days_ratio,?3,
                            avg_long_count,avg_pool_count,two_sided_turnover,
                            limit_up_blocked_count,limit_up_blocked_ratio,
                            limit_down_blocked_count,suspended_blocked_count,
                            '{}',evaluated_at
                     FROM factor_evals WHERE factor_id=?4 LIMIT 1",
                )
                .unwrap();
            let mut ins_sse = tx
                .prepare(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
                     VALUES(?1,?2,1,?2)",
                )
                .unwrap();
            for i in 2..=total {
                let id = i as i64;
                let ir = (i % 200) as f64 * 0.01;
                let fitness = i as f64 * 0.0001;
                ins_f
                    .execute(params![id, format!("f_{i}"), format!("h_{i}")])
                    .unwrap();
                ins_sf.execute(params![study_id, id]).unwrap();
                ins_ev.execute(params![id, ir, fitness, tpl]).unwrap();
                ins_sse.execute(params![study_id, id]).unwrap();
            }
        }
        tx.commit().unwrap();
    }

    let mut fp_a = fingerprint("cluster_cfg");
    fp_a.neutralize = NeutralizeMode::Sector;
    let mut fp_b = fingerprint("cluster_cfg");
    fp_b.neutralize = NeutralizeMode::Sector;
    fp_b.data = vec![127, -128, 0, 127, -128, 0];
    let top_a = total as i64;
    let top_b = (total - 1) as i64;
    let top_c = (total - 2) as i64;
    s.upsert_fingerprints(&[(top_a, &fp_a), (top_b, &fp_a), (top_c, &fp_b)])
        .unwrap();

    // 1. Unfiltered 40,219 pool preview truncates payload items to 500 while keeping exact counts.
    let base = s
        .preview_study_factor_set(None, &Default::default())
        .unwrap();
    assert_eq!(base.source_count, total);
    assert_eq!(base.selected_count, total);
    assert!(base.items_truncated);
    assert_eq!(base.items.len(), 500);

    let spec = FactorSetFilterSpec {
        max_abs_rank_corr: Some(0.6),
        ..Default::default()
    };
    let start = std::time::Instant::now();
    let preview = s.preview_study_factor_set(None, &spec).unwrap();
    eprintln!("40219 scalar preview {:?}", start.elapsed());
    assert_eq!(preview, base);
    assert_eq!(
        (
            preview.metric_passed_count,
            preview.corr_folded_count,
            preview.missing_fingerprint_count
        ),
        (total, 0, 0)
    );
    assert_eq!(preview.items[0].factor_id, top_a);
    assert!(preview.items[0].has_fingerprint);
    let saved = s
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "large".into(),
                description: None,
                tags: Vec::new(),
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec,
                factor_ids: None,
            },
        )
        .unwrap();
    assert_eq!(saved.set.progress_total, Some(total));
    assert_eq!(saved.set.status, FactorSetStatus::Queued);
    let cancelled = AtomicBool::new(true);
    assert!(matches!(
        s.preview_study_factor_set_cancellable(None, &Default::default(), Some(&cancelled)),
        Err(FactorServiceError::Interrupted(_))
    ));
}

#[test]
fn study_with_saved_backtest_run_exits_draft_and_locks_contract() {
    let f = Fixture::empty();
    let s = &f.store;
    let created = seed_test_study(s, "qa_untouched", true);
    assert!(s.get_study_detail("qa_untouched").unwrap().is_draft);

    // Simulate backtest namespace tables present in shared qsuite.db.
    {
        let db = Connection::open(f.dir.join("factors.db")).unwrap();
        db.execute_batch(
            "CREATE TABLE backtest_runs (
                id INTEGER PRIMARY KEY,
                study_id INTEGER REFERENCES studies(id),
                segment_seq INTEGER
             );
             CREATE TABLE backtest_tasks (
                task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id),
                study_id INTEGER REFERENCES studies(id),
                segment_seq INTEGER NOT NULL
             );
             INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
             VALUES ('jobs', 16, 'converge_task_lifecycle', 'test', '2026-01-01T00:00:00Z');",
        )
        .unwrap();
        // Unrelated study or empty table keeps qa_untouched in draft.
        assert!(s.get_study_detail("qa_untouched").unwrap().is_draft);

        // Saving a backtest run under the study immediately exits draft mode.
        db.execute(
            "INSERT INTO backtest_runs (id, study_id, segment_seq) VALUES (1, ?1, 1)",
            [created.id],
        )
        .unwrap();
    }

    assert!(!s.get_study_detail("qa_untouched").unwrap().is_draft);
    for bad in [
        UpdateStudyInput {
            universe: Some("000016.SH"),
            ..Default::default()
        },
        UpdateStudyInput {
            benchmark: Some("000016.SH"),
            ..Default::default()
        },
        UpdateStudyInput {
            exec_price: Some("vwap"),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            s.update_study("qa_untouched", bad),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
    }

    // Metadata updates (name & description) remain allowed after contract lock.
    let updated = s
        .update_study(
            "qa_untouched",
            UpdateStudyInput {
                name: Some("qa_locked"),
                description: Some("locked by backtest run"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated.name, "qa_locked");
    assert_eq!(updated.benchmark, "000300.SH");
    assert_eq!(updated.exec_price, "open");
}

#[test]
fn update_study_fee_bps_validates_bounds_and_draft_lock() {
    let f = Fixture::empty();
    let s = &f.store;
    let created = seed_test_study(s, "fee_draft", true);
    assert!(s.get_study_detail("fee_draft").unwrap().is_draft);

    for fee in [0.0, 7.5, 500.0] {
        let updated = s
            .update_study(
                "fee_draft",
                UpdateStudyInput {
                    fee_bps: Some(fee),
                    ..Default::default()
                },
            )
            .unwrap();
        assert_eq!(updated.fee_bps, fee);
    }

    for invalid_fee in [-0.1, 500.1, f64::NAN, f64::INFINITY] {
        let err = s
            .update_study(
                "fee_draft",
                UpdateStudyInput {
                    fee_bps: Some(invalid_fee),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, FactorServiceError::InvalidInput(ref msg) if msg == "fee_bps must be finite and within 0..=500"),
            "unexpected error for fee_bps={invalid_fee}: {err:?}"
        );
    }
    assert_eq!(
        s.get_study_detail("fee_draft").unwrap().study.fee_bps,
        500.0
    );

    // Research activity exits draft and locks fee_bps.
    s.test_create_factor_in_study(created.id, expr_input("[steps]\noutput='open'"))
        .unwrap();
    assert!(!s.get_study_detail("fee_draft").unwrap().is_draft);
    let locked_err = s
        .update_study(
            "fee_draft",
            UpdateStudyInput {
                fee_bps: Some(15.0),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        matches!(locked_err, FactorServiceError::StudyBoundaryViolation(ref msg) if msg == "study contract is locked after research activity begins"),
        "unexpected lock error: {locked_err:?}"
    );
    assert_eq!(
        s.get_study_detail("fee_draft").unwrap().study.fee_bps,
        500.0
    );
}

#[test]
fn v16_migrates_fingerprints_in_batches_and_reclaims_database_space() {
    use flate2::{Compression, write::ZlibEncoder};
    use std::io::Write;

    let dir = Fixture::empty_dir();
    let db_path = dir.join("factors.db");
    let mut db = legacy_db_at(&dir, 8);
    db.execute_batch("INSERT INTO factors(id,kind,expr_toml,expr_hash,status,source,created_at,updated_at,canonical_hash)
        VALUES(7,'expr','formula','h','accepted','manual','old','new','h')").unwrap();
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..15]).unwrap();
    db.execute_batch("ALTER TABLE factor_lgbm_specs DROP COLUMN model_artifacts_json")
        .unwrap();
    let mut fp = fingerprint("fp257");
    fp.security_count = 4096;
    fp.data = (0..8192u32)
        .map(|i| i.wrapping_mul(2654435761).rotate_left(i % 32) as i8)
        .collect();
    let mut encoder = ZlibEncoder::new(Vec::new(), Compression::none());
    encoder
        .write_all(&fp.data.iter().map(|&x| x as u8).collect::<Vec<_>>())
        .unwrap();
    let bytes = encoder.finish().unwrap();
    db.execute(
        "WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i<257)
        INSERT INTO factor_fingerprints SELECT i,7,'fp'||i,'2025-02-03','2025-01-02','2025-01-31',
        'all-stock',?1,2,4096,0.625,?2,'created' FROM ids",
        rusqlite::params![fp.neutralize.to_string(), bytes],
    )
    .unwrap();
    assert!(active_fingerprint_blob_hashes_in(&db).unwrap().is_empty());
    assert!(migrate_factor_namespace_with_paths(&mut db, None, None).is_err());
    assert_eq!(factor_version(&db), 15);
    assert!(
        db.prepare("SELECT blob_sha256 FROM factor_fingerprints")
            .is_err()
    );
    let size = || std::fs::metadata(&db_path).unwrap().len();
    let before = size();
    migrate_factor_namespace(&mut db).unwrap();
    assert!(size() < before / 2);
    let f = Fixture {
        store: FactorService::open_pool_default(db_path.clone()).unwrap(),
        dir,
    };
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert!(
        db.prepare("SELECT fingerprint_blob FROM factor_fingerprints")
            .is_err()
    );
    let hashes = f.store.active_blob_hashes().unwrap();
    assert_eq!(hashes.len(), 1);
    let sha = hashes.first().unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM factor_fingerprints WHERE blob_sha256=?1",
            [sha],
            |row| row.get::<_, usize>(0)
        )
        .unwrap(),
        257
    );
    assert_eq!(
        qsuite_storage::blobs::read_blob(&f.dir.join("factors.blobs"), sha).unwrap(),
        bytes
    );
    let accepted = f.store.list_accepted_fingerprints("fp257").unwrap();
    assert_eq!(accepted.len(), 1);
    assert_eq!(accepted[0].0, 7);
    assert_fingerprint_eq(&accepted[0].1, &fp);
    let raw = f
        .store
        .list_fingerprints("fp257", &[7])
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(raw.blob_sha256.as_str(), sha);
    assert_eq!(
        qsuite_storage::blobs::read_blob(&f.dir.join("factors.blobs"), raw.blob_sha256.as_str())
            .unwrap(),
        bytes
    );
    assert_fingerprint_eq(
        &decode_fingerprint_record(&f.dir.join("factors.blobs"), &raw),
        &fp,
    );
}

#[test]
fn factor_set_pool_respects_curation_without_rewriting_saved_members() {
    let f = Fixture::empty();
    let s = &f.store;
    seed_test_study(s, "pool", true);
    let db = Connection::open(s.path()).unwrap();
    let mut ids = Vec::new();
    for (name, expr) in [
        ("clone", "open"),
        ("expired", "high"),
        ("skip", "low"),
        ("future", "close"),
        ("accepted", "high + low"),
        ("etf", "close + high"),
        ("forced", "open + low"),
    ] {
        let id = create_accepted(s, name, expr).id;
        s.set_curation_override(name, Some(CurationOverride::ForceKeep))
            .unwrap();
        ids.push(id);
    }
    let saved = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({"name":"before"})).unwrap(),
        )
        .unwrap();
    assert_eq!(saved.set.status, FactorSetStatus::Ready);
    assert_eq!(saved.set.build_task_id, None);
    db.execute(
        "UPDATE study_factors SET status='evaluated' WHERE factor_id<>?",
        [ids[4]],
    )
    .unwrap();
    for (id, (verdict, manual, scope)) in ids.iter().zip([
        ("dup_near_identical", None, "universal"),
        ("low_coverage", None, "stock_only"),
        ("keep", Some("force_skip"), "stock_only"),
        ("degenerate_ties", None, "stock_only"),
        ("dup_algebraic", Some("force_skip"), "etf_only"),
        ("keep", None, "etf_only"),
        ("dup_algebraic", Some("force_keep"), "stock_only"),
    ]) {
        let canonical = match verdict {
            "keep" => Some(*id),
            "low_coverage" | "degenerate_ties" => None,
            _ => Some(ids[5]),
        };
        db.execute(
            "UPDATE factor_curations SET verdict=?,manual_override=?,asset_scope=?,canonical_factor_id=? WHERE factor_id=?",
            rusqlite::params![verdict, manual, scope, canonical, id],
        )
        .unwrap();
    }
    assert_eq!(s.get_study_detail("pool").unwrap().evaluated_expr_count, 2);
    let preview = s
        .preview_study_factor_set(None, &Default::default())
        .unwrap();
    assert_eq!(
        preview
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        [ids[4], ids[6]]
    );
    assert_eq!(
        s.get_study_factor_set(None, saved.set.id)
            .unwrap()
            .factor_ids,
        ids
    );
}

#[test]
fn queued_factor_set_blocks_consumers_and_late_commits() {
    use serde_json::json;
    let f = Fixture::new();
    let s = &f.store;
    let a = create_accepted(s, "a", "open").id;
    create_accepted(s, "b", "close");
    let make = |v| s.create_study_factor_set(None, &serde_json::from_value(v).unwrap());
    let queued = make(json!({"name":"queued","spec":{"max_abs_rank_corr":0.7}}))
        .unwrap()
        .set;
    let id = queued.id;
    let task = queued.build_task_id.unwrap();
    assert_eq!(queued.status, FactorSetStatus::Queued);
    assert_eq!(queued.factor_count, 0);
    assert_eq!(queued.progress_total, Some(2));
    assert!(matches!(
        s.delete_study_factor_set(None, id),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        make(json!({"name":"child","spec":{"parent_set_id":id}})),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        make(json!({"name":"child","spec":{"secondary_set_id":id}})),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        s.create_study_combine_run(
            None,
            &CreateStudyCombineRunInput {
                factor_set_id: Some(id),
                ..Default::default()
            }
        ),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(
        !s.complete_factor_set_build(task, 0, queued.study_id, 1, id, &[(a, 0)], None, &[])
            .unwrap()
    );
}

#[test]
fn factor_set_preview_has_fingerprint_isolates_future_and_other_study_fingerprints() {
    let f = Fixture::empty();
    let s = &f.store;
    let study_a = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "study_a",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-06-28".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2024-07-01".into(),
                    end_date: Some("2024-12-31".into()),
                },
            ],
            phases: &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();
    let study_b = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "study_b",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-07-01".into(),
                    end_date: Some("2024-12-31".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2025-01-02".into(),
                    end_date: None,
                },
            ],
            phases: &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();

    let expr1 = "[steps]\noutput = 'ts_ret(close, 7) * 1.123'";
    let expr2 = "[steps]\noutput = 'where(list_days > 1640, ts_ret(close, 7), cs_rank(volume))'";
    let mut ids = Vec::new();
    for (name, expr) in [("f1", expr1), ("f2", expr2)] {
        let rec_a = s
            .test_create_factor_in_study(
                study_a.id,
                CreateFactorInput {
                    name: Some(name),
                    ..expr_input(expr)
                },
            )
            .unwrap();
        let rec_b = s
            .test_create_factor_in_study(
                study_b.id,
                CreateFactorInput {
                    name: Some(name),
                    ..expr_input(expr)
                },
            )
            .unwrap();
        assert_eq!(rec_a.id, rec_b.id);

        let mut ev_a = report(&rec_a, "000300.SH");
        ev_a.config.start_date = "2024-01-02".parse().unwrap();
        ev_a.config.end_date = "2024-06-28".parse().unwrap();
        ev_a.config.data_latest_date = "2024-12-31".parse().unwrap();
        ev_a.config.neutralize = NeutralizeMode::Market;
        s.save_factor_eval_in_study(study_a.id, Some(1), &rec_a.id.to_string(), &ev_a)
            .unwrap();
        let target = rec_a.id.to_string();
        s.update_factor_status_in_study(
            study_a.id,
            UpdateStatusInput {
                target: &target,
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();

        let mut ev_b = report(&rec_b, "000300.SH");
        ev_b.config.start_date = "2024-07-01".parse().unwrap();
        ev_b.config.end_date = "2024-12-31".parse().unwrap();
        ev_b.config.data_latest_date = "2024-12-31".parse().unwrap();
        ev_b.config.neutralize = NeutralizeMode::Market;
        s.save_factor_eval_in_study(study_b.id, Some(1), &target, &ev_b)
            .unwrap();
        s.update_factor_status_in_study(
            study_b.id,
            UpdateStatusInput {
                target: &target,
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
        ids.push(rec_a.id);
    }

    let filter = FactorSetFilterSpec {
        max_abs_rank_corr: Some(0.9),
        ..Default::default()
    };

    // 1. Before any fingerprints exist: scalar preview selects both items with has_fingerprint=false.
    let pa0 = s
        .preview_study_factor_set(Some("study_a"), &filter)
        .unwrap();
    assert_eq!(
        (
            pa0.missing_fingerprint_count,
            pa0.corr_folded_count,
            pa0.selected_count
        ),
        (0, 0, 2)
    );
    assert!(pa0.items.iter().all(|item| !item.has_fingerprint));

    // 2. Build fingerprints only for Study B (2024-07-01..2024-12-31) + a mismatched neutralize in Study A's dates.
    let fp_b = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp_b_h2").unwrap(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2024-07-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        universe: "000300.SH".into(),
        neutralize: NeutralizeMode::Market,
        sample_days: 2,
        security_count: 3,
        coverage_ratio: 1.0,
        data: vec![-100, 0, 100, -100, 0, 100],
    };
    let mut fp_wrong_neut = fp_b.clone();
    fp_wrong_neut.fp_config_hash =
        qsuite_factor_types::FingerprintConfigHash::new("fp_a_sector").unwrap();
    fp_wrong_neut.start_date = "2024-01-02".parse().unwrap();
    fp_wrong_neut.end_date = "2024-06-28".parse().unwrap();
    fp_wrong_neut.neutralize = NeutralizeMode::Sector;
    s.upsert_fingerprints(&[
        (ids[0], &fp_b),
        (ids[1], &fp_b),
        (ids[0], &fp_wrong_neut),
        (ids[1], &fp_wrong_neut),
    ])
    .unwrap();

    // Study A MUST NOT mark items as having fingerprints from Study B's future holdout or mismatched neutralize.
    let pa1 = s
        .preview_study_factor_set(Some("study_a"), &filter)
        .unwrap();
    assert!(pa1.items.iter().all(|item| !item.has_fingerprint));
    let pb1 = s
        .preview_study_factor_set(Some("study_b"), &filter)
        .unwrap();
    assert!(pb1.items.iter().all(|item| item.has_fingerprint));

    // 3. Build fingerprints for Study A (2024-01-02..2024-06-28, matching neutralize): both A and B now show has_fingerprint=true.
    let mut fp_a1 = fp_b.clone();
    fp_a1.fp_config_hash = qsuite_factor_types::FingerprintConfigHash::new("fp_a_h1").unwrap();
    fp_a1.start_date = "2024-01-02".parse().unwrap();
    fp_a1.end_date = "2024-06-28".parse().unwrap();
    fp_a1.data = vec![-100, 0, 100, -100, 0, 100];
    let mut fp_a2 = fp_a1.clone();
    fp_a2.data = vec![100, 0, -100, -100, 0, 100];
    s.upsert_fingerprints(&[(ids[0], &fp_a1), (ids[1], &fp_a2)])
        .unwrap();

    let pa2 = s
        .preview_study_factor_set(Some("study_a"), &filter)
        .unwrap();
    assert!(pa2.items.iter().all(|item| item.has_fingerprint));
    let pb2 = s
        .preview_study_factor_set(Some("study_b"), &filter)
        .unwrap();
    assert!(pb2.items.iter().all(|item| item.has_fingerprint));
}

#[test]
fn v18_migration_isolates_markets_and_preserves_legacy_rows() {
    use qsuite_storage::sqlite;

    let f = Fixture::empty();
    let db_path = f.dir.join("legacy_v17.db");
    let mut conn = sqlite::open_read_write(&db_path, &sqlite::SqliteConfig::default()).unwrap();
    let v17: Vec<_> = FACTOR_MIGRATIONS
        .iter()
        .filter(|m| m.version <= 17)
        .copied()
        .collect();
    sqlite::migrate(&mut conn, "factor", &v17).unwrap();
    conn.execute(
        "INSERT INTO studies(id,name,description,universe,benchmark,min_list_days,neutralize,exec_price,is_default,created_at,updated_at)
         VALUES(1,'legacy','d','all-stock','000300.SH',60,'market','open',1,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
         VALUES(1,1,'train','2024-01-01',NULL,'2025-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES(1,'factor_mining',1)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO factors(id,name,description,expr_toml,expr_hash,source,created_at,updated_at,kind)
         VALUES(7,'mom_v1','d','[steps]\noutput = \"close\"','hash_legacy','manual','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z','expr')",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
         VALUES(1,7,'draft','manual','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    drop(conn);

    // Trigger v22 migration via FactorService.
    let store = FactorService::open_pool_default(&db_path).unwrap();
    let legacy_study = store.resolve_study(Some("1")).unwrap();
    assert_eq!(legacy_study.market, "cn_a");
    assert_eq!(legacy_study.bar_interval, "1d");
    assert_eq!(legacy_study.fee_bps, 0.0);
    assert!(legacy_study.is_default);

    // Create a crypto study alongside cn_a: both can be is_default=1 simultaneously.
    let crypto_study = store
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "btc_perp_1h",
            description: "btc",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-01".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();
    assert!(crypto_study.is_default);
    assert!(store.resolve_study(Some("1")).unwrap().is_default);
    assert_eq!(
        store
            .resolve_study_for_market(None, Some("crypto"))
            .unwrap()
            .id,
        crypto_study.id
    );
    assert_eq!(
        store
            .resolve_study_for_market(None, Some("cn_a"))
            .unwrap()
            .id,
        legacy_study.id
    );

    // Identical factor name & formula can coexist in cn_a and crypto.
    let expr = "[steps]\noutput = \"low\"\n";
    let cn_f = store
        .test_create_factor_in_study(
            legacy_study.id,
            CreateFactorInput {
                expr_toml: expr,
                name: Some("shared_close"),
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
        )
        .unwrap();
    let crypto_f = store
        .test_create_factor_in_study(
            crypto_study.id,
            CreateFactorInput {
                expr_toml: expr,
                name: Some("shared_close"),
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
        )
        .unwrap();
    assert_ne!(cn_f.id, crypto_f.id);

    // Duplicate name inside the same market is still rejected.
    assert!(matches!(
        store.test_create_factor_in_study(
            crypto_study.id,
            CreateFactorInput {
                expr_toml: "[steps]\noutput = \"open\"\n",
                name: Some("shared_close"),
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
        ),
        Err(FactorServiceError::DuplicateName { .. })
    ));

    // list_studies filters strictly by market.
    let cn_only = store
        .list_studies(&ListStudiesQuery {
            market: Some("cn_a".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(cn_only.total, 1);
    let crypto_only = store
        .list_studies(&ListStudiesQuery {
            market: Some("crypto".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(crypto_only.total, 1);

    // save_time_series_eval_in_study roundtrip persists ts_metrics_json & updates draft->evaluated.
    let ts_report = qsuite_factor_types::eval::TimeSeriesEvalReport {
        expr_hash: crypto_f.expr_hash.clone(),
        eval_config_hash: "ts_cfg_1".into(),
        interval: "1h".into(),
        instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
        position_mode: qsuite_factor_types::eval::TimeSeriesPositionMode::LongShort,
        exec_price: Some(qsuite_factor_types::eval::ExecPriceMode::Open),
        fee_bps: 5.0,
        start_time_ms: 1_704_067_200_000, // 2024-01-01T00:00:00Z
        end_time_ms: 1_706_745_600_000,   // 2024-02-01T00:00:00Z
        data_cutoff_time_ms: 1_706_745_600_000,
        metrics: qsuite_factor_types::eval::TimeSeriesEvalMetrics {
            bars: 744,
            days: 31.0,
            total_net_return: 0.12,
            total_gross_return: 0.15,
            total_funding_drag: 0.01,
            total_fee_drag: 0.02,
            ann_net_return: 1.4,
            net_sharpe: Some(1.85),
            gross_sharpe: Some(2.1),
            net_sortino: Some(2.4),
            net_calmar: Some(3.2),
            max_drawdown: 0.08,
            max_dd_duration_days: 5.0,
            profit_factor: Some(1.6),
            net_bps_per_turnover: Some(12.0),
            daily_turnover: 0.4,
            long_net_sharpe: Some(1.2),
            long_net_return: 0.07,
            short_net_sharpe: Some(1.1),
            short_net_return: 0.05,
            benchmark_net_return: 0.04,
            excess_vs_hodl: 0.08,
            positive_subperiod_ratio: 0.75,
            worst_subperiod_sharpe: Some(0.5),
            active_exposure_ratio: 0.9,
            valid_coverage_ratio: 1.0,
            first_valid_time_ms: Some(1_704_067_200_000),
            signal_half_life_bars: Some(4.0),
            bankrupted: false,
            bankruptcy_time_ms: None,
        },
        subperiods: Vec::new(),
        daily_curve: Vec::new(),
    };
    let (updated, _eval_id) = store
        .save_time_series_eval_in_study(crypto_study.id, None, &crypto_f.id.to_string(), &ts_report)
        .unwrap();
    assert_eq!(updated.status, FactorStatus::Evaluated);
    let detail = store
        .get_factor_detail_in_study(Some(crypto_study.id), &crypto_f.id.to_string())
        .unwrap();
    assert_eq!(detail.evals.len(), 1);
    assert_eq!(detail.evals[0].market, "crypto");
    assert_eq!(detail.evals[0].bar_interval, "1h");
    assert!(detail.evals[0].ts_metrics_json.is_some());

    // Foreign key integrity check after v18 rebuild.
    let conn = sqlite::open_read_only(&db_path, &sqlite::SqliteConfig::default()).unwrap();
    assert_fk(&conn);
}

#[test]
fn holdout_audit_enforces_zero_tuning_contract_and_preserves_locked_eval() {
    let f = Fixture::empty();
    let s = &f.store;
    let study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "qa_audit",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-12-31".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2025-01-02".into(),
                    end_date: None,
                },
            ],
            phases: &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();

    let momentum = s
        .test_create_factor_in_study(
            study.id,
            CreateFactorInput {
                name: Some("momentum"),
                source: FactorSource::Manual,
                ..expr_input(
                    "[params]\nfast_window = 20\n[steps]\noutput = 'ts_mean(close, fast_window)'",
                )
            },
        )
        .unwrap();
    let tuned = s
        .test_create_factor_in_study(
            study.id,
            CreateFactorInput {
                name: Some("tuned"),
                source: FactorSource::Manual,
                ..expr_input(
                    "[params]\nfast_window = 20\n[steps]\noutput = 'ts_ret(close, fast_window)'",
                )
            },
        )
        .unwrap();

    let contract_eval = |rec: &FactorRecord, start: &str, end: &str, tag: &str| {
        let mut ev = report(rec, "000300.SH");
        ev.eval_config_hash = format!("cfg_{}_{tag}", rec.id);
        ev.config.start_date = start.parse().unwrap();
        ev.config.end_date = end.parse().unwrap();
        ev.config.data_latest_date = end.parse().unwrap();
        ev.config.benchmark = "000300.SH".into();
        ev.config.min_list_days = 60;
        ev.config.neutralize = NeutralizeMode::Market;
        ev.config.exec_price = ExecPriceMode::Open;
        ev
    };

    let train_momentum = contract_eval(&momentum, "2024-01-02", "2024-12-31", "train_m");
    s.save_factor_eval_in_study(study.id, Some(1), "momentum", &train_momentum)
        .unwrap();
    s.update_factor_status_in_study(study.id, review("momentum", FactorStatus::Accepted))
        .unwrap();

    let mut train_tuned = contract_eval(&tuned, "2024-01-02", "2024-12-31", "train_t");
    train_tuned.param_overrides_json = r#"{"fast_window":15}"#.into();
    train_tuned.config.decay = 2;
    s.save_factor_eval_in_study(study.id, Some(1), "tuned", &train_tuned)
        .unwrap();
    s.update_factor_status_in_study(study.id, review("tuned", FactorStatus::Accepted))
        .unwrap();

    let advanced = s.advance_study("qa_audit").unwrap();
    assert_eq!(advanced.current_segment_seq, 2);

    let holdout_ok = contract_eval(&momentum, "2025-01-02", "2025-06-30", "holdout_ok");
    let (_, locked_eval_id) = s
        .save_factor_eval_in_study(study.id, Some(2), "momentum", &holdout_ok)
        .unwrap();

    let mut bad_param = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_param");
    bad_param.param_overrides_json = r#"{"fast_window":3}"#.into();
    bad_param.portfolio.ir = Some(-67.0);

    let mut bad_decay = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_decay");
    bad_decay.config.decay = 4;

    let mut bad_neut = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_neut");
    bad_neut.config.neutralize = NeutralizeMode::Industry;

    let mut bad_universe = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_univ");
    bad_universe.config.universe = "000016.SH".into();

    let mut bad_bench = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_bench");
    bad_bench.config.benchmark = "000016.SH".into();

    let mut bad_exec = contract_eval(&momentum, "2025-01-02", "2025-06-30", "bad_exec");
    bad_exec.config.exec_price = ExecPriceMode::Vwap;

    for invalid in [
        bad_param,
        bad_decay,
        bad_neut,
        bad_universe,
        bad_bench,
        bad_exec,
    ] {
        assert!(matches!(
            s.save_factor_eval_in_study(study.id, Some(2), "momentum", &invalid),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
    }

    let detail = s
        .get_factor_detail_in_study(Some(study.id), "momentum")
        .unwrap();
    assert_eq!(detail.segment_history.len(), 2);
    assert_eq!(detail.segment_history[1].eval.id, locked_eval_id);

    // Tuned factor must replay its locked upstream parameters ({"fast_window":15}, decay=2).
    let untuned_holdout = contract_eval(&tuned, "2025-01-02", "2025-06-30", "untuned");
    assert!(matches!(
        s.save_factor_eval_in_study(study.id, Some(2), "tuned", &untuned_holdout),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    let mut locked_tuned_holdout = untuned_holdout;
    locked_tuned_holdout.param_overrides_json = r#"{"fast_window":15}"#.into();
    locked_tuned_holdout.config.decay = 2;
    s.save_factor_eval_in_study(study.id, Some(2), "tuned", &locked_tuned_holdout)
        .unwrap();
}

#[test]
fn factor_set_build_freezes_candidate_inputs_against_later_factors() {
    let f = Fixture::new();
    let s = &f.store;
    let study = s
        .create_study(study_input(
            "freeze_inputs",
            &[StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-12-31".into()),
            }],
            &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
        ))
        .unwrap();
    let contract_eval = |rec: &FactorRecord, start: &str, end: &str, tag: &str| {
        let mut ev = report(rec, "000300.SH");
        ev.eval_config_hash = format!("cfg_{}_{tag}", rec.id);
        ev.config.start_date = start.parse().unwrap();
        ev.config.end_date = end.parse().unwrap();
        ev.config.data_latest_date = end.parse().unwrap();
        ev.config.benchmark = "000300.SH".into();
        ev.config.min_list_days = 60;
        ev.config.neutralize = NeutralizeMode::Market;
        ev.config.exec_price = ExecPriceMode::Open;
        ev
    };
    let mut ids = Vec::new();
    for (name, expr) in [
        ("f1", "[steps]\noutput='close'"),
        ("f2", "[steps]\noutput='open'"),
    ] {
        let rec = s
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: expr,
                    name: Some(name),
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
        let ev = contract_eval(&rec, "2024-01-02", "2024-12-31", name);
        s.save_factor_eval_in_study(study.id, Some(1), name, &ev)
            .unwrap();
        ids.push(rec.id);
    }
    let input: CreateStudyFactorSetInput = serde_json::from_value(serde_json::json!({
        "name": "frozen_ortho",
        "spec": { "max_abs_rank_corr": 0.7 }
    }))
    .unwrap();
    let detail = s
        .create_study_factor_set(Some(&study.id.to_string()), &input)
        .unwrap();
    let task_id = detail.set.build_task_id.unwrap();
    let plan_before = s.prepare_factor_set_build(task_id).unwrap();
    let before_ids: Vec<i64> = plan_before.candidates.iter().map(|c| c.factor_id).collect();
    assert_eq!(before_ids.len(), 2);

    // Add a 3rd evaluated factor to the study AFTER the FactorSet task was queued.
    let f3 = s
        .test_create_factor_in_study(
            study.id,
            CreateFactorInput {
                expr_toml: "[steps]\noutput='high'",
                name: Some("f3"),
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
        )
        .unwrap();
    let ev3 = contract_eval(&f3, "2024-01-02", "2024-12-31", "f3");
    s.save_factor_eval_in_study(study.id, Some(1), "f3", &ev3)
        .unwrap();

    // prepare_factor_set_build must read the frozen snapshot and stay bit-exact identical.
    let plan_after = s.prepare_factor_set_build(task_id).unwrap();
    let after_ids: Vec<i64> = plan_after.candidates.iter().map(|c| c.factor_id).collect();
    assert_eq!(after_ids, before_ids);
    assert!(!after_ids.contains(&f3.id));
}

#[test]
fn advance_study_enqueues_and_deduplicates_segment_eval_tasks() {
    use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
    let f = Fixture::new();
    let pool = SqlitePool::open_with_init(
        f.dir.join("shared.db"),
        &SqliteConfig::default(),
        2,
        |conn| {
            qsuite_storage::tasks::migrate_task_schema(conn).unwrap();
            migrate_factor_schema(conn)
        },
    )
    .unwrap();
    let s = FactorService::from_pool(pool.clone());
    let study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "seg_eval_study",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 30,
            neutralize: "sector",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "mining".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2020-12-31".into()),
                },
                StudySegmentInput {
                    name: "combine".into(),
                    start_date: "2021-01-02".into(),
                    end_date: Some("2021-12-31".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2022-01-02".into(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 2,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 3,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();
    s.advance_study("seg_eval_study").unwrap();
    // Seed an accepted LGBM model directly in segment 2.
    pool.write_tx(|tx| -> Result<(), FactorServiceError> {
        tx.execute(
            "INSERT INTO factors(id, name, kind, expr_toml, expr_hash, source, created_at, updated_at)
             VALUES(101, 'lgbm_m1', 'lgbm', NULL, 'h101', 'combine', 'd', 'd')",
            [],
        )?;
        tx.execute(
            "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
             VALUES(?1, 101, 'accepted', 'combined', 'd', 'd')",
            [study.id],
        )?;
        Ok(())
    })
    .unwrap();
    // Advance to holdout (segment 3) -> auto-enqueues segment_eval task.
    s.advance_study("seg_eval_study").unwrap();
    let count: i64 = pool
        .read()
        .query_row(
            "SELECT count(*) FROM study_segment_eval_tasks se
             JOIN tasks t ON t.task_id=se.task_id
             WHERE se.study_id=?1 AND se.segment_seq=3 AND t.kind='segment_eval' AND t.status='queued'",
            [study.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    let task_id: i64 = pool
        .read()
        .query_row(
            "SELECT task_id FROM study_segment_eval_tasks WHERE study_id=?1 AND segment_seq=3",
            [study.id],
            |r| r.get(0),
        )
        .unwrap();
    let rec = s.get_segment_eval_task(task_id).unwrap();
    assert_eq!(rec.factor_ids, vec![101]);
    assert_eq!(rec.segment_seq, 3);
    assert_eq!(rec.status, qsuite_storage::tasks::TaskStatus::Queued);
    // Deduplicate repeat call inside write_tx.
    let dedup = pool
        .write_tx(|tx| crate::store::enqueue_segment_eval_in(tx, study.id, 3))
        .unwrap();
    assert_eq!(dedup, Some(task_id));
}

#[test]
fn saved_study_cancels_all_active_and_paused_task_kinds() {
    use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
    use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
    use rusqlite::params;
    let f = Fixture::new();
    let pool = SqlitePool::open_with_init(
        f.dir.join("shared.db"),
        &SqliteConfig::default(),
        2,
        |conn| {
            qsuite_storage::tasks::migrate_task_schema(conn).unwrap();
            migrate_factor_schema(conn)
        },
    )
    .unwrap();
    let s = FactorService::from_pool(pool.clone());
    let study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cancel_all",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 30,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "s1".into(),
                start_date: "2020-01-02".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();
    let ids = pool
        .write_tx(|tx| -> Result<Vec<i64>, FactorServiceError> {
            let stamp = "2026-01-01T00:00:00Z";
            let seed = TaskStore::create_task_in(
                tx,
                TaskKind::Seed,
                "seed",
                Some(study.id),
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            tx.execute(
                "INSERT INTO study_seed_runs(task_id, study_id, segment_seq, options_json)
                 VALUES(?1, ?2, 1, '{}')",
                params![seed, study.id],
            )?;
            let gru = TaskStore::create_task_in(
                tx,
                TaskKind::Gru,
                "gru",
                Some(study.id),
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            tx.execute(
                "INSERT INTO gru_mining_runs(task_id, study_id, segment_seq, config_hash, config_toml, trials_total)
                 VALUES(?1, ?2, 1, 'h', '', 1)",
                params![gru, study.id],
            )?;
            let combine = TaskStore::create_task_in(
                tx,
                TaskKind::Combine,
                "combine",
                Some(study.id),
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            tx.execute(
                "INSERT INTO study_combine_runs(task_id, study_id, segment_seq, input_factor_ids_json, combine_config_json)
                 VALUES(?1, ?2, 1, '[]', '{}')",
                params![combine, study.id],
            )?;
            let fs = s_insert_factor_set(tx, study.id, stamp)?;
            let fe = TaskStore::create_task_in(
                tx,
                TaskKind::FactorEval,
                "fe",
                Some(study.id),
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            tx.execute(
                "INSERT INTO factor_eval_tasks(task_id, study_id, segment_seq, target_kind, request_json, created_at, updated_at)
                 VALUES(?1, ?2, 1, 'expr', '{}', ?3, ?3)",
                params![fe, study.id, stamp],
            )?;
            let se = TaskStore::create_task_in(
                tx,
                TaskKind::SegmentEval,
                "se",
                Some(study.id),
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            tx.execute(
                "INSERT INTO study_segment_eval_tasks(task_id, study_id, segment_seq, after_combine_task_id, factor_ids_json)
                 VALUES(?1, ?2, 1, 0, '[]')",
                params![se, study.id],
            )?;
            // Also verify paused combine transitions directly to Cancelled.
            tx.execute("UPDATE tasks SET status='paused' WHERE task_id=?1", [combine])?;
            // Global curation (study_id IS NULL) MUST NOT be cancelled.
            let curation = TaskStore::create_task_in(
                tx,
                TaskKind::Curation,
                "global_curation",
                None,
                TaskPriority::Normal,
                None,
                stamp,
            )?;
            Ok(vec![seed, gru, combine, fs, fe, se, curation])
        })
        .unwrap();
    let global_curation = *ids.last().unwrap();
    s.update_study(
        "cancel_all",
        UpdateStudyInput {
            status: Some(StudyStatus::Voided),
            ..Default::default()
        },
    )
    .unwrap();
    let conn = pool.read();
    for &tid in &ids[..ids.len() - 1] {
        let status: TaskStatus = conn
            .query_row("SELECT status FROM tasks WHERE task_id=?1", [tid], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(
            status,
            TaskStatus::Cancelled,
            "task {tid} should be cancelled"
        );
    }
    let curation_status: TaskStatus = conn
        .query_row(
            "SELECT status FROM tasks WHERE task_id=?1",
            [global_curation],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(curation_status, TaskStatus::Queued);
}

fn s_insert_factor_set(
    tx: &rusqlite::Transaction<'_>,
    study_id: i64,
    stamp: &str,
) -> Result<i64, FactorServiceError> {
    use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
    use rusqlite::params;
    tx.execute(
        "INSERT INTO study_factor_sets(study_id, name, source_kind, spec_json, created_at, updated_at)
         VALUES(?1, 'fs1', 'manual', '{}', ?2, ?2)",
        params![study_id, stamp],
    )?;
    let set_id = tx.last_insert_rowid();
    let tid = TaskStore::create_task_in(
        tx,
        TaskKind::FactorSet,
        "fs",
        Some(study_id),
        TaskPriority::Normal,
        None,
        stamp,
    )?;
    tx.execute(
        "INSERT INTO study_factor_set_tasks(task_id, study_id, set_id, segment_seq)
         VALUES(?1, ?2, ?3, 1)",
        params![tid, study_id, set_id],
    )?;
    Ok(tid)
}

#[test]
fn standalone_migrate_factor_schema_rejects_partial_shared_upgrade() {
    let mut conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE jobs(id INTEGER PRIMARY KEY);")
        .unwrap();
    let err = migrate_factor_schema(&mut conn).unwrap_err();
    assert!(matches!(err, FactorServiceError::Storage(_)));
}

#[test]
fn migration_v19_tracks_accepted_expr_generation_and_caches_legacy_warmup() {
    let dir = Fixture::empty_dir();
    let _legacy = legacy_db_at(&dir, 12);
    let fixture = Fixture {
        store: FactorService::open_pool_default(dir.join("factors.db")).unwrap(),
        dir,
    };
    let store = &fixture.store;
    let segments = test_segments();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 2),
    ];
    let study = store
        .create_study(study_input("s19", &segments, &phases))
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 0);

    // Draft insert must not bump accepted_expr_generation.
    let f = store
        .test_create_factor_in_study(
            study.id,
            CreateFactorInput {
                expr_toml: "[steps]\noutput = 'ts_mean(close, 12)'",
                name: Some("f12"),
                description: None,
                parents: &[],
                source: FactorSource::Llm,
                source_model: Some("m"),
            },
        )
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 0);

    // Promoting draft -> accepted bumps generation.
    let ev = report(&f, "000300.SH");
    store
        .save_factor_eval_in_study(study.id, Some(1), &f.id.to_string(), &ev)
        .unwrap();
    store
        .update_factor_status_in_study(
            study.id,
            UpdateStatusInput {
                target: &f.id.to_string(),
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 1);

    // Raw fingerprint write must NOT bump generation.
    let sha = store
        .prepare_raw_fingerprint_blob(&[0u8; 4], false, 4)
        .unwrap();
    store
        .write_tx(|tx| {
            FactorService::write_raw_fingerprints_in(
                tx,
                &[PreparedRawFingerprint {
                    factor_id: f.id,
                    fp_config_hash: "fp-cfg",
                    data_latest_date: "2024-01-31",
                    start_date: "2024-01-01",
                    end_date: "2024-01-31",
                    universe: "all",
                    neutralize: "none",
                    sample_days: 2,
                    security_count: 2,
                    coverage_ratio: 1.0,
                    blob_sha256: &sha,
                }],
            )
        })
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 1);

    // Legacy row missing factor_expr_analysis must be lazily analyzed & cached (not assumed 0).
    store
        .write_tx(|tx| {
            tx.execute("DELETE FROM factor_expr_analysis", [])?;
            Ok(())
        })
        .unwrap();
    let expected_warmup = qsuite_factor::check_factor(
        &qsuite_factor::FactorSpec::parse_toml("[steps]\noutput = 'ts_mean(close, 12)'").unwrap(),
    )
    .unwrap()
    .warmup_days;
    assert!(expected_warmup > 0);
    assert_eq!(
        store.max_accepted_expr_warmup_in_study(study.id).unwrap(),
        expected_warmup
    );
    let conn = Connection::open(store.path()).unwrap();
    let cached: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM factor_expr_analysis WHERE analysis_version = ?1",
            [EXPR_ANALYSIS_VERSION],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(cached, 1);

    // Updating expr_toml on an accepted factor bumps generation.
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET expr_toml = ?1, expr_hash = 'h2' WHERE id = ?2",
                rusqlite::params!["[steps]\noutput = 'ts_mean(close, 14)'", f.id],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 2);

    // Accepted -> rejected bumps generation.
    store
        .update_factor_status_in_study(
            study.id,
            UpdateStatusInput {
                target: &f.id.to_string(),
                new_status: FactorStatus::Rejected,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 3);

    // Deleting an accepted study_factors row bumps generation.
    store
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status = 'accepted' WHERE study_id = ?1 AND factor_id = ?2",
                rusqlite::params![study.id, f.id],
            )?;
            tx.execute(
                "DELETE FROM study_factors WHERE study_id = ?1 AND factor_id = ?2",
                rusqlite::params![study.id, f.id],
            )?;
            Ok(())
        })
        .unwrap();
    assert_eq!(store.study_accepted_generation(study.id).unwrap(), 5);
}

#[test]
fn declarative_factor_set_spec_alias_margin_priority_and_validation() {
    let f = Fixture::new();
    let s = &f.store;
    let a = create_accepted(s, "fa", "close").id;
    let b = create_accepted(s, "fb", "open").id;
    let c = create_accepted(s, "fc", "high").id;
    let d = create_accepted(s, "fd", "low").id;
    let db = Connection::open(s.path()).unwrap();
    for (fid, margin) in [(a, 10.0), (b, 25.0), (c, 25.0), (d, 5.0)] {
        db.execute(
            "UPDATE factor_evals SET margin_bps = ?1 WHERE factor_id = ?2",
            rusqlite::params![margin, fid],
        )
        .unwrap();
    }

    // Unknown field rejected
    assert!(
        serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
            "nonexistent_field": 123
        }))
        .is_err()
    );
    // diff alias deserializes to Subtract and serializes canonically as "subtract"
    let spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "combine_op": "diff",
        "priority": "margin",
        "exact_orthogonal": true,
        "max_factors": 2
    }))
    .unwrap();
    assert_eq!(spec.combine_op, Some(FactorSetCombineOp::Subtract));
    assert_eq!(
        serde_json::to_value(&spec).unwrap()["combine_op"],
        serde_json::json!("subtract")
    );
    assert_eq!(spec.sort_by, FactorSetPriority::Margin);

    // Validation rejects max_factors == 0 and overlapping include/exclude
    for bad in [
        serde_json::json!({"name": "z", "spec": {"exact_orthogonal": true, "max_factors": 0}}),
        serde_json::json!({"name": "ov", "spec": {"exact_orthogonal": true, "include_ids": [a], "exclude_ids": [a]}}),
        serde_json::json!({"name": "unauth", "spec": {"exact_orthogonal": true, "include_ids": [999999]}}),
    ] {
        let input: CreateStudyFactorSetInput = serde_json::from_value(bad).unwrap();
        assert!(s.create_study_factor_set(None, &input).is_err());
    }

    // Without max_abs_rank_corr, max_factors truncates immediately by margin DESC, factor_id ASC
    let base_set = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "base",
                "factor_ids": [a, b, c, d]
            }))
            .unwrap(),
        )
        .unwrap();
    let drop_set = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "drop",
                "factor_ids": [d]
            }))
            .unwrap(),
        )
        .unwrap();
    let derived = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "top2-margin",
                "source_kind": "derived",
                "spec": {
                    "parent_set_id": base_set.set.id,
                    "secondary_set_id": drop_set.set.id,
                    "combine_op": "diff",
                    "priority": "margin",
                    "exact_orthogonal": true,
                    "max_factors": 2
                }
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(derived.set.status, FactorSetStatus::Ready);
    assert_eq!(
        derived.set.spec.combine_op,
        Some(FactorSetCombineOp::Subtract)
    );
    assert_eq!(derived.factor_ids, vec![b, c]);
    assert_eq!(
        derived
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![b, c]
    );
}

#[test]
fn factor_v20_upgrades_gru_and_mining_contracts_and_rolls_back_conflicts() {
    let f = Fixture::empty();
    std::fs::create_dir_all(&f.dir).unwrap();
    let db_path = f.dir.join("v19.db");
    let conflict_path = f.dir.join("v19_conflict.db");
    let seed_v19 = |path: &std::path::Path, conflicting: bool| {
        let mut conn = Connection::open(path).unwrap();
        qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
        qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
        qsuite_storage::sqlite::migrate_with(
            &mut conn,
            "factor",
            &FACTOR_MIGRATIONS[..19],
            |tx, m| -> Result<(), FactorServiceError> {
                if m.version == 18 {
                    crate::store::convergence::converge_factor_tasks_in(tx, false)?;
                    qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
                }
                Ok(())
            },
        )
        .unwrap();
        conn.execute(
            "INSERT INTO studies(id, name, status, current_segment_seq, universe, benchmark, min_list_days, neutralize, exec_price, created_at, updated_at)
             VALUES (1, 'default', 'active', 1, 'all-stock', '000300.SH', 60, 'none', 'open', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO tasks(task_id, kind, title, study_id, status, priority, run_epoch, state_version, enqueued_at, created_at, updated_at)
             VALUES (100, 'gru', 'gru-run', 1, 'completed', 2, 1, 1, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let gru_toml = if conflicting {
            "[search]\nmax_trials = 2\n[gate1]\nmax_single_year_pnl_share = 0.5\n[quality_gate]\nmax_single_year_pnl_share = 0.8\n"
        } else {
            "[search]\nmax_trials = 2\n[gate1]\nmax_single_year_pnl_share = 0.5\n[quality_gate]\nmax_single_year_pnl_share = 0.5\n[gate2]\nmax_abs_rank_corr = 0.7\n"
        };
        conn.execute(
            "INSERT INTO gru_mining_runs(task_id, study_id, segment_seq, config_hash, config_toml, trials_total, total_accepted)
             VALUES (100, 1, 0, 'old-gru-hash', ?1, 5, 1)",
            [gru_toml],
        )
        .unwrap();
        for (idx, (id, outcome, diag)) in [
            (10, "hash_dup", r#"{"note":"ok"}"#),
            (11, "train_failed", r#"{"err":"oom"}"#),
            (12, "gate1_failed", r#"{"gate1":{"ir":0.1}}"#),
            (
                13,
                "gate2_dup",
                r#"{"gate2":{"corr":0.95},"dedup_gate":{"corr":0.95}}"#,
            ),
            (
                14,
                "accepted",
                r#"{"gate1":{"ir":1.2},"gate2":{"corr":0.1}}"#,
            ),
        ]
        .into_iter()
        .enumerate()
        {
            conn.execute(
                "INSERT INTO gru_mining_attempts(id, run_id, trial_index, factor_id, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at)
                 VALUES (?1, 100, ?2, NULL, ?3, '{}', ?4, ?5, 1, '2026-01-01T00:00:00Z')",
                rusqlite::params![id, idx as i64, format!("spec-{id}"), outcome, diag],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO mining_runs(id, study_id, model, endpoint, config_hash, config_toml, status, rounds_completed, total_generated, total_accepted, prompt_tokens, completion_tokens, started_at, updated_at)
             VALUES (7, 1, 'm', 'http://localhost', 'old-mining-hash', ?1, 'completed', 0, 0, 0, 0, 0, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            ["[llm]\nmodel='m'\napi_key='TOPSECRET-KEY-123'\nmax_repairs=2\nlibrary_sample_limit=5\n[eval]\nstart_date='2024-01-01'\n[gate0_complexity]\nmax_ast_nodes=40\n[gate1_quality]\nmin_ir=1.5\n[gate2_dedup]\nsample_days=30\n[budget]\nmax_rounds=10\nmax_accepted=3\npatience_rounds=4\n"],
        )
        .unwrap();
        let _ = conn.execute(
            "UPDATE sqlite_sequence SET seq = 99 WHERE name = 'gru_mining_attempts'",
            [],
        );
    };

    // 1. Conflicting synonym aborts upgrade and rolls back leaving original v19 DB readable.
    seed_v19(&conflict_path, true);
    {
        let mut conn = Connection::open(&conflict_path).unwrap();
        let err = migrate_factor_schema(&mut conn).unwrap_err();
        assert!(err.to_string().contains("conflicting"), "got: {err}");
        let ver: i64 = conn
            .query_row(
                "SELECT max(version) FROM schema_migrations WHERE namespace='factor'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ver, 19);
        let outcomes: Vec<String> = conn
            .prepare("SELECT outcome FROM gru_mining_attempts ORDER BY id")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            outcomes,
            vec![
                "hash_dup",
                "train_failed",
                "gate1_failed",
                "gate2_dup",
                "accepted"
            ]
        );
    }

    // 2. Clean v19 -> v20 upgrade preserves rows, sequence, merges equal keys, redacts audit.
    seed_v19(&db_path, false);
    {
        let mut conn = Connection::open(&db_path).unwrap();
        migrate_factor_schema(&mut conn).unwrap();
        // Idempotent reopen.
        migrate_factor_schema(&mut conn).unwrap();
        let seq: i64 = conn
            .query_row(
                "SELECT seq FROM sqlite_sequence WHERE name='gru_mining_attempts'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(seq, 99);
        let rows: Vec<(i64, String, String)> = conn
            .prepare("SELECT id, outcome, diagnostic_json FROM gru_mining_attempts ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            rows.iter().map(|r| r.1.as_str()).collect::<Vec<_>>(),
            vec![
                "hash_dup",
                "train_failed",
                "quality_failed",
                "too_correlated",
                "accepted"
            ]
        );
        assert!(rows[2].2.contains("\"quality_gate\""));
        assert!(rows[3].2.contains("\"dedup_gate\""));
        assert!(!rows[4].2.contains("\"gate1\"") && !rows[4].2.contains("\"gate2\""));
        let audit_dump: String = conn
            .prepare("SELECT coalesce(old_digest,'') || '|' || coalesce(new_digest,'') || '|' || audit_json FROM schema_upgrade_audit")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
            .join("\n");
        assert!(audit_dump.contains("old-gru-hash"));
        assert!(audit_dump.contains("old-mining-hash"));
        assert!(!audit_dump.contains("TOPSECRET-KEY-123"));
        let mining_toml: String = conn
            .query_row("SELECT config_toml FROM mining_runs WHERE id=7", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert!(mining_toml.contains("[complexity_gate]"));
        assert!(mining_toml.contains("[quality_gate]"));
        assert!(mining_toml.contains("[dedup_gate]"));
        assert!(!mining_toml.contains("max_repairs"));
        assert!(!mining_toml.contains("library_sample_limit"));
        assert!(!mining_toml.contains("max_accepted"));
        assert!(!mining_toml.contains("patience_rounds"));
    }
}

#[test]
fn factor_v21_archives_legacy_seed_reports_and_rejects_unrecoverable_phase() {
    let f = Fixture::empty();
    std::fs::create_dir_all(&f.dir).unwrap();
    let seed_v20 = |path: &std::path::Path, bad_active_phase: bool| {
        let mut conn = Connection::open(path).unwrap();
        qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
        qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
        qsuite_storage::sqlite::migrate_with(
            &mut conn,
            "factor",
            &FACTOR_MIGRATIONS[..20],
            |tx, m| -> Result<(), FactorServiceError> {
                if m.version == 18 {
                    crate::store::convergence::converge_factor_tasks_in(tx, false)?;
                    qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
                }
                if m.version == 20 {
                    crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
                    qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
                }
                Ok(())
            },
        )
        .unwrap();
        conn.execute(
            "INSERT INTO studies(id, name, status, current_segment_seq, universe, benchmark, min_list_days, neutralize, exec_price, created_at, updated_at)
             VALUES (1, 'default', 'active', 1, 'all-stock', '000300.SH', 60, 'none', 'open', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
        let (status, stage) = if bad_active_phase {
            ("running", "deduping")
        } else {
            ("completed", "completed")
        };
        conn.execute(
            "INSERT INTO tasks(task_id, kind, title, study_id, status, stage, priority, run_epoch, state_version, progress_done, enqueued_at, created_at, updated_at)
             VALUES (50, 'seed', 'seed-run', 1, ?1, ?2, 2, 1, 1, 99, '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
            rusqlite::params![status, stage],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO study_seed_runs(
                 task_id, study_id, segment_seq, options_json, eval_cache_hits,
                 signal_passed_count, quality_passed_count, deduped_count, corr_rejected_count,
                 accepted_count, flipped_count, already_in_study_count, report_json
             ) VALUES (50, 1, 1, '{\"auto_curate\":true,\"compute_threads\":4}', 1, 5, 4, 2, 1, 3, 1, 1, '{\"accepted_count\":3}')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO study_seed_run_items(run_id, factor_id, signal_passed, quality_passed, flipped, eval_cache_hit, cached_eval_id, eval_report_json, updated_at)
             VALUES (50, 10, 1, 1, 0, 1, 7, NULL, '2026-01-01T00:00:00Z'),
                    (50, 11, 0, 0, 1, 0, NULL, '{\"ic\":0.01}', '2026-01-01T00:00:00Z')",
            [],
        )
        .unwrap();
    };

    // 1. Active run in removed 'deduping' phase without checkpoint aborts and rolls back.
    let bad_path = f.dir.join("v20_bad.db");
    seed_v20(&bad_path, true);
    {
        let mut conn = Connection::open(&bad_path).unwrap();
        let err = migrate_factor_schema(&mut conn).unwrap_err();
        assert!(err.to_string().contains("deduping"), "got: {err}");
        let ver: i64 = conn
            .query_row(
                "SELECT max(version) FROM schema_migrations WHERE namespace='factor'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ver, 20);
    }

    // 2. Completed run migrates cleanly, archives legacy report & item row-by-row, recomputes progress_done.
    let ok_path = f.dir.join("v20_ok.db");
    seed_v20(&ok_path, false);
    {
        let mut conn = Connection::open(&ok_path).unwrap();
        migrate_factor_schema(&mut conn).unwrap();
        migrate_factor_schema(&mut conn).unwrap();
        let (opts, synced, has_legacy): (String, i64, i64) = conn
            .query_row(
                "SELECT options_json, synced_count, has_legacy_report FROM study_seed_runs WHERE task_id=50",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert!(!opts.contains("compute_threads"));
        assert_eq!((synced, has_legacy), (3, 1));
        let progress_done: i64 = conn
            .query_row(
                "SELECT progress_done FROM tasks WHERE task_id=50",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(progress_done, 2);
        let legacy_items: i64 = conn
            .query_row(
                "SELECT count(*) FROM study_seed_run_legacy_items WHERE run_id=50 AND factor_id=11",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(legacy_items, 1);
        let legacy_corr: i64 = conn
            .query_row(
                "SELECT corr_rejected_count FROM study_seed_run_legacy_reports WHERE task_id=50",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(legacy_corr, 1);
    }
}

#[test]
fn v22_to_v23_upgrades_cna_and_crypto_studies_dual_track_gru_and_factor_eval_tasks() {
    let dir = Fixture::empty_dir();
    let _guard = DirGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let mut db = Connection::open(dir.join("factors.db")).unwrap();
    db.execute_batch("PRAGMA foreign_keys=ON").unwrap();
    qsuite_storage::sqlite::migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut db).unwrap();
    qsuite_storage::sqlite::migrate_with(
        &mut db,
        "factor",
        &FACTOR_MIGRATIONS[..22],
        |tx, migration| -> Result<(), FactorServiceError> {
            if migration.version == 18 {
                crate::store::convergence::converge_factor_tasks_in(tx, false)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 20 {
                crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            if migration.version == 21 {
                crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
                qsuite_storage::tasks::verify_foreign_keys_in(tx)?;
            }
            Ok(())
        },
    )
    .unwrap();
    // Seed CN-A study (#1) active in factor_mining, and Crypto study (#2) advanced past factor_mining.
    db.execute_batch(
        "INSERT INTO studies(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,current_segment_seq,status,is_default,created_at,updated_at)
         VALUES
           (1,'cn_a','1d',0.0,'a_share_main','cn','000300.SH','000300.SH',60,'sector','open',1,'active',1,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (2,'crypto','1h',5.0,'btc_perp','btc','BTCUSDT-PERP.BINANCE','BTCUSDT.BINANCE',0,'none','open',2,'active',1,'2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');
         INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at) VALUES
           (1,1,'train','2020-01-01','2022-12-30','2025-01-01T00:00:00Z'),
           (1,2,'holdout','2023-01-03',NULL,NULL),
           (2,1,'mine','2023-01-01','2024-06-30','2025-01-01T00:00:00Z'),
           (2,2,'combine','2024-07-01',NULL,'2025-02-01T00:00:00Z');
         INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES
           (1,'factor_mining',1),(1,'factor_combine',1),(1,'holdout_audit',2),
           (2,'factor_mining',1),(2,'factor_combine',2);
         INSERT INTO factors(id,market,name,expr_toml,expr_hash,source,kind,created_at,updated_at) VALUES
           (1,'cn_a','llm_alpha','[steps]\noutput=\"close\"','h1','llm','expr','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (2,'cn_a','manual_alpha','[steps]\noutput=\"open\"','h2','manual','expr','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (3,'crypto','btc_llm','[steps]\noutput=\"close\"','h3','llm','expr','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');
         INSERT INTO factor_evals(id,factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at) VALUES
           (10,1,'ec1','cn_a','1d',0.0,'2022-12-30','2020-01-01','2022-12-30',100,'000300.SH','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z'),
           (11,2,'ec2','cn_a','1d',0.0,'2022-12-30','2020-01-01','2022-12-30',100,'000300.SH','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z'),
           (12,3,'ec3','crypto','1h',5.0,'2024-06-30','2023-01-01','2024-06-30',100,'BTCUSDT-PERP.BINANCE','BTCUSDT.BINANCE',0,'none','open',0,0,1.0,1,'{}',0,1,0.1,0.1,0.1,0,0,0.5,1,1,0,0,0,0,'{}','2025-01-01T00:00:00Z');
         INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES
           (1,1,'accepted','mined','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (1,2,'rejected','manual','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (2,3,'accepted','mined','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');
         INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES
           (1,1,1,10),(1,2,1,11),(2,3,1,12);
         INSERT INTO mining_runs(id,study_id,model,endpoint,config_hash,config_toml,status,started_at,updated_at) VALUES
           (1,1,'m1','http://x','c1','','completed','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (2,2,'m2','http://x','c2','','completed','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');
         INSERT INTO tasks(task_id,kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES
           (100,'gru','pure_gru',1,2,'completed','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (101,'gru','combine_gru',2,2,'completed','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z'),
           (102,'factor_eval','eval_1',1,2,'completed','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');
         INSERT INTO gru_mining_runs(task_id,study_id,segment_seq,config_hash,config_toml,trials_total,total_accepted) VALUES
           (100,1,1,'g1','',1,0),
           (101,2,2,'g2','factor_set_id = 9\n',1,0);
         INSERT INTO study_factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at) VALUES
           (102,1,1,1,'expr','{}','2025-01-01T00:00:00Z','2025-01-01T00:00:00Z');",
    )
    .unwrap();
    migrate_factor_schema(&mut db).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_fk(&db);
    let r1: (String, String, f64, String, String, String) = db
        .query_row(
            "SELECT market,bar_interval,fee_bps,start_date,end_date,status FROM mining_arenas WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .unwrap();
    assert_eq!(
        r1,
        (
            "cn_a".into(),
            "1d".into(),
            0.0,
            "2020-01-01".into(),
            "2022-12-30".into(),
            "active".into()
        )
    );
    let r2: (String, String, f64, String, String, String) = db
        .query_row(
            "SELECT market,bar_interval,fee_bps,start_date,end_date,status FROM mining_arenas WHERE id=2",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
        )
        .unwrap();
    assert_eq!(
        r2,
        (
            "crypto".into(),
            "1h".into(),
            5.0,
            "2023-01-01".into(),
            "2024-06-30".into(),
            "archived".into()
        )
    );
    let g100: (Option<i64>, Option<i64>, Option<i32>) = db
        .query_row(
            "SELECT mining_arena_id,study_id,segment_seq FROM gru_mining_runs WHERE task_id=100",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(g100, (Some(1), None, None));
    assert_eq!(
        db.query_row("SELECT study_id FROM tasks WHERE task_id=100", [], |r| {
            r.get::<_, Option<i64>>(0)
        })
        .unwrap(),
        None
    );
    let g101: (Option<i64>, Option<i64>, Option<i32>) = db
        .query_row(
            "SELECT mining_arena_id,study_id,segment_seq FROM gru_mining_runs WHERE task_id=101",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(g101, (None, Some(2), Some(2)));
    let has_old: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='study_factor_eval_tasks')", [], |r| r.get(0)).unwrap();
    assert!(!has_old);
    let fe_study: (Option<i64>, Option<i64>, Option<i32>) = db
        .query_row(
            "SELECT mining_arena_id,study_id,segment_seq FROM factor_eval_tasks WHERE task_id=102",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(fe_study, (None, Some(1), Some(1)));
    assert!(db.execute("INSERT INTO factor_eval_tasks(task_id,mining_arena_id,study_id,segment_seq,target_kind,request_json,created_at,updated_at) VALUES(102,1,1,1,'expr','{}','t','t')", []).is_err());
    let d1: Option<String> = db
        .query_row(
            "SELECT discovery_end_date FROM factors WHERE id=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let d2: Option<String> = db
        .query_row(
            "SELECT discovery_end_date FROM factors WHERE id=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let d3: Option<String> = db
        .query_row(
            "SELECT discovery_end_date FROM factors WHERE id=3",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(d1.as_deref(), Some("2022-12-30"));
    assert_eq!(d2, None);
    assert_eq!(d3.as_deref(), Some("2024-06-30"));
    let screening_count: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM study_phases WHERE phase_kind='factor_screening'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(screening_count, 2);
    let old_seg_count: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM study_template_segments WHERE name='因子训练段'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(old_seg_count, 0);
}

#[test]
fn mining_range_lifecycle_watermark_firewall_and_model_prune_rule() {
    let f = Fixture::empty();
    let s = &f.store;
    assert!(
        s.create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "bad_win",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2022-12-31",
            ..Default::default()
        })
        .is_err()
    );
    let early = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "early_range",
            description: "d",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2018-01-01",
            end_date: "2021-12-31",
            ..Default::default()
        })
        .unwrap();
    let late = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "late_range",
            description: "d",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2018-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let updated = s
        .update_mining_arena(
            "late_range",
            UpdateMiningArenaInput {
                end_date: Some("2024-06-30"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated.arena.end_date, "2024-06-30");
    assert!(!updated.is_locked);
    let llm_f = s
        .test_create_global_factor(
            "cn_a",
            CreateFactorInput {
                name: Some("llm_late"),
                expr_toml: "[steps]\noutput='close'",
                description: None,
                parents: &[],
                source: FactorSource::Llm,
                source_model: Some("m1"),
            },
            Some(late.id),
            false,
        )
        .unwrap();
    assert_eq!(llm_f.discovery_end_date.as_deref(), Some("2024-06-30"));
    let man_f = s
        .test_create_global_factor(
            "cn_a",
            CreateFactorInput {
                name: Some("man_free"),
                expr_toml: "[steps]\noutput='open'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
            Some(late.id),
            false,
        )
        .unwrap();
    assert_eq!(man_f.discovery_end_date, None);
    let make_eval = |factor: &FactorRecord, start: &str, end: &str, tag: &str| {
        let mut r = report(factor, "000300.SH");
        r.eval_config_hash = tag.into();
        r.config.start_date = start.parse().unwrap();
        r.config.end_date = end.parse().unwrap();
        r.config.data_latest_date = end.parse().unwrap();
        r
    };
    let ev_late = make_eval(&llm_f, "2018-01-02", "2024-06-30", "ev_late");
    s.write_tx(|tx| {
        let (_, eval_id) =
            FactorService::save_factor_eval_in_arena_in(tx, late.id, "llm_late", &ev_late)?;
        FactorService::upsert_mining_arena_factor_in(
            tx,
            late.id,
            llm_f.id,
            eval_id,
            MiningArenaFactorStatus::Accepted,
            None,
            MiningArenaFactorOrigin::Llm,
        )
    })
    .unwrap();
    assert!(s.get_mining_arena("late_range").unwrap().is_locked);
    assert!(matches!(
        s.update_mining_arena(
            "late_range",
            UpdateMiningArenaInput {
                end_date: Some("2025-01-01"),
                ..Default::default()
            }
        ),
        Err(FactorServiceError::Conflict(_))
    ));
    let study = s
        .create_study(study_input(
            "fw_study",
            &[
                StudySegmentInput {
                    name: "screen".into(),
                    start_date: "2018-01-01".into(),
                    end_date: Some("2022-12-30".into()),
                },
                StudySegmentInput {
                    name: "combine".into(),
                    start_date: "2023-01-03".into(),
                    end_date: None,
                },
            ],
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 2),
            ],
        ))
        .unwrap();
    let detail = s.get_study_detail("fw_study").unwrap();
    assert_eq!(detail.pending_sync_count, 1);
    assert_eq!(detail.firewall_blocked_count, 1);
    let reused = s
        .test_create_global_factor(
            "cn_a",
            CreateFactorInput {
                name: None,
                expr_toml: "[steps]\noutput='close'",
                description: None,
                parents: &[],
                source: FactorSource::Llm,
                source_model: Some("m2"),
            },
            Some(early.id),
            false,
        )
        .unwrap();
    assert_eq!(reused.id, llm_f.id);
    assert_eq!(reused.discovery_end_date.as_deref(), Some("2021-12-31"));
    let detail2 = s.get_study_detail("fw_study").unwrap();
    assert_eq!(detail2.pending_sync_count, 2);
    assert_eq!(detail2.firewall_blocked_count, 0);
    let global_page = s
        .list_global_factors_page(&ListFactorsQuery {
            market: Some("cn_a".into()),
            arena_id: Some(late.id),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(global_page.items.len(), 1);
    assert_eq!(global_page.items[0].factor.id, llm_f.id);
    assert_eq!(global_page.items[0].arena_ids, vec![late.id]);
    let archived = s
        .update_mining_arena(
            "late_range",
            UpdateMiningArenaInput {
                status: Some(MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(archived.arena.status, MiningArenaStatus::Archived);
    assert!(matches!(
        s.create_mining_run_in_arena(late.id, run_input()),
        Err(FactorServiceError::Conflict(_))
    ));
    let ev1 = make_eval(&man_f, "2018-01-02", "2022-12-30", "ev1");
    s.save_factor_eval_in_study(study.id, Some(1), "man_free", &ev1)
        .unwrap();
    s.advance_study("fw_study").unwrap();
    let denied = s.create_study_factor_set(
        Some("fw_study"),
        &CreateStudyFactorSetInput {
            name: "wide".into(),
            description: None,
            tags: Vec::new(),
            source_kind: FactorSetSourceKind::Manual,
            source_model_id: None,
            spec: Default::default(),
            factor_ids: Some(vec![man_f.id]),
        },
    );
    assert!(matches!(
        denied,
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    let allowed = s.create_study_factor_set(
        Some("fw_study"),
        &CreateStudyFactorSetInput {
            name: "pruned".into(),
            description: None,
            tags: Vec::new(),
            source_kind: FactorSetSourceKind::ModelPrune,
            source_model_id: None,
            spec: Default::default(),
            factor_ids: Some(vec![man_f.id]),
        },
    );
    assert!(allowed.is_ok());
}

#[test]
fn v24_migration_accepts_size_neutralize_modes_and_rejects_subindustry() {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..23], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    conn.execute(
        "INSERT INTO mining_ranges(market,bar_interval,fee_bps,name,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES('cn_a','1d',0.0,'existing','all-stock','000300.SH',60,'sector','open','2018-01-02','2022-12-30','active','t','t')",
        [],
    )
    .unwrap();
    let seq_before: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='mining_ranges'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    migrate_factor_schema(&mut conn).unwrap();
    let seq_after: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='mining_arenas'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(seq_after, seq_before);
    assert_fk(&conn);

    let f = Fixture::empty();
    let s = &f.store;
    for mode in ["market_size", "sector_size", "industry_size"] {
        let range = s
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: &format!("r_{mode}"),
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: mode,
                exec_price: "open",
                start_date: "2018-01-02",
                end_date: "2022-12-30",
                ..Default::default()
            })
            .unwrap();
        assert_eq!(range.neutralize, mode);
        assert!(matches!(
            s.create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: &format!("etf_{mode}"),
                description: "",
                universe: "all-etf",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: mode,
                exec_price: "open",
                start_date: "2018-01-02",
                end_date: "2022-12-30",
                ..Default::default()
            }),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }

    // Dirty 'subindustry' row blocks v24 upgrade cleanly.
    let mut dirty = rusqlite::Connection::open_in_memory().unwrap();
    dirty.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut dirty).unwrap();
    qsuite_storage::sqlite::migrate(&mut dirty, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(
        &mut dirty,
        "factor",
        &FACTOR_MIGRATIONS[..23],
        |tx, m| {
            if m.version == 18 {
                crate::store::convergence::converge_factor_tasks_in(tx, false)?;
            } else if m.version == 20 {
                crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
            } else if m.version == 21 {
                crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
            } else if m.version == 23 {
                crate::store::migrate_v23::apply(tx)?;
            }
            Ok::<_, FactorServiceError>(())
        },
    )
    .unwrap();
    dirty
        .execute(
            "INSERT INTO mining_ranges(market,bar_interval,fee_bps,name,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
             VALUES('cn_a','1d',0.0,'dirty','all-stock','000300.SH',60,'subindustry','open','2018-01-02','2022-12-30','active','t','t')",
            [],
        )
        .unwrap();
    assert!(migrate_factor_schema(&mut dirty).is_err());
}

#[test]
fn v26_migration_and_gp_mining_store_roundtrip() {
    use crate::store::gp::{CreateGpMiningRunInput, InsertGpEliteInput};
    use qsuite_core::MarketDomain;
    use qsuite_factor_types::gp::{GpEliteOutcome, GpGenerationSummary, GpMineConfig};

    // 1. Upgrade from v25 with existing factors & mining_range_factors preserves rows & sqlite_sequence.
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..25], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    conn.execute(
        "INSERT INTO mining_ranges(market,bar_interval,fee_bps,name,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES('cn_a','1d',0.0,'r_v24','all-stock','000300.SH',60,'sector','open','2018-01-02','2022-12-30','active','t','t')",
        [],
    )
    .unwrap();
    let arena_id: i64 = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO factors(market,name,expr_hash,expr_toml,source,kind,discovery_end_date,created_at,updated_at)
         VALUES('cn_a','legacy_f','h_legacy','[steps]\noutput=\"close\"','manual','expr','2022-12-30','t','t')",
        [],
    )
    .unwrap();
    let legacy_fid: i64 = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO factor_evals(
            factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
            universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,
            ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,
            ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,
            avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,
            limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at
         ) VALUES(?1,'ev_legacy','2022-12-30','2018-01-02','2022-12-30',100,
            'all-stock','000300.SH',60,'sector','open',0.08,0,10000000.0,
            1,'[]',90,1.0,0.1,0.1,0.1,0.05,5,0.5,50.0,100.0,0,0.0,0,0,'{}','t')",
        rusqlite::params![legacy_fid],
    )
    .unwrap();
    let legacy_eid: i64 = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO mining_range_factors(range_id,factor_id,eval_id,status,origin,added_at,updated_at)
         VALUES(?1,?2,?3,'accepted','manual','t','t')",
        rusqlite::params![arena_id, legacy_fid, legacy_eid],
    )
    .unwrap();
    let factor_seq_before: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='factors'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    migrate_factor_schema(&mut conn).unwrap();
    assert_fk(&conn);
    let factor_seq_after: i64 = conn
        .query_row(
            "SELECT seq FROM sqlite_sequence WHERE name='factors'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(factor_seq_after, factor_seq_before);
    let legacy_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM mining_arena_factors WHERE factor_id=?1",
            [legacy_fid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(legacy_count, 0);
    let kept_factor: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM factors WHERE id=?1",
            [legacy_fid],
            |r| r.get(0),
        )
        .unwrap();
    let kept_eval: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM factor_evals WHERE id=?1",
            [legacy_eid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!((kept_factor, kept_eval), (1, 1));

    // 2. GP run CRUD, crypto/archived rejection, generation/elite persistence, triggers, archive auto-cancel.
    let f = Fixture::empty();
    let s = &f.store;
    let cn_range = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cn_gp",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2018-01-02",
            end_date: "2022-12-30",
            ..Default::default()
        })
        .unwrap();
    let crypto_range = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_gp",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2021-01-01",
            end_date: "2022-12-30",
            ..Default::default()
        })
        .unwrap();
    let cfg = GpMineConfig::default();
    assert!(matches!(
        s.create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: crypto_range.id,
            name: "bad_crypto",
            config: &cfg,
            submitted_by: Some("alice"),
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let run = s
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: cn_range.id,
            name: "gp_alpha_1",
            config: &cfg,
            submitted_by: Some("alice"),
        })
        .unwrap();
    assert_eq!(run.mining_arena_id, cn_range.id);
    assert_eq!(run.generations_completed, 0);
    assert_eq!(run.total_accepted, 0);

    // Record generation + idempotent elite + GP factor origin trigger.
    let ro = rusqlite::Connection::open(f.dir.join("factors.db")).unwrap();
    let gen_before: i64 = ro
        .query_row(
            "SELECT accepted_expr_generation FROM mining_arenas WHERE id=?1",
            [cn_range.id],
            |r| r.get(0),
        )
        .unwrap();
    let gp_fid = s
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(market,name,expr_hash,expr_toml,canonical_hash,oriented_canonical_hash,source,kind,discovery_end_date,created_at,updated_at)
                 VALUES('cn_a','gp_f1','h_gp_f1','[steps]\noutput=\"cs_rank(close)\"','h_gp_f1','h_gp_f1','gp','expr','2022-12-30','t','t')",
                [],
            )?;
            let fid = tx.last_insert_rowid();
            let summary = GpGenerationSummary {
                generation: 0,
                evaluated_count: 64,
                dedup_skipped_count: 4,
                viable_count: 18,
                best_fitness: Some(1.42),
                best_train_icir: Some(1.85),
                median_train_icir: Some(0.45),
                mean_ast_nodes: 5.2,
                mean_ast_depth: 2.8,
                unique_skeletons: 12,
                hall_of_fame_count: 3,
                elapsed_ms: 1200,
            };
            FactorService::record_gp_generation_in(tx, run.task_id, &summary, 64, 4, 3, Some(1.85))?;
            let elite = InsertGpEliteInput {
                elite_index: 0,
                generation_found: 0,
                factor_id: Some(fid),
                expr_hash: "h_gp_f1",
                expr_toml: "[steps]\noutput=\"cs_rank(close)\"",
                parent_factor_ids: &[],
                ast_nodes: 2,
                ast_depth: 1,
                train_icir: Some(1.85),
                val_icir: Some(1.31),
                rank_autocorr_1d: Some(0.92),
                max_range_corr: Some(0.24),
                outcome: GpEliteOutcome::Accepted,
                diagnostic_json: "{}",
                elapsed_ms: 300,
            };
            FactorService::record_gp_elite_in(tx, run.task_id, elite.clone())?;
            FactorService::record_gp_elite_in(tx, run.task_id, elite)?;
            Ok::<_, FactorServiceError>(fid)
        })
        .unwrap();
    let gp_factor = s.get_global_factor(&gp_fid.to_string()).unwrap();
    assert_eq!(gp_factor.source, FactorSource::Gp);
    let mut ev = report(&gp_factor, "all-stock");
    ev.eval_config_hash = "ev_gp1".into();
    ev.config.start_date = "2018-01-02".parse().unwrap();
    ev.config.end_date = "2022-12-30".parse().unwrap();
    ev.config.data_latest_date = "2022-12-30".parse().unwrap();
    ev.config.neutralize = NeutralizeMode::Sector;
    s.write_tx(|tx| {
        let (_, eval_id) = FactorService::save_factor_eval_in_arena_in(
            tx,
            cn_range.id,
            gp_factor.name.as_deref().unwrap(),
            &ev,
        )?;
        FactorService::upsert_mining_arena_factor_in(
            tx,
            cn_range.id,
            gp_factor.id,
            eval_id,
            MiningArenaFactorStatus::Accepted,
            None,
            MiningArenaFactorOrigin::Gp,
        )
    })
    .unwrap();
    let gen_after: i64 = ro
        .query_row(
            "SELECT accepted_expr_generation FROM mining_arenas WHERE id=?1",
            [cn_range.id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(gen_after > gen_before);

    let detail = s
        .get_gp_mining_run_detail(run.task_id, Some(cn_range.id))
        .unwrap();
    assert_eq!(detail.run.generations_completed, 1);
    assert_eq!(detail.run.total_evaluated, 64);
    assert_eq!(detail.run.total_accepted, 1);
    assert_eq!(detail.run.best_train_icir, Some(1.85));
    assert_eq!(detail.run.best_val_icir, Some(1.31));
    assert_eq!(detail.generations.len(), 1);
    assert_eq!(detail.elites.len(), 1);
    assert!(matches!(
        s.get_gp_mining_run_detail(run.task_id, Some(crypto_range.id)),
        Err(FactorServiceError::NotFound(_))
    ));
    let listed = s
        .list_gp_mining_runs(
            Some(cn_range.id),
            Some(MarketDomain::CnA),
            Some("queued"),
            20,
            0,
        )
        .unwrap();
    assert_eq!(listed.len(), 1);
    // Archiving range auto-cancels active GP run and rejects new GP runs.
    s.update_mining_arena(
        "cn_gp",
        UpdateMiningArenaInput {
            status: Some(MiningArenaStatus::Archived),
            ..Default::default()
        },
    )
    .unwrap();
    let after_archive = s
        .get_gp_mining_run_detail(run.task_id, Some(cn_range.id))
        .unwrap();
    assert_eq!(
        after_archive.run.status,
        qsuite_storage::tasks::TaskStatus::Cancelled
    );
    assert!(matches!(
        s.create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: cn_range.id,
            name: "too_late",
            config: &cfg,
            submitted_by: Some("alice"),
        }),
        Err(FactorServiceError::Conflict(_))
    ));
}

#[test]
fn migration_v25_linear_combine_preserves_data_and_triggers() {
    let mut db = rusqlite::Connection::open_in_memory().unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut db).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut db, "factor", &FACTOR_MIGRATIONS[..24], |tx, m| {
        if m.version == 14 {
            tx.execute_batch("ALTER TABLE factor_lgbm_specs DROP COLUMN model_artifacts_json;")?;
        } else if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    db.execute_batch(
        "INSERT INTO factors(id,market,name,expr_toml,expr_hash,source,created_at,updated_at,kind,discovery_end_date)
         VALUES (1,'cn_a','expr_a','close','h_expr','manual','t','t','expr','2024-06-30'),
                (2,'cn_a','lgbm_a','','h_lgbm','manual','t','t','lgbm',NULL),
                (3,'cn_a','gru_a','','h_gru','gru','t','t','gru',NULL);
         INSERT INTO factor_lgbm_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,folds_json,feature_importance_json,oos_predicted_cells,model_blob_sha256)
         VALUES (2,'all-stock','000300.SH',60,'2020-01-01','2022-12-31','{}','[]','[]','[]',42,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');
         INSERT INTO factor_gru_specs VALUES (3,'all-stock','000300.SH',60,'2020-01-01','2022-12-31','{}','[]','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','[]',99,NULL);",
    )
    .unwrap();

    // Run full migration (applies v25).
    qsuite_storage::sqlite::migrate(&mut db, "factor", FACTOR_MIGRATIONS).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_fk(&db);

    // Existing table renamed, old name gone, data and discovery_end_date intact.
    assert!(
        !db.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_lgbm_specs'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert!(
        db.prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_combine_specs'"
        )
        .unwrap()
        .exists([])
        .unwrap()
    );
    assert_eq!(
        db.query_row(
            "SELECT discovery_end_date FROM factors WHERE id=1",
            [],
            |r| r.get::<_, Option<String>>(0)
        )
        .unwrap()
        .as_deref(),
        Some("2024-06-30")
    );
    assert_eq!(
        active_model_blob_hashes_in(&db).unwrap(),
        [
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
        ]
        .into()
    );

    // All 7 triggers recreated.
    let trigger_count: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name IN (
                'trg_study_factors_accepted_expr_insert',
                'trg_study_factors_accepted_expr_update',
                'trg_study_factors_accepted_expr_delete',
                'trg_mining_arena_factors_accepted_expr_insert',
                'trg_mining_arena_factors_accepted_expr_update',
                'trg_mining_arena_factors_accepted_expr_delete',
                'trg_factors_accepted_expr_update'
            )",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(trigger_count, 7);

    // All 3 indexes recreated.
    let idx_count: i64 = db
        .query_row(
            "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name IN (
                'idx_factors_market_kind',
                'idx_factors_market_canonical_hash',
                'idx_factors_discovery_end'
            )",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(idx_count, 3);

    // 'linear' kind is now accepted by CHECK constraint.
    db.execute(
        "INSERT INTO factors(market,name,expr_toml,expr_hash,source,created_at,updated_at,kind)
         VALUES ('cn_a','lin_a',NULL,'h_lin','combine','t','t','linear')",
        [],
    )
    .unwrap();
}

#[test]
fn holdout_signal_role_filter_and_gru_combine_segment_eval_auto_enqueue() {
    use qsuite_storage::sqlite::{SqliteConfig, SqlitePool};
    let f = Fixture::new();
    let pool = SqlitePool::open_with_init(
        f.dir.join("holdout_role.db"),
        &SqliteConfig::default(),
        2,
        |conn| {
            qsuite_storage::tasks::migrate_task_schema(conn).unwrap();
            migrate_factor_schema(conn)
        },
    )
    .unwrap();
    let s = FactorService::from_pool(pool.clone());
    let study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "role_audit_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "筛选段".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2022-12-30".into()),
                },
                StudySegmentInput {
                    name: "合成段".into(),
                    start_date: "2023-01-03".into(),
                    end_date: Some("2023-12-29".into()),
                },
                StudySegmentInput {
                    name: "样本外留出段".into(),
                    start_date: "2024-01-02".into(),
                    end_date: None,
                },
            ],
            phases: &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 2),
                binding(PhaseKind::HoldoutAudit, 3),
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();

    // Advance to segment 2 (FactorCombine) and seed:
    // - 201: accepted EXPR single factor
    // - 202: accepted pure-market GRU single factor (factor_set_id IS NULL)
    // - 203: accepted LGBM combine model
    // - 204: accepted study-combine GRU model (factor_set_id IS NOT NULL)
    // - 205: accepted Linear combine model
    s.advance_study("role_audit_study").unwrap();
    pool.write_tx(|tx| -> Result<(), FactorServiceError> {
        tx.execute(
            "INSERT INTO study_factor_sets(id, study_id, name, source_kind, factor_count, created_at, updated_at)
             VALUES(10, ?1, 'fs1', 'manual', 1, 'd', 'd')",
            [study.id],
        )?;
        for (id, name, kind, origin, source, expr_toml, hash_val) in [
            (
                201_i64,
                "expr_a",
                "expr",
                "manual",
                "manual",
                Some("[steps]\noutput = 'close'"),
                Some("hash_201"),
            ),
            (202_i64, "gru_pure", "gru", "seeded", "gru", None, None),
            (203_i64, "lgbm_comb", "lgbm", "combined", "combine", None, None),
            (204_i64, "gru_comb", "gru", "combined", "combine", None, None),
            (205_i64, "lin_comb", "linear", "combined", "combine", None, None),
        ] {
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', ?2, ?3, ?4, ?5, ?6, ?6, ?7, 'd', 'd')",
                rusqlite::params![id, name, kind, expr_toml, format!("hash_{id}"), hash_val, source],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', ?3, 'd', 'd')",
                rusqlite::params![study.id, id, origin],
            )?;
        }
        tx.execute(
            "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark,
             train_min_list_days, train_start_date, train_end_date, gru_config_json,
             extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells,
             factor_set_id)
             VALUES(202, 'all', '000300.SH', 180, '2022-01-04', '2022-12-30', '{}', '[]', '', '[]', 0, NULL)",
            [],
        )?;
        tx.execute(
            "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark,
             train_min_list_days, train_start_date, train_end_date, gru_config_json,
             extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells,
             factor_set_id)
             VALUES(204, 'all', '000300.SH', 180, '2023-01-03', '2023-12-29', '{}', '[]', '', '[]', 0, 10)",
            [],
        )?;
        Ok(())
    })
    .unwrap();

    // Verify signal_role=Models vs Factors pagination & status_counts (D2 Option A: all GRU in Models).
    let models_page = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            signal_role: Some(StudySignalRole::Models),
            sort: FactorSortField::Id,
            order: Some(FactorSortOrder::Asc),
            ..Default::default()
        })
        .unwrap();
    let model_ids: Vec<i64> = models_page.items.iter().map(|i| i.factor.id).collect();
    assert_eq!(model_ids, vec![202, 203, 204, 205]);
    assert_eq!(models_page.total, 4);
    assert_eq!(models_page.status_counts.accepted, 4);

    let factors_page = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            signal_role: Some(StudySignalRole::Factors),
            sort: FactorSortField::Id,
            order: Some(FactorSortOrder::Asc),
            ..Default::default()
        })
        .unwrap();
    let factor_ids: Vec<i64> = factors_page.items.iter().map(|i| i.factor.id).collect();
    assert_eq!(factor_ids, vec![201]);
    assert_eq!(factors_page.total, 1);
    assert_eq!(factors_page.status_counts.accepted, 1);

    // Global query without study_id rejects signal_role.
    assert!(matches!(
        s.list_global_factors_page(&ListFactorsQuery {
            signal_role: Some(StudySignalRole::Models),
            ..Default::default()
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Advancing to HoldoutAudit (segment 3) auto-enqueues standalone PV GRU (202),
    // LGBM (203), study-combine GRU (204), and Linear (205).
    s.advance_study("role_audit_study").unwrap();
    let task_id: i64 = pool
        .read()
        .query_row(
            "SELECT task_id FROM study_segment_eval_tasks WHERE study_id=?1 AND segment_seq=3",
            [study.id],
            |r| r.get(0),
        )
        .unwrap();
    let rec = s.get_segment_eval_task(task_id).unwrap();
    assert_eq!(rec.factor_ids, vec![202, 203, 204, 205]);

    // Pending single factors returns [201] (expr only).
    let pending_single: Vec<i64> = s
        .pending_accepted_single_factors(study.id, 3)
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(pending_single, vec![201]);

    // StudyDetail reports holdout_eval_status & active task warning.
    let detail = s.get_study_detail("role_audit_study").unwrap();
    assert_eq!(detail.accepted_gru_count, 2);
    let eval_st = detail.holdout_eval_status.unwrap();
    assert_eq!(eval_st.accepted_model_count, 4);
    assert_eq!(eval_st.evaluated_model_count, 0);
    assert_eq!(eval_st.accepted_factor_count, 1);
    assert_eq!(eval_st.evaluated_factor_count, 0);
    assert_eq!(eval_st.active_eval_task_count, 1);
    assert!(
        detail
            .complete_warnings
            .iter()
            .any(|w| w.code == "active_holdout_eval_tasks")
    );
    assert!(
        detail
            .complete_warnings
            .iter()
            .any(|w| w.code == "missing_holdout_model_evals")
    );
}

#[test]
fn v25_to_v26_upgrade_preserves_jobs_accepted_attempt_fitness_view() {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..25], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    // Simulate a shared production DB where qsuite-jobs v19+ already created accepted_attempt_fitness.
    conn.execute_batch(
        "INSERT INTO schema_migrations(namespace, version, name, checksum_sha256, applied_at)
         VALUES('jobs', 19, 'global_mining_range_jobs', 'test', '2026-12-21T00:00:00Z');
         DROP VIEW IF EXISTS accepted_attempt_fitness;
         CREATE VIEW accepted_attempt_fitness AS
         SELECT a.run_id, a.round_no, r.mining_arena_id, e.fitness
         FROM mining_attempts a
         JOIN mining_runs r ON r.id = a.run_id
         JOIN mining_range_factors rf ON rf.range_id = r.mining_arena_id AND rf.factor_id = a.factor_id
         JOIN factor_evals e ON e.id = rf.eval_id
         WHERE a.outcome = 'accepted';",
    )
    .unwrap();

    migrate_factor_schema(&mut conn).unwrap();
    assert_fk(&conn);

    let view_exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='accepted_attempt_fitness')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(view_exists);
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM accepted_attempt_fitness", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn list_studies_sorting_and_trim_description() {
    let f = Fixture::new();
    let s = &f.store;
    let segments = test_segments();
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::StrategyBacktest, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];

    let mut a_in = study_input("sort_alpha", &segments, &phases);
    a_in.description = "  trimmed desc  ";
    let a = s.create_study(a_in).unwrap();
    assert_eq!(a.description, "trimmed desc");

    let b = s
        .create_study(study_input("sort_beta", &segments, &phases))
        .unwrap();
    let c = s
        .create_study(study_input("sort_gamma", &segments, &phases))
        .unwrap();

    // Update timestamps directly so updated_at order differs deterministically from id order.
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE studies SET updated_at='2026-12-01T00:00:00Z' WHERE id=?1",
            [b.id],
        )?;
        tx.execute(
            "UPDATE studies SET updated_at='2026-12-02T00:00:00Z' WHERE id=?1",
            [c.id],
        )?;
        tx.execute(
            "UPDATE studies SET updated_at='2026-12-03T00:00:00Z' WHERE id=?1",
            [a.id],
        )?;
        Ok(())
    })
    .unwrap();

    // Default sort is updated_at DESC, id DESC.
    let ids = |q: ListStudiesQuery| -> Vec<i64> {
        s.list_studies(&ListStudiesQuery {
            query: Some("sort_".into()),
            ..q
        })
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.study.id)
        .collect()
    };
    assert_eq!(ids(Default::default()), vec![a.id, c.id, b.id]);
    assert_eq!(
        ids(ListStudiesQuery {
            order: Some(FactorSortOrder::Asc),
            ..Default::default()
        }),
        vec![b.id, c.id, a.id]
    );
    assert_eq!(
        ids(ListStudiesQuery {
            sort: Some(StudySortField::Id),
            order: Some(FactorSortOrder::Asc),
            ..Default::default()
        }),
        vec![a.id, b.id, c.id]
    );
    assert_eq!(
        ids(ListStudiesQuery {
            sort: Some(StudySortField::Id),
            order: Some(FactorSortOrder::Desc),
            ..Default::default()
        }),
        vec![c.id, b.id, a.id]
    );

    // Seed factors so a: (0 accepted, 1 evaluated), b: (0 accepted, 2 evaluated), c: (1 accepted, 1 evaluated).
    let f1 = s
        .test_create_factor_in_study(a.id, expr_input("[steps]\noutput='open'"))
        .unwrap();
    let f2 = s
        .test_create_factor_in_study(b.id, expr_input("[steps]\noutput='high'"))
        .unwrap();
    let f3 = s
        .test_create_factor_in_study(b.id, expr_input("[steps]\noutput='low'"))
        .unwrap();
    let f4 = s
        .test_create_factor_in_study(c.id, expr_input("[steps]\noutput='close'"))
        .unwrap();
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE study_factors SET status='evaluated' WHERE factor_id IN (?1, ?2, ?3)",
            rusqlite::params![f1.id, f2.id, f3.id],
        )?;
        tx.execute(
            "UPDATE study_factors SET status='accepted' WHERE factor_id=?1",
            [f4.id],
        )?;
        Ok(())
    })
    .unwrap();

    assert_eq!(
        ids(ListStudiesQuery {
            sort: Some(StudySortField::Factors),
            order: Some(FactorSortOrder::Desc),
            ..Default::default()
        }),
        vec![c.id, b.id, a.id]
    );
    assert_eq!(
        ids(ListStudiesQuery {
            sort: Some(StudySortField::Factors),
            order: Some(FactorSortOrder::Asc),
            ..Default::default()
        }),
        vec![a.id, b.id, c.id]
    );
    assert_eq!(
        ids(ListStudiesQuery {
            sort: Some(StudySortField::Factors),
            order: Some(FactorSortOrder::Desc),
            limit: 1,
            offset: 1,
            ..Default::default()
        }),
        vec![b.id]
    );
}

#[test]
fn v27_to_v28_migration_backfills_is_composite() {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..27], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    conn.execute_batch(
        "INSERT INTO factors(id,market,name,kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES
           (1,'cn_a','raw','expr','[steps]\noutput=\"close\"','h1','manual','2026-01-01','2026-01-01'),
           (2,'cn_a','derived','expr','[steps]\noutput=\"open\"','h2','manual','2026-01-01','2026-01-01'),
           (3,'cn_a','m_lgbm','lgbm','[steps]\noutput=\"high\"','h3','manual','2026-01-01','2026-01-01'),
           (4,'cn_a','m_gru','gru','[steps]\noutput=\"low\"','h4','gru','2026-01-01','2026-01-01');
         INSERT INTO factor_parents(child_id,parent_id) VALUES (2,1);",
    )
    .unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..28], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    // v28 backfilled is_composite before v31 dropped the column.
    let flags: Vec<(i64, i64)> = conn
        .prepare("SELECT id, is_composite FROM factors ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(flags, vec![(1, 0), (2, 1), (3, 1), (4, 1)]);
    migrate_factor_schema(&mut conn).unwrap();
    assert_fk(&conn);
    let has_is_composite: bool = conn
        .prepare("SELECT 1 FROM pragma_table_info('factors') WHERE name='is_composite'")
        .unwrap()
        .exists([])
        .unwrap();
    assert!(!has_is_composite);
}

#[test]
fn exclude_set_and_10d_20d_backfill_without_is_composite() {
    let f = Fixture::new();
    let s = &f.store;
    let raw_a = create(s, "raw_a", "close", &[]).unwrap();
    let raw_b = create(s, "raw_b", "open", &[]).unwrap();
    let derived = create(s, "derived_ab", "high", &["raw_a".into()]).unwrap();
    let flagged = s
        .test_create_factor(CreateFactorInput {
            name: Some("manual_comp"),
            expr_toml: &formula("signal", "low"),
            description: None,
            parents: &[],
            source: FactorSource::Manual,
            source_model: None,
        })
        .unwrap();

    for (rec, ic10, top5_ir_10d, ic20) in [
        (&raw_a, Some(0.05), Some(2.0), Some(0.04)),
        (&raw_b, Some(0.02), Some(0.8), Some(0.01)),
        (&derived, Some(0.09), Some(3.5), Some(0.07)),
        (&flagged, Some(0.08), Some(3.1), Some(0.06)),
    ] {
        let mut r = report(rec, "stocks");
        r.research = Some(ResearchMetrics {
            rank_ic_10d: ic10,
            top5_ir_10d,
            rank_ic_20d: ic20,
            ..Default::default()
        });
        s.save_factor_eval(&rec.id.to_string(), &r).unwrap();
    }

    // Without is_composite, all expr factors (including derived lineage) are eligible.
    let default_prev = s
        .preview_study_factor_set(None, &Default::default())
        .unwrap();
    let default_ids: Vec<i64> = default_prev.items.iter().map(|i| i.factor_id).collect();
    assert!(default_ids.contains(&raw_a.id));
    assert!(default_ids.contains(&raw_b.id));
    assert!(default_ids.contains(&derived.id));
    assert!(default_ids.contains(&flagged.id));

    // Legacy JSON containing include_composites is ignored losslessly.
    let with_comp: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "include_composites": true,
        "sort_by": "top5_ir_10d",
        "min_rank_ic_10d": 0.04,
        "min_rank_ic_20d": 0.03
    }))
    .unwrap();
    assert!(
        serde_json::to_value(&with_comp)
            .unwrap()
            .get("include_composites")
            .is_none()
    );
    let comp_prev = s.preview_study_factor_set(None, &with_comp).unwrap();
    let comp_ids: Vec<i64> = comp_prev.items.iter().map(|i| i.factor_id).collect();
    assert_eq!(comp_ids, vec![derived.id, flagged.id, raw_a.id]);

    // exclude_set_ids excludes members of an existing set.
    let first_set = s
        .create_study_factor_set(
            None,
            &CreateStudyFactorSetInput {
                name: "sleeve_1".into(),
                description: None,
                tags: Vec::new(),
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: Default::default(),
                factor_ids: Some(vec![raw_a.id, derived.id, flagged.id]),
            },
        )
        .unwrap();
    let sleeve2_spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "exclude_set_ids": [first_set.set.id]
    }))
    .unwrap();
    let sleeve2_prev = s.preview_study_factor_set(None, &sleeve2_spec).unwrap();
    let sleeve2_ids: Vec<i64> = sleeve2_prev.items.iter().map(|i| i.factor_id).collect();
    assert_eq!(sleeve2_ids, vec![raw_b.id]);

    // missing_research_after uses json_type: explicit null keys do NOT re-trigger backfill,
    // whereas missing keys DO trigger backfill.
    let study = s.resolve_study(None).unwrap();
    let null_ev = create(s, "null_10d", "vwap", &[]).unwrap();
    let mut nr = report(&null_ev, "stocks");
    nr.research = Some(ResearchMetrics::default());
    s.save_factor_eval(&null_ev.id.to_string(), &nr).unwrap();

    let missing_ev = create(s, "old_no_10d", "high - low", &[]).unwrap();
    let mr = report(&missing_ev, "stocks");
    s.save_factor_eval(&missing_ev.id.to_string(), &mr).unwrap();
    Connection::open(s.path())
        .unwrap()
        .execute(
            "UPDATE factor_evals SET detail_json = json_remove(detail_json, '$.research.top5_ir_10d', '$.research.rank_ic_20d') WHERE factor_id = ?",
            [missing_ev.id],
        )
        .unwrap();
    let missing_ids: Vec<i64> = s
        .list_factors(&ListFactorsQuery {
            study_id: Some(study.id),
            segment_seq: Some(study.current_segment_seq),
            missing_research_after: Some(0),
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .map(|i| i.factor.id)
        .collect();
    assert!(missing_ids.contains(&missing_ev.id), "{missing_ids:?}");
    assert!(!missing_ids.contains(&null_ev.id), "{missing_ids:?}");
    assert!(!missing_ids.contains(&raw_a.id), "{missing_ids:?}");

    // Validation: invalid exclude_set_ids, overlap with include_ids, and dual sort_by/priority.
    let bad_zero: FactorSetFilterSpec =
        serde_json::from_value(serde_json::json!({"exclude_set_ids": [0]})).unwrap();
    assert!(s.preview_study_factor_set(None, &bad_zero).is_err());
    let overlap_spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "exclude_set_ids": [first_set.set.id],
        "include_ids": [raw_a.id]
    }))
    .unwrap();
    assert!(s.preview_study_factor_set(None, &overlap_spec).is_err());
    assert!(
        serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
            "sort_by": "ir",
            "priority": "margin"
        }))
        .is_err()
    );
    let unknown_spec = serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
        "not_a_real_field": 1
    }));
    assert!(unknown_spec.is_err());
}

#[test]
fn shard_checkpoint_persists_fences_epoch_preserves_progress_and_tracks_gc_blobs() {
    let dir = std::env::temp_dir().join(format!("shard-ckpt-store-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
    let study = seed_test_study(&store, "ckpt-study", false);
    let db = Connection::open(store.path()).unwrap();
    for expr in ["open / close", "high / close"] {
        store
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    name: None,
                    description: None,
                    expr_toml: &format!("[steps]\noutput = '{expr}'"),
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
    }
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=?",
        [study.id],
    )
    .unwrap();

    // Missing task returns None / false cleanly.
    assert!(store.load_shard_checkpoint(999_999).unwrap().is_none());
    assert!(
        !store
            .save_shard_checkpoint(999_999, 1, Some(&serde_json::json!({"version": 1})))
            .unwrap()
    );

    // Combine run checkpoint lifecycle + progress preservation.
    let combine_run = store
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput::default(),
        )
        .unwrap();
    let started = store
        .mark_study_combine_run_running(combine_run.id)
        .unwrap();
    assert_eq!(started.status, StudyCombineRunStatus::Running);
    let init_state = store
        .load_shard_checkpoint(combine_run.id)
        .unwrap()
        .unwrap();
    assert!(init_state.payload.is_none());
    let epoch = init_state.run_epoch;

    // Bind snapshot_ref and ensure subsequent checkpoint saves preserve it.
    let snap = "a".repeat(64);
    db.execute(
        "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, snapshot_ref, cursor_json, updated_at)
         VALUES(?1, 1, 1, ?2, '{}', '2026-01-01T00:00:00Z')",
        rusqlite::params![combine_run.id, snap],
    )
    .unwrap();
    let m1 = "1".repeat(64);
    let s1 = "2".repeat(64);
    let m_upper = format!("3{}", "A".repeat(63));
    let payload = serde_json::json!({
        "version": 1,
        "completed": {
            "0": {
                "model_sha256": m1,
                "signal_sha256": s1,
            },
            "1": {
                "model_sha256": m_upper,
                "signal_sha256": "not-a-sha",
            }
        }
    });
    assert!(
        store
            .save_shard_checkpoint(combine_run.id, epoch, Some(&payload))
            .unwrap()
    );
    // Stale run_epoch is fenced out.
    assert!(
        !store
            .save_shard_checkpoint(combine_run.id, epoch + 99, Some(&payload))
            .unwrap()
    );
    let loaded = store
        .load_shard_checkpoint(combine_run.id)
        .unwrap()
        .unwrap();
    assert_eq!(loaded.snapshot_ref.as_deref(), Some(snap.as_str()));
    assert_eq!(loaded.payload.as_ref(), Some(&payload));

    let active = active_blob_hashes_in(&db).unwrap();
    assert!(active.contains(&m1));
    assert!(active.contains(&s1));
    assert!(active.contains(&m_upper.to_ascii_lowercase()));
    assert!(!active.contains("not-a-sha"));

    // Simulate progress saved + restart requeue: mark_study_combine_run_running keeps progress.
    assert!(
        store
            .record_study_combine_run_progress(combine_run.id, 4, 12, "progress\n")
            .unwrap()
    );
    assert!(
        store
            .record_study_combine_run_progress(combine_run.id, 0, 0, "waiting for memory\n")
            .unwrap()
    );
    let waiting = store.get_study_combine_run(combine_run.id).unwrap().run;
    assert_eq!((waiting.done_folds, waiting.total_folds), (4, 12));
    db.execute(
        "UPDATE tasks SET status='queued', run_epoch=run_epoch+1 WHERE task_id=?",
        [combine_run.id],
    )
    .unwrap();
    let resumed = store
        .mark_study_combine_run_running(combine_run.id)
        .unwrap();
    assert_eq!(resumed.done_folds, 4);
    assert_eq!(resumed.total_folds, 12);
    // Running re-entry with checkpoint also keeps progress.
    let resumed_again = store
        .mark_study_combine_run_running(combine_run.id)
        .unwrap();
    assert_eq!(resumed_again.done_folds, 4);
    assert_eq!(resumed_again.total_folds, 12);
    // Clearing checkpoint removes payload cleanly and drops blobs from GC set.
    let cur_epoch = store
        .load_shard_checkpoint(combine_run.id)
        .unwrap()
        .unwrap()
        .run_epoch;
    assert!(
        store
            .save_shard_checkpoint(combine_run.id, cur_epoch, None)
            .unwrap()
    );
    assert!(
        store
            .load_shard_checkpoint(combine_run.id)
            .unwrap()
            .unwrap()
            .payload
            .is_none()
    );
    assert!(
        active_shard_checkpoint_blob_hashes_in(&db)
            .unwrap()
            .is_empty()
    );

    // GRU run checkpoint lifecycle + terminal GC release.
    let gru_run = store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: None,
            study_id: Some(study.id),
            segment_seq: Some(1),
            trials_total: 1,
            config_hash: "cfg-hash",
            config_toml: "",
        })
        .unwrap();
    store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: gru_run.id,
            status: GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    let g_epoch = store
        .load_shard_checkpoint(gru_run.id)
        .unwrap()
        .unwrap()
        .run_epoch;
    let gm = "4".repeat(64);
    let gs = "5".repeat(64);
    let g_payload = serde_json::json!({
        "version": 1,
        "completed": { "0": { "model_sha256": gm, "signal_sha256": gs } }
    });
    assert!(
        store
            .save_shard_checkpoint(gru_run.id, g_epoch, Some(&g_payload))
            .unwrap()
    );
    let active_gru = active_blob_hashes_in(&db).unwrap();
    assert!(active_gru.contains(&gm) && active_gru.contains(&gs));

    // Terminal state releases blobs immediately without waiting for cursor scrub.
    store
        .update_gru_mining_run(UpdateGruMiningRunInput {
            run_id: gru_run.id,
            status: GruMiningRunStatus::Failed,
            error_message: Some("boom".into()),
        })
        .unwrap();
    assert!(
        !store
            .save_shard_checkpoint(gru_run.id, g_epoch, Some(&g_payload))
            .unwrap()
    );
    let after_fail = active_blob_hashes_in(&db).unwrap();
    assert!(!after_fail.contains(&gm) && !after_fail.contains(&gs));
    // Unsupported task kind is rejected cleanly.
    let eval_task = db
        .query_row("SELECT task_id FROM tasks WHERE kind='gru'", [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap();
    let _ = eval_task;
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn v27_experiment_assets_tags_archive_and_validate_link() {
    assert_eq!(
        i64::from(CURRENT_DB_VERSION),
        FACTOR_MIGRATIONS.last().unwrap().version
    );
    let f = Fixture::empty();
    let s = &f.store;
    let study = s
        .create_study(study_input(
            "assets_v27",
            &test_segments(),
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
        ))
        .unwrap();
    let a = create_accepted(s, "f_a", "close");
    let b = create_accepted(s, "f_b", "open");

    // Create factor set with tags & note.
    let fset = s
        .create_study_factor_set(
            Some("assets_v27"),
            &CreateStudyFactorSetInput {
                name: "fs_clean".into(),
                description: Some("initial note".into()),
                tags: vec!["r18".into(), "Clean".into()],
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: Default::default(),
                factor_ids: Some(vec![a.id, b.id]),
            },
        )
        .unwrap()
        .set;
    assert_eq!(fset.tags, vec!["clean", "r18"]);
    assert!(fset.archived_at.is_none());

    // Archive factor set -> hidden from default list, visible with include_archived, and rejected by validate_link.
    let archived = s
        .update_study_factor_set_meta(
            Some("assets_v27"),
            fset.id,
            &UpdateAssetMetaInput {
                add_tags: vec!["obsolete".into()],
                archived: Some(true),
                ..Default::default()
            },
        )
        .unwrap()
        .set;
    assert!(archived.archived_at.is_some());
    assert_eq!(archived.tags, vec!["clean", "obsolete", "r18"]);
    assert!(
        s.list_study_factor_sets_with_meta(study.id, &[], false)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s.list_study_factor_sets_with_meta(study.id, &["obsolete".into()], true)
            .unwrap()
            .len(),
        1
    );
    let err = s
        .create_study_combine_run(
            Some("assets_v27"),
            &CreateStudyCombineRunInput {
                factor_set_id: Some(fset.id),
                target_name: Some("blocked_combo".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        err.to_string().contains("archived"),
        "expected archived error, got: {err}"
    );

    // Unarchive factor set -> combine run succeeds with tags & note.
    s.update_study_factor_set_meta(
        Some("assets_v27"),
        fset.id,
        &UpdateAssetMetaInput {
            remove_tags: vec!["obsolete".into()],
            archived: Some(false),
            ..Default::default()
        },
    )
    .unwrap();
    let combo = s
        .create_study_combine_run(
            Some("assets_v27"),
            &CreateStudyCombineRunInput {
                factor_set_id: Some(fset.id),
                target_name: Some("tagged_combo".into()),
                description: Some("combo note".into()),
                tags: vec!["r19".into()],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(combo.tags, vec!["r19"]);
    assert!(combo.archived_at.is_none());

    let updated = s
        .update_study_combine_run_meta(
            Some("assets_v27"),
            combo.id,
            &UpdateAssetMetaInput {
                add_tags: vec!["cand".into()],
                note: Some(Some("updated note".into())),
                archived: Some(true),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated.tags, vec!["cand", "r19"]);
    assert_eq!(updated.description.as_deref(), Some("updated note"));
    assert!(updated.archived_at.is_some());
    assert!(
        s.list_study_combine_runs_with_meta(study.id, None, None, &[], false, 20, 0)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        s.list_study_combine_runs_with_meta(study.id, None, None, &["cand".into()], true, 20, 0)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        s.list_study_factor_sets_page(study.id, None, None, 20, 0)
            .unwrap()
            .total,
        1
    );
    assert!(
        s.create_study_combine_run(
            Some("assets_v27"),
            &CreateStudyCombineRunInput {
                factor_set_id: Some(999_999),
                target_name: Some("missing_fs".into()),
                ..Default::default()
            },
        )
        .is_err()
    );
}

#[test]
fn combine_run_validates_monotone_constraints_and_context_factors() {
    use qsuite_factor_types::combine::{CombineConfig, LinearTrainParams, TrainParams};
    let f = Fixture::empty();
    let s = &f.store;
    let segments = [StudySegmentInput {
        name: "seg1".into(),
        start_date: "2020-01-02".into(),
        end_date: Some("2025-12-31".into()),
    }];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let mut input = study_input("combine-val", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = s.create_study(input).unwrap();
    let create_in = |name: &str, expr: &str| {
        let rec = s
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: expr,
                    name: Some(name),
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
        let rep = report(&rec, "000300.SH");
        s.save_factor_eval_in_study(study.id, Some(1), &rec.id.to_string(), &rep)
            .unwrap();
        rec
    };
    let a = create_in("fa", "[steps]\noutput = 'close'");
    let b = create_in("fb", "[steps]\noutput = 'open'");
    let c = create_in("fc", "[steps]\noutput = 'high'");
    let make_run = |ids: Option<Vec<i64>>, cfg: CombineConfig| {
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: ids,
                combine_config: cfg,
                tags: vec![],
            },
        )
    };
    // Invalid length rejected.
    let bad_len = CombineConfig {
        lgbm: TrainParams {
            monotone_constraints: Some(vec![1]),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        make_run(Some(vec![a.id, b.id]), bad_len),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Invalid value rejected.
    let bad_val = CombineConfig {
        lgbm: TrainParams {
            monotone_constraints: Some(vec![2, 0]),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        make_run(Some(vec![a.id, b.id]), bad_val),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Linear model accepts extra_factor_ids, rejects monotone_constraints.
    let mut lin_ctx = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        extra_factor_ids: Some(vec![c.id]),
        ..Default::default()
    };
    assert!(make_run(Some(vec![a.id, b.id]), lin_ctx.clone()).is_ok());
    lin_ctx.extra_factor_ids = None;
    lin_ctx.lgbm.monotone_constraints = Some(vec![1, -1]);
    assert!(matches!(
        make_run(Some(vec![a.id, b.id]), lin_ctx),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Missing extra factor rejected.
    let bad_ctx = CombineConfig {
        extra_factor_ids: Some(vec![999_999]),
        ..Default::default()
    };
    assert!(matches!(
        make_run(Some(vec![a.id, b.id]), bad_ctx),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Duplicate explicit input_factor_ids rejected when monotone_constraints is set.
    let dup_mc = CombineConfig {
        lgbm: TrainParams {
            monotone_constraints: Some(vec![1, -1]),
            ..Default::default()
        },
        ..Default::default()
    };
    assert!(matches!(
        make_run(Some(vec![a.id, a.id]), dup_mc),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Out-of-order input_factor_ids are co-sorted with monotone_constraints.
    let mut ok_cfg = CombineConfig {
        extra_factor_ids: Some(vec![c.id]),
        ts_zscore_factor_ids: Some(vec![c.id]),
        ts_norm_window: Some(120),
        ..Default::default()
    };
    ok_cfg.lgbm.monotone_constraints = Some(vec![1, -1]);
    let run = make_run(Some(vec![b.id, a.id]), ok_cfg).unwrap();
    assert_eq!(run.input_factor_ids, vec![a.id, b.id]);
    assert_eq!(
        run.combine_config.lgbm.monotone_constraints,
        Some(vec![-1, 1])
    );
    assert_eq!(run.combine_config.extra_factor_ids, Some(vec![c.id]));
    assert_eq!(run.combine_config.ts_zscore_factor_ids, Some(vec![c.id]));
    assert_eq!(run.combine_config.ts_norm_window, Some(120));
}

#[test]
fn net_top5_excess_cost_ranking_and_legacy_eval_v3_deser() {
    // Legacy eval_v3 ResearchMetrics JSON without 10d / rank_autocorr_1d fields.
    let legacy_json = r#"{"rank_ic_1d":0.05,"rank_ic_5d":0.06,"rank_ic_10d":0.07,"top5_ann_excess":0.1,"top5_ir":1.0,"top5_one_sided_turnover":0.2}"#;
    let parsed: qsuite_factor_types::eval::ResearchMetrics =
        serde_json::from_str(legacy_json).unwrap();
    assert_eq!(parsed.top5_ann_excess_10d, None);
    assert_eq!(parsed.top10_one_sided_turnover_10d, None);
    assert_eq!(parsed.rank_autocorr_1d, None);

    let item = |id: i64, gross10: f64, turn10: f64| FactorSetItemSummary {
        research: qsuite_factor_types::eval::ResearchMetrics {
            top5_ann_excess_10d: Some(gross10),
            top5_ir_10d: Some(1.2),
            top5_one_sided_turnover_10d: Some(turn10),
            ..Default::default()
        },
        margin_bps: None,
        factor_id: id,
        name: None,
        description: None,
        field_groups: Vec::new(),
        ir: Some(1.0),
        fitness: Some(1.0),
        rank_ic_mean: None,
        rank_ic_ir: None,
        ann_excess_return: None,
        two_sided_turnover: None,
        rank_autocorr_1d: None,
        positive_year_ratio: None,
        folded_count: 0,
        has_fingerprint: false,
        active_slices: 0,
        total_slices: 0,
    };
    let high_gross_high_turn = item(1, 0.25, 0.95);
    let mod_gross_low_turn = item(2, 0.20, 0.15);
    let spec = FactorSetFilterSpec {
        round_trip_cost_bps: Some(35.0),
        min_net_top5_excess_10d: Some(0.18),
        sort_by: FactorSetPriority::NetTop5Excess10d,
        ..Default::default()
    };
    assert!(!passes_factor_set_scalar(&high_gross_high_turn, &spec));
    assert!(passes_factor_set_scalar(&mod_gross_low_turn, &spec));
    let mut both = vec![high_gross_high_turn, mod_gross_low_turn];
    sort_factor_set_items(&mut both, spec.sort_by, spec.resolved_round_trip_cost_bps());
    assert_eq!(both[0].factor_id, 2);
    assert_eq!(both[1].factor_id, 1);

    // Cover NetTop5Excess5d, invalid net_top5_excess inputs, and flat JSON round-trip.
    assert_eq!(net_top5_excess(Some(0.2), Some(0.1), 0, 35.0), None);
    assert_eq!(net_top5_excess(Some(0.2), Some(0.1), 5, f64::NAN), None);
    assert_eq!(net_top5_excess(Some(f64::NAN), Some(0.1), 5, 35.0), None);
    assert_eq!(
        net_top5_excess(Some(0.2), Some(f64::INFINITY), 5, 35.0),
        None
    );

    let mut item5 = both[0].clone();
    item5.rank_autocorr_1d = Some(0.85);
    item5.research.rank_autocorr_1d = Some(0.85);
    item5.research.top5_ann_excess_5d = Some(0.18);
    item5.research.top5_one_sided_turnover_5d = Some(0.20);
    let score_5d = FactorSetPriority::NetTop5Excess5d
        .score(&item5, 35.0)
        .expect("5d net excess");
    let expected_5d = 0.18 - 0.20 * (242.0 / 5.0) * (35.0 / 10_000.0);
    assert!((score_5d - expected_5d).abs() < 1e-12);
    let flat_json = serde_json::to_string(&item5).unwrap();
    let round_tripped: FactorSetItemSummary = serde_json::from_str(&flat_json).unwrap();
    assert_eq!(round_tripped.rank_autocorr_1d, Some(0.85));
}

#[test]
fn pit_factor_set_validation_and_static_candidate_selection() {
    let f = Fixture::empty();
    let s = &f.store;

    // Non-cn_a study rejects PIT eval bounds.
    let crypto_study = s
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "btc_pit_reject",
            description: "btc",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-01".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    let err = s.create_study_factor_set(
        Some(&crypto_study.id.to_string()),
        &CreateStudyFactorSetInput {
            name: "bad-crypto".into(),
            description: None,
            source_kind: FactorSetSourceKind::Derived,
            source_model_id: None,
            spec: FactorSetFilterSpec {
                eval_end: Some("2024-06-01".parse().unwrap()),
                ..Default::default()
            },
            factor_ids: None,
            tags: vec![],
        },
    );
    assert!(matches!(err, Err(FactorServiceError::InvalidInput(_))));

    // Multi-segment cn_a study for PIT date boundary checks and static candidate ops.
    let segments = [
        StudySegmentInput {
            name: "seg1".into(),
            start_date: "2020-01-02".into(),
            end_date: Some("2025-12-31".into()),
        },
        StudySegmentInput {
            name: "seg2".into(),
            start_date: "2026-01-02".into(),
            end_date: Some("2026-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let study = s
        .create_study(study_input("pit-val", &segments, &phases))
        .unwrap();
    for bad_spec in [
        FactorSetFilterSpec {
            eval_start: Some("2019-12-31".parse().unwrap()),
            ..Default::default()
        },
        FactorSetFilterSpec {
            eval_start: Some("2026-01-01".parse().unwrap()),
            ..Default::default()
        },
        FactorSetFilterSpec {
            eval_end: Some("2026-06-01".parse().unwrap()),
            ..Default::default()
        },
        FactorSetFilterSpec {
            eval_start: Some("2021-06-01".parse().unwrap()),
            eval_end: Some("2021-06-01".parse().unwrap()),
            ..Default::default()
        },
        FactorSetFilterSpec {
            round_trip_cost_bps: Some(-1.0),
            ..Default::default()
        },
        FactorSetFilterSpec {
            round_trip_cost_bps: Some(1001.0),
            ..Default::default()
        },
        FactorSetFilterSpec {
            round_trip_cost_bps: Some(f64::NAN),
            ..Default::default()
        },
        FactorSetFilterSpec {
            min_net_top5_excess_5d: Some(f64::NAN),
            ..Default::default()
        },
    ] {
        let res = s.create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "invalid-pit".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: bad_spec.clone(),
                factor_ids: None,
                tags: vec![],
            },
        );
        assert!(
            matches!(res, Err(FactorServiceError::InvalidInput(_))),
            "expected InvalidInput for {bad_spec:?}"
        );
    }

    // Create three evaluated factors (two accepted) and two manual sets to test static set ops.
    let create_eval = |name: &str, expr: &str, accept: bool| {
        let rec = s
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: expr,
                    name: Some(name),
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
        let rep = report(&rec, "000300.SH");
        s.save_factor_eval_in_study(study.id, Some(1), &rec.id.to_string(), &rep)
            .unwrap();
        if accept {
            s.update_factor_status_in_study(
                study.id,
                UpdateStatusInput {
                    target: &rec.id.to_string(),
                    new_status: FactorStatus::Accepted,
                    status_note: None,
                    name: None,
                    description: None,
                },
            )
            .unwrap();
        }
        rec
    };
    let f1 = create_eval("pf1", "[steps]\noutput = 'close'", true);
    let f2 = create_eval("pf2", "[steps]\noutput = 'open'", true);
    let f3 = create_eval("pf3", "[steps]\noutput = 'high'", false);

    let set_a = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "set-a".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1.id, f2.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    let set_b = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "set-b".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f2.id, f3.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;

    for (idx, op, accepted_only, expected) in [
        (
            0,
            FactorSetCombineOp::Union,
            false,
            vec![f1.id, f2.id, f3.id],
        ),
        (1, FactorSetCombineOp::Intersect, false, vec![f2.id]),
        (2, FactorSetCombineOp::Subtract, false, vec![f1.id]),
        (3, FactorSetCombineOp::Union, true, vec![f1.id, f2.id]),
        (4, FactorSetCombineOp::Union, true, vec![f1.id, f2.id]),
        (5, FactorSetCombineOp::Union, true, vec![f1.id]),
        (6, FactorSetCombineOp::Union, false, vec![f1.id]),
    ] {
        let created = s
            .create_study_factor_set(
                Some(&study.id.to_string()),
                &CreateStudyFactorSetInput {
                    name: format!("pit-op-{idx}"),
                    description: None,
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    spec: FactorSetFilterSpec {
                        eval_end: Some("2021-12-31".parse().unwrap()),
                        accepted_only,
                        parent_set_id: (idx < 3 || idx == 4).then_some(set_a.id),
                        secondary_set_id: (!(3..5).contains(&idx)).then_some(set_b.id),
                        combine_op: if idx >= 5 {
                            Some(FactorSetCombineOp::Subtract)
                        } else {
                            (idx < 3).then_some(op)
                        },
                        include_ids: if idx == 3 { vec![f2.id] } else { vec![] },
                        exclude_ids: if idx == 3 { vec![f3.id] } else { vec![] },
                        ..Default::default()
                    },
                    factor_ids: None,
                    tags: vec![],
                },
            )
            .unwrap();
        let task_id = created.set.build_task_id.expect("async task");
        let plan = s.prepare_factor_set_build(task_id).unwrap();
        let mut got: Vec<i64> = plan.candidates.iter().map(|c| c.factor_id).collect();
        got.sort_unstable();
        let mut want = expected;
        want.sort_unstable();
        assert_eq!(got, want, "idx={idx}");
    }
}

#[test]
fn combine_run_context_inputs_and_complete_lineage() {
    use qsuite_factor_types::combine::{
        CombineConfig, CombineFactorMeta, CombineReport, TrainParams,
    };

    let f = Fixture::empty();
    let s = &f.store;
    let segments = [StudySegmentInput {
        name: "seg1".into(),
        start_date: "2020-01-02".into(),
        end_date: Some("2025-12-31".into()),
    }];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let mut input = study_input("combine-lineage", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = s.create_study(input).unwrap();
    let create_eval = |name: &str, expr: &str, accept: bool| {
        let rec = s
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: expr,
                    name: Some(name),
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
        let rep = report(&rec, "000300.SH");
        s.save_factor_eval_in_study(study.id, Some(1), &rec.id.to_string(), &rep)
            .unwrap();
        if accept {
            s.update_factor_status_in_study(
                study.id,
                UpdateStatusInput {
                    target: &rec.id.to_string(),
                    new_status: FactorStatus::Accepted,
                    status_note: None,
                    name: None,
                    description: None,
                },
            )
            .unwrap();
        }
        rec
    };
    let a = create_eval("la", "[steps]\noutput = 'close'", true);
    let b = create_eval("lb", "[steps]\noutput = 'open'", true);
    let ctx = create_eval("lc", "[steps]\noutput = 'high'", false);

    // input_factor_ids: None with monotone_constraints mismatch vs match.
    let mut bad_mc = CombineConfig::default();
    bad_mc.lgbm.monotone_constraints = Some(vec![1]);
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: None,
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: bad_mc,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));

    let no_ctx_cfg = CombineConfig {
        lgbm: TrainParams {
            monotone_constraints: Some(vec![1, -1]),
            ..Default::default()
        },
        ..Default::default()
    };
    let run_plain = s
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("plain_combo".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: None,
                combine_config: no_ctx_cfg.clone(),
                tags: vec![],
            },
        )
        .unwrap();
    assert!(s.study_combine_extra_inputs(&run_plain).unwrap().is_empty());

    let mut with_ctx_cfg = no_ctx_cfg.clone();
    with_ctx_cfg.extra_factor_ids = Some(vec![ctx.id]);
    let run_ctx = s
        .create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("ctx_combo".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![a.id, b.id]),
                combine_config: with_ctx_cfg.clone(),
                tags: vec![],
            },
        )
        .unwrap();
    let loaded_ctx = s.study_combine_extra_inputs(&run_ctx).unwrap();
    assert_eq!(
        loaded_ctx.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![ctx.id]
    );

    let make_snap = |r: &FactorRecord| LgbmInputFactorSnapshot {
        id: Some(r.id),
        name: r.name.clone().expect("named factor"),
        expr_hash: r.expr_hash.clone(),
        warmup_days: 0,
        expr_toml: r.expr_toml.clone().unwrap_or_default(),
    };
    let make_meta = |r: &FactorRecord| CombineFactorMeta {
        id: Some(r.id),
        name: r.name.clone().expect("named factor"),
        expr_hash: r.expr_hash.clone(),
        warmup_days: 0,
    };
    let make_report = |hash: &str, cfg: &CombineConfig, ctx_meta: Vec<CombineFactorMeta>| {
        let mut ev = report(&a, "000300.SH");
        ev.expr_hash = hash.into();
        CombineReport {
            combo_hash: hash.into(),
            factors: vec![make_meta(&a), make_meta(&b)],
            extra_factors: ctx_meta,
            combine_config: cfg.clone(),
            eval: ev,
            folds: vec![],
            fold_models: vec![],
            feature_importance: vec![],
            oos_predicted_cells: 10,
        }
    };

    s.mark_study_combine_run_running(run_plain.id).unwrap();
    let done_plain = s
        .complete_study_combine_run(
            run_plain.id,
            &make_report("combo_hash_plain", &no_ctx_cfg, vec![]),
            &[make_snap(&a), make_snap(&b)],
            &"1".repeat(64),
            None,
        )
        .unwrap()
        .unwrap();
    assert!(done_plain.result_factor_id.is_some());

    s.mark_study_combine_run_running(run_ctx.id).unwrap();
    let done_ctx = s
        .complete_study_combine_run_with_extra(
            run_ctx.id,
            &make_report("combo_hash_ctx", &with_ctx_cfg, vec![make_meta(&ctx)]),
            &[make_snap(&a), make_snap(&b)],
            &[make_snap(&ctx)],
            &"2".repeat(64),
            None,
        )
        .unwrap()
        .unwrap();
    let result_id = done_ctx.result_factor_id.expect("result factor");
    let detail = s
        .get_factor_detail_in_study(Some(study.id), &result_id.to_string())
        .unwrap();
    let lgbm_spec = detail.lgbm_spec.expect("lgbm_spec");
    assert_eq!(lgbm_spec.extra_factors.len(), 1);
    assert_eq!(lgbm_spec.extra_factors[0].id, Some(ctx.id));
    let mut parents = detail.factor.parent_ids.clone();
    parents.sort_unstable();
    let mut expected_parents = vec![a.id, b.id, ctx.id];
    expected_parents.sort_unstable();
    assert_eq!(parents, expected_parents);
}

#[test]
fn combine_run_auto_naming_uses_model_method_prefix() {
    use qsuite_factor_types::combine::{
        CombineConfig, CombineFactorMeta, CombineReport, LinearLoss, LinearMethod,
        LinearTrainParams,
    };

    let f = Fixture::empty();
    let s = &f.store;
    let segments = [StudySegmentInput {
        name: "seg1".into(),
        start_date: "2020-01-02".into(),
        end_date: Some("2025-12-31".into()),
    }];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
    ];
    let mut input = study_input("combine-auto-naming", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    let study = s.create_study(input).unwrap();
    let create_accepted = |name: &str, expr: &str| {
        let rec = s
            .test_create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: expr,
                    name: Some(name),
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
        let rep = report(&rec, "000300.SH");
        s.save_factor_eval_in_study(study.id, Some(1), &rec.id.to_string(), &rep)
            .unwrap();
        s.update_factor_status_in_study(
            study.id,
            UpdateStatusInput {
                target: &rec.id.to_string(),
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
        rec
    };
    let a = create_accepted("na", "[steps]\noutput = 'close'");
    let b = create_accepted("nb", "[steps]\noutput = 'open'");

    let make_snap = |r: &FactorRecord| LgbmInputFactorSnapshot {
        id: Some(r.id),
        name: r.name.clone().expect("named factor"),
        expr_hash: r.expr_hash.clone(),
        warmup_days: 0,
        expr_toml: r.expr_toml.clone().unwrap_or_default(),
    };
    let make_meta = |r: &FactorRecord| CombineFactorMeta {
        id: Some(r.id),
        name: r.name.clone().expect("named factor"),
        expr_hash: r.expr_hash.clone(),
        warmup_days: 0,
    };
    let snaps = [make_snap(&a), make_snap(&b)];
    let make_report = |hash: &str, cfg: &CombineConfig| {
        let mut ev = report(&a, "000300.SH");
        ev.expr_hash = hash.into();
        CombineReport {
            combo_hash: hash.into(),
            factors: vec![make_meta(&a), make_meta(&b)],
            extra_factors: vec![],
            combine_config: cfg.clone(),
            eval: ev,
            folds: vec![],
            fold_models: vec![],
            feature_importance: vec![],
            oos_predicted_cells: 10,
        }
    };
    let create_run = |target_name: Option<&str>, cfg: &CombineConfig| {
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: target_name.map(str::to_owned),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![a.id, b.id]),
                combine_config: cfg.clone(),
                tags: vec![],
            },
        )
        .unwrap()
    };
    let complete_run = |run_id: i64, hash: &str, cfg: &CombineConfig, idx: u8| {
        s.mark_study_combine_run_running(run_id).unwrap();
        s.complete_study_combine_run(
            run_id,
            &make_report(hash, cfg),
            &snaps,
            &format!("{idx:02x}").repeat(32),
            None,
        )
        .unwrap()
        .unwrap()
    };

    let ridge_cfg = |alpha: f64| CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::Regularized,
            loss: LinearLoss::Squared,
            l1_ratio: 0.0,
            alpha,
            ..Default::default()
        }),
        ..Default::default()
    };
    let cases = [
        ("lgbm", CombineConfig::default(), "lgbm_5d_f2_v1"),
        ("ridge", ridge_cfg(1.0), "ridge_5d_f2_v1"),
        (
            "enet",
            CombineConfig {
                linear: Some(LinearTrainParams {
                    method: LinearMethod::Regularized,
                    loss: LinearLoss::Squared,
                    l1_ratio: 0.5,
                    ..Default::default()
                }),
                ..Default::default()
            },
            "enet_5d_f2_v1",
        ),
        (
            "huber",
            CombineConfig {
                linear: Some(LinearTrainParams {
                    method: LinearMethod::Regularized,
                    loss: LinearLoss::Huber,
                    ..Default::default()
                }),
                ..Default::default()
            },
            "huber_5d_f2_v1",
        ),
        (
            "icir",
            CombineConfig {
                valid_window: 0,
                linear: Some(LinearTrainParams {
                    method: LinearMethod::IcIrLinear,
                    ..Default::default()
                }),
                ..Default::default()
            },
            "icir_5d_f2_v1",
        ),
        (
            "eqrank",
            CombineConfig {
                linear: Some(LinearTrainParams {
                    method: LinearMethod::EqualRank,
                    ..Default::default()
                }),
                ..Default::default()
            },
            "eqrank_f2_v1",
        ),
        (
            "wzscore",
            CombineConfig {
                linear: Some(LinearTrainParams {
                    method: LinearMethod::WinsorZscore,
                    ..Default::default()
                }),
                ..Default::default()
            },
            "wzscore_f2_v1",
        ),
    ];

    for (idx, (label, cfg, expected)) in cases.iter().enumerate() {
        let run = create_run(None, cfg);
        let done = complete_run(run.id, &format!("combo_auto_{label}"), cfg, (idx + 1) as u8);
        assert_eq!(done.result_factor_name.as_deref(), Some(*expected));
    }

    // Reserve ridge_5d_f2_v2 via an active queued run; unnamed ridge must skip to v3.
    let ridge_v2_cfg = ridge_cfg(2.0);
    let reserved = create_run(Some("ridge_5d_f2_v2"), &ridge_v2_cfg);
    let ridge_v3_cfg = ridge_cfg(3.0);
    let unnamed_ridge = create_run(None, &ridge_v3_cfg);
    let done_v3 = complete_run(unnamed_ridge.id, "combo_auto_ridge_v3", &ridge_v3_cfg, 10);
    assert_eq!(
        done_v3.result_factor_name.as_deref(),
        Some("ridge_5d_f2_v3")
    );

    // Completing the explicitly named run preserves target_name.
    let done_v2 = complete_run(reserved.id, "combo_auto_ridge_v2", &ridge_v2_cfg, 11);
    assert_eq!(
        done_v2.result_factor_name.as_deref(),
        Some("ridge_5d_f2_v2")
    );
}

#[test]
fn v1_v3_v5_rolling_factor_sets_segment_models_locks_and_v29_to_v30_migration() {
    // 1. Explicit v29 -> v30 schema migration preserves study & renames context_factors_json -> extra_factors_json.
    let mig_dir = Fixture::empty_dir();
    std::fs::create_dir_all(&mig_dir).unwrap();
    let db_path = mig_dir.join("factors.db");
    let mut legacy_conn = Connection::open(&db_path).unwrap();
    legacy_conn
        .pragma_update(None, "foreign_keys", true)
        .unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut legacy_conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut legacy_conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(
        &mut legacy_conn,
        "factor",
        &FACTOR_MIGRATIONS[..29],
        |tx, m| {
            if m.version == 18 {
                crate::store::convergence::converge_factor_tasks_in(tx, false)?;
            } else if m.version == 20 {
                crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
            } else if m.version == 21 {
                crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
            } else if m.version == 23 {
                crate::store::migrate_v23::apply(tx)?;
            }
            Ok::<_, FactorServiceError>(())
        },
    )
    .unwrap();
    let stamp = "2025-01-01T00:00:00Z";
    legacy_conn
        .execute(
            "INSERT INTO studies(market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,is_default,created_at,updated_at)
             VALUES('cn_a','1d',0.0,'legacy','desc','all-stock','000300.SH',60,'none','open',1,?1,?1)",
            [stamp],
        )
        .unwrap();
    let legacy_study_id = legacy_conn.last_insert_rowid();
    legacy_conn
        .execute(
            "INSERT INTO study_segments(study_id,seq,name,start_date,end_date) VALUES(?1,1,'S1','2020-01-02','2023-12-29')",
            [legacy_study_id],
        )
        .unwrap();
    legacy_conn
        .execute(
            "INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES(?1,'factor_screening',1)",
            [legacy_study_id],
        )
        .unwrap();
    legacy_conn
        .execute(
            "INSERT INTO factors(market,name,expr_toml,expr_hash,kind,source,is_composite,created_at,updated_at)
             VALUES('cn_a','leg_m','','h_leg','lgbm','manual',1,?1,?1)",
            [stamp],
        )
        .unwrap();
    let legacy_fid = legacy_conn.last_insert_rowid();
    legacy_conn
        .execute(
            "INSERT INTO factor_combine_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,combine_config_json,input_factors_json,context_factors_json,model_artifacts_json,model_blob_sha256,folds_json,feature_importance_json,oos_predicted_cells)
             VALUES(?1,'all-stock','000300.SH',60,'2020-01-02','2023-12-29','{}','[]','[{\"id\":99,\"name\":\"ctx\",\"expr_hash\":\"hc\",\"warmup_days\":0,\"expr_toml\":\"x\"}]','[]',?2,'[]','[]',0)",
            rusqlite::params![legacy_fid, "a".repeat(64)],
        )
        .unwrap();
    drop(legacy_conn);

    let mig_store = FactorService::open_pool_default(mig_dir.join("factors.db")).unwrap();
    let conn = Connection::open(mig_store.path()).unwrap();
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    let leg_study = mig_store
        .resolve_study(Some(&legacy_study_id.to_string()))
        .unwrap();
    assert!(!leg_study.ignore_discovery_watermark);
    assert_eq!(
        leg_study.holdout_policy,
        HoldoutCombinePolicy::FrozenLastFold
    );
    let renamed: String = conn
        .query_row(
            "SELECT extra_factors_json FROM factor_combine_specs WHERE factor_id=?1",
            [legacy_fid],
            |r| r.get(0),
        )
        .unwrap();
    assert!(renamed.contains("\"ctx\""));

    // 2. V1: Rolling spec validation, all-etf neutralize rejection, watermark firewall & post-unlock leak block.
    let f = Fixture::empty();
    let s = &f.store;
    let etf_study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "etf_neut",
            description: "",
            universe: "all-etf",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            set_default: false,
            segments: &[StudySegmentInput {
                name: "S1".into(),
                start_date: "2020-01-02".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
        })
        .unwrap();
    let err_etf = s.create_study_factor_set(
        Some(&etf_study.id.to_string()),
        &CreateStudyFactorSetInput {
            name: "bad-etf-neut".into(),
            description: None,
            source_kind: FactorSetSourceKind::Derived,
            source_model_id: None,
            spec: FactorSetFilterSpec {
                neutralize: Some(qsuite_factor_types::eval::NeutralizeMode::Sector),
                ..Default::default()
            },
            factor_ids: None,
            tags: vec![],
        },
    );
    assert!(matches!(err_etf, Err(FactorServiceError::InvalidInput(_))));

    let segs = [
        StudySegmentInput {
            name: "Train".into(),
            start_date: "2020-01-02".into(),
            end_date: Some("2023-12-29".into()),
        },
        StudySegmentInput {
            name: "Holdout".into(),
            start_date: "2024-01-02".into(),
            end_date: Some("2024-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut rolling_input = study_input("rolling-study", &segs, &phases);
    rolling_input.ignore_discovery_watermark = true;
    rolling_input.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = s.create_study(rolling_input).unwrap();
    assert!(study.ignore_discovery_watermark);
    assert_eq!(
        study.holdout_policy,
        HoldoutCombinePolicy::RollingContinuation
    );

    // Invalid rolling specs rejected.
    for bad_roll in [
        FactorSetRollingSpec {
            step_bars: 0,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: None,
            auto_import_global: true,
            watermark_mode: None,
        },
        FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 10,
            eval_horizon: 0,
            head_quantile: 0.1,
            max_replacements: None,
            auto_import_global: true,
            watermark_mode: None,
        },
        FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 10,
            eval_horizon: 1,
            head_quantile: 0.6,
            max_replacements: None,
            auto_import_global: true,
            watermark_mode: None,
        },
    ] {
        let err = s.create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "bad-roll".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    rolling: Some(bad_roll),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        );
        assert!(matches!(err, Err(FactorServiceError::InvalidInput(_))));
    }

    // Create global factors: f_before (before unlock, null watermark), f_after (after unlock, null watermark), f_wm (watermark 2022-06-01).
    let f_before = create(s, "f_before", "close", &[]).unwrap();
    let f_wm = create(s, "f_wm", "open", &[]).unwrap();
    let f_after = create(s, "f_after", "high", &[]).unwrap();
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factors SET discovery_end_date = NULL, created_at = '2023-01-01T00:00:00Z' WHERE id = ?1",
        [f_before.id],
    )
    .unwrap();
    db.execute(
        "UPDATE factors SET discovery_end_date = '2022-06-01', created_at = '2023-01-01T00:00:00Z' WHERE id = ?1",
        [f_wm.id],
    )
    .unwrap();
    db.execute(
        "UPDATE factors SET discovery_end_date = NULL, created_at = '2024-06-01T00:00:00Z' WHERE id = ?1",
        [f_after.id],
    )
    .unwrap();
    let spec_roll = FactorSetFilterSpec {
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    let cands_on = s
        .rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study.id,
                segment_seq: 1,
                build_segment_seq: 1,
                window_end: "2022-01-01".parse().unwrap(),
                resolved_segment_end: "2023-12-29".parse().unwrap(),
                holdout_unlocked_at: Some("2024-01-02T00:00:00Z"),
            },
            &spec_roll,
        )
        .unwrap();
    let ids_on: std::collections::BTreeSet<i64> = cands_on.iter().map(|c| c.factor_id).collect();
    assert!(ids_on.contains(&f_before.id));
    assert!(ids_on.contains(&f_wm.id));
    assert!(!ids_on.contains(&f_after.id)); // post-unlock leak blocked even when ignore_discovery_watermark=true!

    // With ignore_discovery_watermark=false, only watermark <= window_end passes.
    let study_off = s
        .update_study(
            &study.id.to_string(),
            UpdateStudyInput {
                ignore_discovery_watermark: Some(false),
                ..Default::default()
            },
        )
        .unwrap();
    let cands_off = s
        .rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study_off.id,
                segment_seq: 1,
                build_segment_seq: 1,
                window_end: "2022-01-01".parse().unwrap(),
                resolved_segment_end: "2023-12-29".parse().unwrap(),
                holdout_unlocked_at: Some("2024-01-02T00:00:00Z"),
            },
            &spec_roll,
        )
        .unwrap();
    assert!(cands_off.is_empty());
    let cands_off2 = s
        .rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study_off.id,
                segment_seq: 1,
                build_segment_seq: 1,
                window_end: "2022-06-01".parse().unwrap(),
                resolved_segment_end: "2023-12-29".parse().unwrap(),
                holdout_unlocked_at: Some("2024-01-02T00:00:00Z"),
            },
            &spec_roll,
        )
        .unwrap();
    assert_eq!(
        cands_off2.iter().map(|c| c.factor_id).collect::<Vec<_>>(),
        vec![f_wm.id]
    );

    // complete_rolling_factor_set_build & append_rolling_factor_set_slices + immutability + auto-attach.
    let created_set = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "roll-set".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: spec_roll,
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let task_id = created_set.set.build_task_id.unwrap();
    let set_id = created_set.set.id;
    let plan = s.prepare_factor_set_build(task_id).unwrap();
    db.execute(
        "UPDATE tasks SET status='running', state_version=state_version+1 WHERE task_id=?1",
        [task_id],
    )
    .unwrap();
    let s0 = FactorSetSliceRecord {
        set_id,
        segment_seq: 1,
        slice_seq: 0,
        window_start: "2020-01-02".into(),
        window_end: "2020-06-01".into(),
        effective_date: "2020-06-03".into(),
        eval_config_hash: "h0".into(),
        factor_ids: vec![f_before.id, f_wm.id],
        field_group_counts: std::collections::BTreeMap::new(),
        quota_shortfalls: Vec::new(),
        replaced_count: 0,
        jaccard_prev: None,
        created_at: String::new(),
    };
    assert!(
        s.complete_rolling_factor_set_build(
            task_id,
            plan.run_epoch,
            study.id,
            1,
            set_id,
            std::slice::from_ref(&s0),
            Some("h0"),
        )
        .unwrap()
    );

    // 4. Additional rolling_slice_candidates branches (parent_set_id & auto_import=false)
    //    and validated_extra_and_column_configs error paths (while seg 1 is active).
    let manual_parent = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "parent-manual".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f_wm.id, f_before.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    let spec_parent = FactorSetFilterSpec {
        parent_set_id: Some(manual_parent.id),
        exclude_ids: vec![f_before.id],
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: Some(1),
            auto_import_global: true,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    let parent_cands = s
        .rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study.id,
                segment_seq: 1,
                build_segment_seq: 1,
                window_end: "2022-06-01".parse().unwrap(),
                resolved_segment_end: "2023-12-29".parse().unwrap(),
                holdout_unlocked_at: None,
            },
            &spec_parent,
        )
        .unwrap();
    assert_eq!(
        parent_cands.iter().map(|c| c.factor_id).collect::<Vec<_>>(),
        vec![f_wm.id]
    );
    let spec_local = FactorSetFilterSpec {
        rolling: Some(FactorSetRollingSpec {
            step_bars: 5,
            window_bars: 20,
            eval_horizon: 1,
            head_quantile: 0.1,
            max_replacements: None,
            auto_import_global: false,
            watermark_mode: None,
        }),
        ..Default::default()
    };
    let local_cands = s
        .rolling_slice_candidates(
            &RollingSliceScope {
                study_id: study.id,
                segment_seq: 1,
                build_segment_seq: 1,
                window_end: "2022-06-01".parse().unwrap(),
                resolved_segment_end: "2023-12-29".parse().unwrap(),
                holdout_unlocked_at: Some("2024-01-02T00:00:00Z"),
            },
            &spec_local,
        )
        .unwrap();
    assert!(local_cands.iter().any(|c| c.factor_id == f_wm.id));

    // validated_extra_and_column_configs error paths on rolling & static combine runs.
    db.execute(
        "UPDATE tasks SET status='completed', state_version=state_version+1 WHERE task_id=?1",
        [task_id],
    )
    .unwrap();
    let mut cfg_pos_mono = qsuite_factor_types::combine::CombineConfig::default();
    cfg_pos_mono.lgbm.monotone_constraints = Some(vec![1, 0]);
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_pos_mono".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: Some(set_id),
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_pos_mono,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cfg_bad_extra = qsuite_factor_types::combine::CombineConfig {
        extra_factor_ids: Some(vec![999_999]),
        ..Default::default()
    };
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_extra".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_bad_extra,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cfg_bad_ts = qsuite_factor_types::combine::CombineConfig {
        ts_zscore_factor_ids: Some(vec![999_999]),
        ..Default::default()
    };
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_ts".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_bad_ts,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cfg_bad_mono_dir = qsuite_factor_types::combine::CombineConfig {
        monotone_by_factor: Some(std::collections::BTreeMap::from([(f_wm.id, 2)])),
        ..Default::default()
    };
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_mono_dir".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_bad_mono_dir,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cfg_bad_mono_static = qsuite_factor_types::combine::CombineConfig {
        monotone_by_factor: Some(std::collections::BTreeMap::from([(999_999, 1)])),
        ..Default::default()
    };
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_mono_static".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: None,
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_bad_mono_static,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cfg_bad_mono_roll = qsuite_factor_types::combine::CombineConfig {
        monotone_by_factor: Some(std::collections::BTreeMap::from([(999_999, 1)])),
        ..Default::default()
    };
    assert!(matches!(
        s.create_study_combine_run(
            Some(&study.id.to_string()),
            &CreateStudyCombineRunInput {
                target_name: Some("bad_mono_roll".into()),
                description: None,
                base_factor_id: None,
                factor_set_id: Some(set_id),
                input_factor_ids: Some(vec![f_before.id, f_wm.id]),
                combine_config: cfg_bad_mono_roll,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        s.create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "bad-roll-maxrep".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    rolling: Some(FactorSetRollingSpec {
                        step_bars: 5,
                        window_bars: 0,
                        eval_horizon: 1,
                        head_quantile: 0.1,
                        max_replacements: Some(0),
                        auto_import_global: true,
                        watermark_mode: None,
                    }),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        ),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Rolling set rejects secondary_set_id / combine_op and parent_set_id + auto_import_global=true.
    for bad_spec in [
        FactorSetFilterSpec {
            secondary_set_id: Some(manual_parent.id),
            rolling: Some(FactorSetRollingSpec {
                step_bars: 5,
                window_bars: 20,
                eval_horizon: 1,
                head_quantile: 0.1,
                max_replacements: None,
                auto_import_global: true,
                watermark_mode: None,
            }),
            ..Default::default()
        },
        FactorSetFilterSpec {
            parent_set_id: Some(manual_parent.id),
            rolling: Some(FactorSetRollingSpec {
                step_bars: 5,
                window_bars: 20,
                eval_horizon: 1,
                head_quantile: 0.1,
                max_replacements: None,
                auto_import_global: true,
                watermark_mode: None,
            }),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            s.create_study_factor_set(
                Some(&study.id.to_string()),
                &CreateStudyFactorSetInput {
                    name: "bad-roll-combo".into(),
                    description: None,
                    source_kind: FactorSetSourceKind::Derived,
                    source_model_id: None,
                    spec: bad_spec,
                    factor_ids: None,
                    tags: vec![],
                },
            ),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }

    // Reject writing seg 2 slices before advancing to seg 2.
    assert!(matches!(
        s.append_rolling_factor_set_slices(
            study.id,
            set_id,
            2,
            &[FactorSetSliceRecord {
                segment_seq: 2,
                slice_seq: 1,
                ..s0.clone()
            }],
        ),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));

    // Advance study to segment 2 before appending segment 2 slices and saving segment 2 models.
    s.advance_study(&study.id.to_string()).unwrap();

    // Reject overwriting prior slice_seq.
    let bad_append = s.append_rolling_factor_set_slices(
        study.id,
        set_id,
        2,
        &[FactorSetSliceRecord {
            segment_seq: 2,
            slice_seq: 0,
            ..s0
        }],
    );
    assert!(matches!(
        bad_append,
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Append new segment slice attaching f_after to study_factors as evaluated/seeded.
    let s1 = FactorSetSliceRecord {
        set_id,
        segment_seq: 2,
        slice_seq: 1,
        window_start: "2023-06-01".into(),
        window_end: "2023-12-28".into(),
        effective_date: "2024-01-02".into(),
        eval_config_hash: "h1".into(),
        factor_ids: vec![f_wm.id, f_after.id],
        field_group_counts: std::collections::BTreeMap::new(),
        quota_shortfalls: Vec::new(),
        replaced_count: 1,
        jaccard_prev: Some(1.0 / 3.0),
        created_at: String::new(),
    };
    let all_slices = s
        .append_rolling_factor_set_slices(study.id, set_id, 2, &[s1])
        .unwrap();
    assert_eq!(all_slices.len(), 2);
    assert!(s.has_slices_recorded_for_segment(set_id, 2).unwrap());
    let detail = s
        .get_study_factor_set(Some(&study.id.to_string()), set_id)
        .unwrap();
    assert_eq!(detail.slices.len(), 2);
    assert_eq!(detail.set.slice_count, 2);
    let listed = s.list_study_factor_sets(study.id).unwrap();
    let listed_roll = listed.iter().find(|r| r.id == set_id).unwrap();
    assert_eq!(listed_roll.slice_count, 2);
    let wm_item = detail
        .items
        .iter()
        .find(|i| i.factor_id == f_wm.id)
        .unwrap();
    assert_eq!((wm_item.active_slices, wm_item.total_slices), (2, 2));
    let before_item = detail
        .items
        .iter()
        .find(|i| i.factor_id == f_before.id)
        .unwrap();
    assert_eq!(
        (before_item.active_slices, before_item.total_slices),
        (1, 2)
    );

    // Insert window-specific evals for h0 and h1; omit h1 eval for dropped f_before.
    for (eval_id, fid, hash, start_d, end_d, ir) in [
        (9101, f_before.id, "h0", "2020-01-02", "2020-06-01", 1.25),
        (9102, f_wm.id, "h0", "2020-01-02", "2020-06-01", 2.10),
        (9103, f_wm.id, "h1", "2023-06-01", "2023-12-28", 1.85),
        (9104, f_after.id, "h1", "2023-06-01", "2023-12-28", 2.50),
    ] {
        db.execute(
            "INSERT INTO factor_evals(id,factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
             VALUES(?1,?2,?3,'cn_a','1d',0.0,?5,?4,?5,100,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,?6,0,0,0.5,10,100,0,0,0,0,'{}','2025-01-01T00:00:00Z')",
            rusqlite::params![eval_id, fid, hash, start_d, end_d, ir],
        )
        .unwrap();
    }

    let sd0 = s
        .get_study_factor_set_slice(Some(&study.id.to_string()), set_id, 0)
        .unwrap();
    assert_eq!(sd0.slice.slice_seq, 0);
    assert_eq!(sd0.prev_slice_seq, None);
    assert!(sd0.added_ids.is_empty());
    assert!(sd0.dropped_ids.is_empty());
    assert!(sd0.dropped_items.is_empty());
    assert_eq!(
        sd0.items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
        vec![f_before.id, f_wm.id]
    );
    assert_eq!(sd0.items[0].ir, Some(1.25));
    assert_eq!(sd0.items[1].ir, Some(2.10));
    assert_eq!(
        (sd0.items[0].active_slices, sd0.items[0].total_slices),
        (1, 2)
    );

    let sd1 = s
        .get_study_factor_set_slice(Some(&study.id.to_string()), set_id, 1)
        .unwrap();
    assert_eq!(sd1.slice.slice_seq, 1);
    assert_eq!(sd1.prev_slice_seq, Some(0));
    assert_eq!(sd1.added_ids, vec![f_after.id]);
    assert_eq!(sd1.dropped_ids, vec![f_before.id]);
    assert_eq!(
        sd1.items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
        vec![f_wm.id, f_after.id]
    );
    assert_eq!(sd1.items[0].ir, Some(1.85));
    assert_eq!(sd1.items[1].ir, Some(2.50));
    assert_eq!(sd1.dropped_items.len(), 1);
    assert_eq!(sd1.dropped_items[0].factor_id, f_before.id);
    assert_eq!(sd1.dropped_items[0].ir, None);
    assert_eq!(
        (
            sd1.dropped_items[0].active_slices,
            sd1.dropped_items[0].total_slices
        ),
        (1, 2)
    );

    assert!(matches!(
        s.get_study_factor_set_slice(Some(&study.id.to_string()), set_id + 999, 0),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        s.get_study_factor_set_slice(Some(&study.id.to_string()), set_id, 99),
        Err(FactorServiceError::NotFound(_))
    ));

    // FactorSortField::{NetTop5Excess5d, NetTop5Excess10d} sorting with custom annualization.
    let mut sort_items = vec![
        FactorSetItemSummary {
            research: qsuite_factor_types::eval::ResearchMetrics {
                top5_ann_excess_5d: Some(0.20),
                top5_one_sided_turnover_5d: Some(0.9),
                top5_ann_excess_10d: Some(0.10),
                top5_one_sided_turnover_10d: Some(0.1),
                ..Default::default()
            },
            margin_bps: None,
            factor_id: 1,
            name: None,
            description: None,
            field_groups: Vec::new(),
            ir: None,
            fitness: None,
            rank_ic_mean: None,
            rank_ic_ir: None,
            ann_excess_return: None,
            two_sided_turnover: None,
            rank_autocorr_1d: None,
            positive_year_ratio: None,
            folded_count: 0,
            has_fingerprint: false,
            active_slices: 0,
            total_slices: 0,
        },
        FactorSetItemSummary {
            research: qsuite_factor_types::eval::ResearchMetrics {
                top5_ann_excess_5d: Some(0.15),
                top5_one_sided_turnover_5d: Some(0.05),
                top5_ann_excess_10d: Some(0.30),
                top5_one_sided_turnover_10d: Some(0.9),
                ..Default::default()
            },
            margin_bps: None,
            factor_id: 2,
            name: None,
            description: None,
            field_groups: Vec::new(),
            ir: None,
            fitness: None,
            rank_ic_mean: None,
            rank_ic_ir: None,
            ann_excess_return: None,
            two_sided_turnover: None,
            rank_autocorr_1d: None,
            positive_year_ratio: None,
            folded_count: 0,
            has_fingerprint: false,
            active_slices: 0,
            total_slices: 0,
        },
    ];
    sort_factor_set_items_with_ann(
        &mut sort_items,
        FactorSetPriority::NetTop5Excess5d,
        30.0,
        365.0,
        5,
    );
    assert_eq!(sort_items[0].factor_id, 2);
    sort_factor_set_items_with_ann(
        &mut sort_items,
        FactorSetPriority::NetTop5Excess10d,
        30.0,
        365.0,
        10,
    );
    assert_eq!(sort_items[0].factor_id, 2);

    // 3. V3: Segment combine model persistence, CAS GC protection, and holdout_policy lock.
    let seg_sha = "c".repeat(64);
    let rec = SegmentCombineModelRecord {
        factor_id: f_before.id,
        study_id: study.id,
        segment_seq: 2,
        input_factors: vec![],
        extra_factors: vec![],
        model_blob_sha256: seg_sha.clone(),
        folds: vec![],
        oos_predicted_cells: 42,
        created_at: String::new(),
    };
    s.save_segment_combine_model(&rec).unwrap();
    let got = s
        .get_segment_combine_model(f_before.id, study.id, 2)
        .unwrap()
        .unwrap();
    assert_eq!(got.model_blob_sha256, seg_sha);
    assert_eq!(got.oos_predicted_cells, 42);
    assert!(
        s.latest_segment_combine_model_up_to(f_before.id, study.id, 1)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        s.latest_segment_combine_model_up_to(f_before.id, study.id, 3)
            .unwrap()
            .unwrap()
            .segment_seq,
        2
    );
    assert!(active_model_blob_hashes_in(&db).unwrap().contains(&seg_sha));
    assert!(
        s.factor_combine_train_segment_seq(study.id, f_before.id)
            .unwrap()
            .is_none()
    );
    let lock_err = s.update_study(
        &study.id.to_string(),
        UpdateStudyInput {
            holdout_policy: Some(HoldoutCombinePolicy::FrozenLastFold),
            ..Default::default()
        },
    );
    assert!(matches!(
        lock_err,
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    sort_factor_set_items_with_ann(
        &mut sort_items,
        FactorSetPriority::CustomNetHeadExcess,
        30.0,
        365.0,
        5,
    );
    assert_eq!(sort_items.len(), 2);
    let cfg_empty_ts = qsuite_factor_types::combine::CombineConfig {
        ts_zscore_factor_ids: Some(vec![]),
        ..Default::default()
    };
    assert!(resolve_ts_zscore_col_indices(&[], &[], &cfg_empty_ts).is_empty());

    // ignore_discovery_watermark & holdout_policy locked once in HoldoutAudit phase (already on seg 2).
    assert!(matches!(
        s.update_study(
            &study.id.to_string(),
            UpdateStudyInput {
                ignore_discovery_watermark: Some(true),
                ..Default::default()
            },
        ),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn incumbent_hygiene_checks_all_six_bounds_fail_closed_and_ignores_return_gates() {
    let base = FactorSetItemSummary {
        research: ResearchMetrics {
            coverage: Some(0.8),
            tie_ratio: Some(0.1),
            top5_ir_5d: Some(0.5),
            top5_ann_excess_5d: Some(0.01),
            top5_one_sided_turnover_5d: Some(0.2),
            rank_ic_ir_5d: Some(0.01),
            ..Default::default()
        },
        margin_bps: None,
        factor_id: 1,
        name: None,
        description: None,
        field_groups: Vec::new(),
        ir: Some(0.1),
        fitness: Some(0.1),
        rank_ic_mean: Some(0.001),
        rank_ic_ir: Some(0.01),
        ann_excess_return: Some(0.01),
        two_sided_turnover: Some(0.5),
        rank_autocorr_1d: Some(0.6),
        positive_year_ratio: Some(0.2),
        folded_count: 0,
        has_fingerprint: false,
        active_slices: 0,
        total_slices: 0,
    };
    let spec = FactorSetFilterSpec {
        research: ResearchFilter {
            min_coverage: Some(0.7),
            max_tie_ratio: Some(0.2),
            min_top5_ir_5d: Some(2.35),
            min_rank_ic_ir_5d: Some(0.25),
            min_corr_size: Some(-0.1),
            max_corr_size: Some(0.2),
            max_abs_corr_size: Some(0.2),
            min_corr_liq: Some(-0.3),
            max_abs_corr_liq: Some(0.4),
            max_abs_corr_vol: Some(0.45),
            ..Default::default()
        },
        min_net_top5_excess_5d: Some(0.10),
        min_ir: Some(2.0),
        min_fitness: Some(2.0),
        min_abs_rank_ic: Some(0.05),
        min_positive_year_ratio: Some(0.7),
        min_two_sided_turnover: Some(0.2),
        max_two_sided_turnover: Some(0.8),
        min_autocorr: Some(0.3),
        max_autocorr: Some(0.9),
        ..Default::default()
    };
    let mut base = base;
    base.research.corr_size = Some(0.05);
    base.research.corr_liq = Some(-0.15);
    base.research.corr_vol = Some(-0.2);
    // Passes all 6 hygiene bounds + style exposure bounds even though every return/IR gate fails.
    assert!(passes_factor_set_incumbent_hygiene(&base, &spec));
    assert!(!passes_factor_set_scalar(&base, &spec));
    // Unconfigured bounds pass even when metrics are missing.
    let empty_item = FactorSetItemSummary {
        research: ResearchMetrics::default(),
        two_sided_turnover: None,
        rank_autocorr_1d: None,
        ..base.clone()
    };
    assert!(passes_factor_set_incumbent_hygiene(
        &empty_item,
        &FactorSetFilterSpec::default()
    ));

    // Each hygiene & style bound rejects out-of-range, None, and NaN values, while accepting exact boundary.
    type Mutator = fn(&mut FactorSetItemSummary, Option<f64>);
    let cases: [(&str, f64, f64, Mutator); 9] = [
        ("min_coverage", 0.7, 0.69, |i, v| i.research.coverage = v),
        ("max_tie_ratio", 0.2, 0.21, |i, v| i.research.tie_ratio = v),
        ("min_two_sided_turnover", 0.2, 0.19, |i, v| {
            i.two_sided_turnover = v
        }),
        ("max_two_sided_turnover", 0.8, 0.81, |i, v| {
            i.two_sided_turnover = v
        }),
        ("min_autocorr", 0.3, 0.29, |i, v| i.rank_autocorr_1d = v),
        ("max_autocorr", 0.9, 0.91, |i, v| i.rank_autocorr_1d = v),
        ("corr_size", -0.1, -0.11, |i, v| i.research.corr_size = v),
        ("corr_liq", -0.3, -0.31, |i, v| i.research.corr_liq = v),
        ("corr_vol", -0.45, 0.46, |i, v| i.research.corr_vol = v),
    ];
    for (name, boundary, bad, set) in cases {
        let mut at_boundary = base.clone();
        set(&mut at_boundary, Some(boundary));
        assert!(
            passes_factor_set_incumbent_hygiene(&at_boundary, &spec),
            "{name} boundary"
        );
        for val in [Some(bad), None, Some(f64::NAN)] {
            let mut item = base.clone();
            set(&mut item, val);
            assert!(
                !passes_factor_set_incumbent_hygiene(&item, &spec),
                "{name} rejected {val:?}"
            );
        }
    }
}

#[test]
fn research_filter_corr_liq_and_corr_vol_validate_and_screen() {
    let f = Fixture::new();
    let s = &f.store;
    let a = create_accepted(s, "liq_a", "close");
    let b = create_accepted(s, "liq_b", "open");
    let c = create_accepted(s, "liq_c", "high");
    let d = create_accepted(s, "liq_d", "low");
    for (fac, liq, vol) in [
        (&a, Some(-0.2), Some(-0.3)),
        (&b, Some(-0.5), Some(0.1)),
        (&c, Some(0.1), Some(0.6)),
        (&d, None, Some(0.1)),
    ] {
        let mut r = report(fac, "stocks");
        r.research = Some(ResearchMetrics {
            corr_liq: liq,
            corr_vol: vol,
            coverage: Some(0.9),
            ..Default::default()
        });
        s.save_factor_eval(&fac.id.to_string(), &r).unwrap();
    }
    let spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "include_ids": [],
        "min_corr_liq": -0.30,
        "max_corr_liq": 0.20,
        "max_abs_corr_vol": 0.45
    }))
    .unwrap();
    let preview = s.preview_study_factor_set(None, &spec).unwrap();
    assert_eq!(
        preview
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![a.id]
    );
    let page = s
        .list_factors_page(&ListFactorsQuery {
            research: spec.research.clone(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].factor.id, a.id);

    // Invalid bounds across corr_liq and corr_vol.
    for bad in [
        ResearchFilter {
            min_corr_liq: Some(-1.1),
            ..Default::default()
        },
        ResearchFilter {
            max_corr_liq: Some(1.1),
            ..Default::default()
        },
        ResearchFilter {
            max_abs_corr_liq: Some(-0.1),
            ..Default::default()
        },
        ResearchFilter {
            min_corr_liq: Some(0.3),
            max_corr_liq: Some(0.1),
            ..Default::default()
        },
        ResearchFilter {
            min_corr_liq: Some(0.5),
            max_abs_corr_liq: Some(0.2),
            ..Default::default()
        },
        ResearchFilter {
            max_corr_liq: Some(-0.5),
            max_abs_corr_liq: Some(0.2),
            ..Default::default()
        },
        ResearchFilter {
            min_corr_vol: Some(f64::NAN),
            ..Default::default()
        },
        ResearchFilter {
            max_corr_vol: Some(f64::INFINITY),
            ..Default::default()
        },
        ResearchFilter {
            max_abs_corr_vol: Some(1.2),
            ..Default::default()
        },
        ResearchFilter {
            min_corr_vol: Some(0.4),
            max_abs_corr_vol: Some(0.3),
            ..Default::default()
        },
        ResearchFilter {
            max_corr_vol: Some(-0.4),
            max_abs_corr_vol: Some(0.3),
            ..Default::default()
        },
    ] {
        assert!(bad.validate().is_err(), "expected invalid: {bad:?}");
    }
}

#[test]
fn v33_to_v34_gru_segment_models_crud_gc_lock_and_source_spec() {
    let dir = Fixture::empty_dir();
    let _guard = DirGuard(dir.clone());
    std::fs::create_dir_all(&dir).unwrap();
    let db_path = dir.join("factors.db");
    let mut conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..33], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        } else if m.version == 31 {
            crate::store::migrate_v31::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    assert_eq!(factor_version(&conn), 33);
    drop(conn);

    let s = FactorService::open_pool_default(&db_path).unwrap();
    let check_conn = rusqlite::Connection::open(&db_path).unwrap();
    assert_eq!(factor_version(&check_conn), CURRENT_DB_VERSION);
    drop(check_conn);
    let study = s
        .create_study(study_input(
            "gru_seg_v34",
            &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2024-12-31".into()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: "2025-01-02".into(),
                    end_date: Some("2026-12-18".into()),
                },
            ],
            &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::HoldoutAudit, 2),
            ],
        ))
        .unwrap();
    let base_sha = "1".repeat(64);
    let cont_sha = "2".repeat(64);
    let gru_cfg =
        serde_json::to_string(&qsuite_factor_types::gru::GruTrainConfig::default()).unwrap();
    let extra_snap = GruExtraFactorSnapshot {
        id: Some(901),
        name: "ext_a".into(),
        expr_hash: "h901".into(),
        expr_toml: "[steps]\noutput = 'close'".into(),
        warmup_days: 0,
    };
    let gru_fid = 500_i64;
    s.write_tx(|tx| -> Result<(), FactorServiceError> {
            tx.execute(
                "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                 VALUES(?1, 'cn_a', 'pv_gru', 'gru', NULL, 'gru_hash_500', NULL, NULL, 'gru', '2024-01-01', '2024-01-01')",
                [gru_fid],
            )?;
            tx.execute(
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                 VALUES(?1, 'all-stock', '000300.SH', 0, '2020-01-02', '2024-08-30', ?2, '[]', ?3, '[]', 100, NULL)",
                rusqlite::params![gru_fid, gru_cfg, base_sha],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'accepted', 'seeded', '2024-01-01', '2024-01-01')",
                rusqlite::params![study.id, gru_fid],
            )?;
            Ok(())
        })
        .unwrap();
    // FrozenLastFold loads base spec even on segment 2.
    match s
        .get_factor_source_spec_for_study_segment(gru_fid, study.id, 2)
        .unwrap()
    {
        qsuite_factor_types::FactorSourceSpec::Gru {
            model_blob_sha256, ..
        } => assert_eq!(model_blob_sha256.as_str(), base_sha),
        _ => panic!("expected Gru source"),
    }
    // Switch to RollingContinuation before holdout_audit.
    s.update_study(
        &study.id.to_string(),
        UpdateStudyInput {
            holdout_policy: Some(HoldoutCombinePolicy::RollingContinuation),
            ..Default::default()
        },
    )
    .unwrap();
    // Standalone PV GRU without a Seg 1 eval resolves train_seg=1 from train_end_date (2024-08-30 <= 2024-12-31).
    assert_eq!(
        s.factor_gru_train_segment_seq(study.id, gru_fid).unwrap(),
        Some(1)
    );
    // Segment 1 still loads base spec; Segment 2 returns Conflict when continuation is missing.
    match s
        .get_factor_source_spec_for_study_segment(gru_fid, study.id, 1)
        .unwrap()
    {
        qsuite_factor_types::FactorSourceSpec::Gru {
            model_blob_sha256, ..
        } => assert_eq!(model_blob_sha256.as_str(), base_sha),
        _ => panic!("expected Gru source"),
    }
    assert!(matches!(
        s.get_factor_source_spec_for_study_segment(gru_fid, study.id, 2),
        Err(FactorServiceError::Conflict(_))
    ));
    // Advance to segment 2 before saving segment 2 continuation model.
    s.advance_study(&study.id.to_string()).unwrap();
    // Save continuation record -> GC protects cont_sha, source spec loads cont_sha + extra_factors, and holdout_policy is locked.
    let rec = SegmentGruModelRecord {
        factor_id: gru_fid,
        study_id: study.id,
        segment_seq: 2,
        extra_factors: vec![extra_snap.clone()],
        model_blob_sha256: cont_sha.clone(),
        folds: vec![],
        oos_predicted_cells: 42,
        created_at: String::new(),
    };
    s.save_segment_gru_model(&rec).unwrap();
    let loaded = s
        .get_segment_gru_model(gru_fid, study.id, 2)
        .unwrap()
        .unwrap();
    assert_eq!(loaded.model_blob_sha256, cont_sha);
    assert_eq!(loaded.extra_factors.len(), 1);
    assert!(
        s.latest_segment_gru_model_up_to(gru_fid, study.id, 2)
            .unwrap()
            .is_some()
    );
    assert!(s.active_model_blob_hashes().unwrap().contains(&cont_sha));
    match s
        .list_factor_source_specs_for_study_segment(&[gru_fid], study.id, 2)
        .unwrap()
        .get(&gru_fid)
        .unwrap()
    {
        qsuite_factor_types::FactorSourceSpec::Gru {
            model_blob_sha256,
            extra_factors,
            ..
        } => {
            assert_eq!(model_blob_sha256.as_str(), cont_sha);
            assert_eq!(extra_factors.len(), 1);
        }
        _ => panic!("expected Gru source"),
    }
    // Even if a study_segment_eval exists only on segment 2, train_seg stays 1!
    s.write_tx(|tx| -> Result<(), FactorServiceError> {
        tx.execute(
            "INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
             VALUES(?1,'eh2','2026-12-18','2025-01-02','2025-06-01',10,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,5,'{}',10,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2025-06-02')",
            [gru_fid],
        )?;
        let eval_id = tx.last_insert_rowid();
        tx.execute(
            "INSERT INTO study_segment_evals(study_id, factor_id, segment_seq, eval_id) VALUES(?1, ?2, 2, ?3)",
            rusqlite::params![study.id, gru_fid, eval_id],
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        s.factor_gru_train_segment_seq(study.id, gru_fid).unwrap(),
        Some(1)
    );
    // Cover fallback via study_segment_evals excluding factor_gru_segment_models when train_end_date is empty.
    s.write_tx(|tx| -> Result<(), FactorServiceError> {
        tx.execute(
            "UPDATE factor_gru_specs SET train_end_date = '' WHERE factor_id = ?1",
            [gru_fid],
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        s.factor_gru_train_segment_seq(study.id, gru_fid).unwrap(),
        None
    );
    // Cover from_run branch via accepted gru_mining_attempts.
    s.write_tx(|tx| -> Result<(), FactorServiceError> {
        tx.execute(
            "INSERT INTO tasks(task_id, kind, title, priority, status, created_at, enqueued_at, updated_at)
             VALUES(9001, 'gru', 'g', 10, 'completed', '2024-01-01', '2024-01-01', '2024-01-01')",
            [],
        )?;
        tx.execute(
            "INSERT INTO gru_mining_runs(task_id, study_id, segment_seq, config_hash, config_toml, trials_total, total_accepted)
             VALUES(9001, ?1, 1, 'cfg_h', '', 1, 1)",
            [study.id],
        )?;
        tx.execute(
            "INSERT INTO gru_mining_attempts(run_id, trial_index, factor_id, spec_hash, candidate_json, outcome, diagnostic_json, elapsed_ms, created_at)
             VALUES(9001, 0, ?1, 'sp_h', '{}', 'accepted', '{}', 1, '2024-01-01')",
            [gru_fid],
        )?;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        s.factor_gru_train_segment_seq(study.id, gru_fid).unwrap(),
        Some(1)
    );
    assert!(matches!(
        s.update_study(
            &study.id.to_string(),
            UpdateStudyInput {
                holdout_policy: Some(HoldoutCombinePolicy::FrozenLastFold),
                ..Default::default()
            },
        ),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

impl FactorService {
    fn test_create_factor(
        &self,
        input: CreateFactorInput<'_>,
    ) -> std::result::Result<FactorRecord, FactorServiceError> {
        let study_id = self.resolve_study(None)?.id;
        self.test_create_factor_in_study(study_id, input)
    }

    fn test_create_factor_in_study(
        &self,
        study_id: i64,
        input: CreateFactorInput<'_>,
    ) -> std::result::Result<FactorRecord, FactorServiceError> {
        let study = self.resolve_study(Some(&study_id.to_string()))?;
        let market = study
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
        let checked = qsuite_factor::compile_expr(market, input.expr_toml)
            .map_err(FactorServiceError::Factor)?;
        let parent_ids: Vec<i64> = input
            .parents
            .iter()
            .map(|p| self.resolve_factor_id(market, p))
            .collect::<std::result::Result<_, FactorServiceError>>()?;
        let (origin, on_dup, sf_origin) = match input.source {
            FactorSource::Manual | FactorSource::Combine => (
                FactorCreateOrigin::Manual { watermark: None },
                DuplicatePolicy::RejectExisting,
                StudyFactorOrigin::Manual,
            ),
            FactorSource::Llm | FactorSource::Gp | FactorSource::Gru => {
                let mined_source = match input.source {
                    FactorSource::Gp => MinedFactorSource::Gp,
                    FactorSource::Gru => MinedFactorSource::Gru,
                    _ => MinedFactorSource::Llm,
                };
                let arena_id = self
                    .list_mining_arenas(&ListMiningArenasQuery {
                        market: Some(market.as_str().to_owned()),
                        ..Default::default()
                    })?
                    .items
                    .into_iter()
                    .next()
                    .map(|r| r.arena.id)
                    .unwrap_or_else(|| {
                        self.create_mining_arena(CreateMiningArenaInput {
                            market: market.as_str(),
                            bar_interval: "1d",
                            fee_bps: 0.0,
                            name: &format!("test_arena_{}", market.as_str()),
                            description: "",
                            universe: if market == qsuite_core::MarketDomain::Crypto {
                                "BTCUSDT-PERP.BINANCE"
                            } else {
                                "all-stock"
                            },
                            benchmark: if market == qsuite_core::MarketDomain::Crypto {
                                "BTCUSDT-PERP.BINANCE"
                            } else {
                                "000300.SH"
                            },
                            min_list_days: 0,
                            neutralize: if market == qsuite_core::MarketDomain::Crypto {
                                "none"
                            } else {
                                "sector"
                            },
                            exec_price: "open",
                            start_date: "2020-01-01",
                            end_date: "2024-01-01",
                            ..Default::default()
                        })
                        .unwrap()
                        .id
                    });
                (
                    FactorCreateOrigin::Mined {
                        source: mined_source,
                        source_model: input.source_model,
                        arena_id,
                    },
                    DuplicatePolicy::ReuseOriented,
                    StudyFactorOrigin::Mined,
                )
            }
        };
        let factor = match self.create_factor(CreateFactorCmd {
            market,
            name: input.name,
            description: input.description,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &parent_ids,
            },
            origin,
            on_duplicate: on_dup,
        })? {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        };
        match self.attach_factor_to_study(study_id, factor.id, sf_origin) {
            Ok(rec) => Ok(rec),
            Err(FactorServiceError::Conflict(_)) => Err(FactorServiceError::DuplicateFactor {
                existing_id: factor.id,
                equivalence: qsuite_factor::ExprEquivalence::Exact,
            }),
            Err(e) => Err(e),
        }
    }

    fn test_create_global_factor(
        &self,
        market: &str,
        input: CreateFactorInput<'_>,
        mining_arena_id: Option<i64>,
        stamp_watermark: bool,
    ) -> std::result::Result<FactorRecord, FactorServiceError> {
        let market_domain = market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
        let checked = qsuite_factor::compile_expr(market_domain, input.expr_toml)
            .map_err(FactorServiceError::Factor)?;
        let parent_ids: Vec<i64> = input
            .parents
            .iter()
            .map(|p| self.resolve_factor_id(market_domain, p))
            .collect::<std::result::Result<_, FactorServiceError>>()?;
        let (origin, on_dup) = match (input.source, mining_arena_id) {
            (FactorSource::Llm, Some(arena_id)) => (
                FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: input.source_model,
                    arena_id,
                },
                DuplicatePolicy::ReuseOriented,
            ),
            (FactorSource::Gp, Some(arena_id)) => (
                FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Gp,
                    source_model: input.source_model,
                    arena_id,
                },
                DuplicatePolicy::ReuseOriented,
            ),
            (FactorSource::Manual, Some(arena_id)) if stamp_watermark => {
                let end = self
                    .get_mining_arena(&arena_id.to_string())?
                    .arena
                    .end_date
                    .parse::<qsuite_core::TradeDate>()
                    .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
                (
                    FactorCreateOrigin::Manual {
                        watermark: Some(end),
                    },
                    DuplicatePolicy::RejectExisting,
                )
            }
            _ => (
                FactorCreateOrigin::Manual { watermark: None },
                DuplicatePolicy::RejectExisting,
            ),
        };
        match self.create_factor(CreateFactorCmd {
            market: market_domain,
            name: input.name,
            description: input.description,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &parent_ids,
            },
            origin,
            on_duplicate: on_dup,
        })? {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => Ok(factor),
        }
    }
}

#[test]
fn v30_to_v31_migration_lossless_backfill() {
    let mut conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    qsuite_storage::tasks::migrate_task_schema(&mut conn).unwrap();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", &FACTOR_MIGRATIONS[..17]).unwrap();
    qsuite_storage::sqlite::migrate_with(&mut conn, "factor", &FACTOR_MIGRATIONS[..30], |tx, m| {
        if m.version == 18 {
            crate::store::convergence::converge_factor_tasks_in(tx, false)?;
        } else if m.version == 20 {
            crate::store::upgrade_v20::upgrade_factor_v20_in(tx)?;
        } else if m.version == 21 {
            crate::store::upgrade_v21::upgrade_factor_v21_in(tx)?;
        } else if m.version == 23 {
            crate::store::migrate_v23::apply(tx)?;
        }
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    conn.execute_batch(
        "INSERT INTO mining_ranges(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES(1,'cn_a','1d',0.0,'r30','','all-stock','000300.SH',60,'sector','open','2020-01-01','2024-12-31','active','2026-01-01','2026-01-01');
         INSERT INTO studies(id,market,name,description,universe,benchmark,min_list_days,neutralize,exec_price,current_segment_seq,status,created_at,updated_at)
         VALUES(1,'cn_a','s30','','all-stock','000300.SH',60,'sector','open',1,'active','2026-01-01','2026-01-01');
         INSERT INTO study_factor_sets(id,study_id,name,description,source_kind,spec_json,created_at,updated_at)
         VALUES(1,1,'fs1','','manual','{}','2026-01-01','2026-01-01');
         INSERT INTO factors(id,market,name,kind,expr_toml,expr_hash,source,is_composite,created_at,updated_at) VALUES
           (1,'cn_a','expr_ok','expr','[steps]
output=''close - open''','eh_ok','manual',0,'2026-01-01','2026-01-01'),
           (2,'cn_a','expr_bad','expr','not valid toml [[[','eh_bad','manual',0,'2026-01-01','2026-01-01'),
           (3,'cn_a','m_lgbm','lgbm','','eh_lgbm','manual',1,'2026-01-01','2026-01-01'),
           (4,'cn_a','m_lin','linear','','eh_lin','manual',1,'2026-01-01','2026-01-01'),
           (5,'cn_a','gru_study','gru','','eh_gru_s','manual',1,'2026-01-01','2026-01-01'),
           (6,'cn_a','gru_range','gru','','eh_gru_r','gru',1,'2026-01-01','2026-01-01');
         INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells,factor_set_id) VALUES
           (5,'all-stock','000300.SH',60,'2020-01-01','2024-12-31','{}','[]','aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa','[]',10,1),
           (6,'all-stock','000300.SH',60,'2020-01-01','2024-12-31','{}','[]','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','[]',10,NULL);
         INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
         VALUES
           (10,1,'h1','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01'),
           (11,2,'h2','2024-12-31','2020-01-01','2024-12-31',10,'all-stock','000300.SH',60,'sector','open',0.08,0,1.0,1,'{}',10,0,0,0,0,0,0,0.5,5,10,0,0,0,0,'{}','2026-01-01');
         INSERT INTO mining_range_factors(range_id,factor_id,eval_id,status,origin,added_at,updated_at) VALUES
           (1,1,10,'accepted','llm','2026-01-01','2026-01-01'),
           (1,2,11,'accepted','manual','2026-01-01','2026-01-01');",
    )
    .unwrap();

    migrate_factor_schema(&mut conn).unwrap();
    assert_fk(&conn);

    // is_composite dropped, expr_candidates created.
    assert!(
        !conn
            .prepare("SELECT 1 FROM pragma_table_info('factors') WHERE name='is_composite'")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert!(
        conn.prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='expr_candidates'")
            .unwrap()
            .exists([])
            .unwrap()
    );

    // source='combine' backfilled & expr_toml nullable.
    let rows: Vec<(i64, String, Option<String>, Option<String>)> = conn
        .prepare("SELECT id, source, expr_toml, oriented_canonical_hash FROM factors ORDER BY id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rows[0].1, "manual");
    assert!(rows[0].2.is_some());
    let expected = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        "[steps]\noutput='close - open'",
    )
    .unwrap();
    assert_eq!(
        rows[0].3.as_deref(),
        Some(expected.oriented_canonical_hash.as_str())
    );
    assert_eq!(rows[1].1, "manual");
    assert_eq!(rows[1].3.as_deref(), Some("eh_bad"));
    assert_eq!(
        (
            rows[2].1.as_str(),
            rows[2].2.as_deref(),
            rows[2].3.as_deref()
        ),
        ("combine", None, None)
    );
    assert_eq!(
        (
            rows[3].1.as_str(),
            rows[3].2.as_deref(),
            rows[3].3.as_deref()
        ),
        ("combine", None, None)
    );
    assert_eq!(
        (
            rows[4].1.as_str(),
            rows[4].2.as_deref(),
            rows[4].3.as_deref()
        ),
        ("combine", None, None)
    );
    assert_eq!(
        (
            rows[5].1.as_str(),
            rows[5].2.as_deref(),
            rows[5].3.as_deref()
        ),
        ("gru", None, None)
    );

    // factor_expr_analysis backfilled for valid expr factor.
    let has_analysis: bool = conn
        .prepare(
            "SELECT 1 FROM factor_expr_analysis WHERE expr_hash='eh_ok' AND analysis_version=?1",
        )
        .unwrap()
        .exists([EXPR_ANALYSIS_VERSION])
        .unwrap();
    assert!(has_analysis);

    // manual range membership removed while factors & factor_evals preserved.
    let rf_ids: Vec<i64> = conn
        .prepare("SELECT factor_id FROM mining_arena_factors ORDER BY factor_id")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rf_ids, vec![1]);
    let eval_count: i64 = conn
        .query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))
        .unwrap();
    assert_eq!(eval_count, 2);
}

#[test]
fn register_create_factor_directed_dedup_and_sign_coexistence() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let c_pos = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'close - open'",
    )
    .unwrap();
    let c_oriented = qsuite_factor::compile_expr(
        m,
        "[steps]
output = '-(open - close)'",
    )
    .unwrap();
    let c_neg = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'open - close'",
    )
    .unwrap();

    // Seed candidate before promotion.
    let cand_id = s
        .save_expr_candidate(SaveExprCandidateCmd {
            market: m,
            checked: &c_oriented,
            source: "llm",
            source_model: Some("test-model"),
            hypothesis: Some("intraday"),
            generated_end_date: Some("2023-12-31".parse().unwrap()),
        })
        .unwrap();

    let created_pos = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: Some("pos_f"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_pos,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created, got {other:?}"),
    };

    let registry = s.registry();
    assert!(registry.stored_equivalent_expr(&c_pos).unwrap().is_none());
    assert!(registry.stored_equivalent_expr(&c_neg).unwrap().is_none());
    let stored = registry
        .stored_equivalent_expr(&c_oriented)
        .unwrap()
        .unwrap();
    assert_eq!(stored.expr_toml, c_pos.expr_toml);
    assert_eq!(stored.expr_hash, c_pos.expr_hash);
    assert_ne!(stored.expr_hash, c_oriented.expr_hash);

    // Exact match rejected on RejectExisting.
    assert!(matches!(
        s.create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr { checked: &c_pos, parents: &[] },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::DuplicateFactor { existing_id, equivalence: qsuite_factor::ExprEquivalence::Exact }) if existing_id == created_pos.id
    ));

    // OrientedAlgebraic match reused on ReuseOriented, and candidate promoted_factor_id backfilled.
    let reused = s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_oriented,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    assert!(matches!(
        reused,
        CreateFactorOutcome::ReusedExisting { factor, matched_by: qsuite_factor::ExprEquivalence::OrientedAlgebraic } if factor.id == created_pos.id
    ));
    let promoted: Option<i64> = Connection::open(s.path())
        .unwrap()
        .query_row(
            "SELECT promoted_factor_id FROM expr_candidates WHERE id=?1",
            [cand_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(promoted, Some(created_pos.id));

    // Sign-flipped `-F` coexists independently with `F`.
    assert!(s.check_expr_presence(m, &c_neg).unwrap().is_none());
    let created_neg = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: Some("neg_f"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_neg,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created for -F, got {other:?}"),
    };
    assert_ne!(created_neg.id, created_pos.id);

    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factors SET expr_hash = 'corrupt' WHERE id = ?1",
        [created_pos.id],
    )
    .unwrap();
    assert!(matches!(
        registry.stored_equivalent_expr(&c_oriented),
        Err(FactorServiceError::Storage(_))
    ));

    // A self-consistent exact hash must still agree with the oriented index.
    let other = qsuite_factor::compile_expr(m, "[steps]\noutput = 'high'").unwrap();
    db.execute(
        "UPDATE factors SET expr_toml = ?1, expr_hash = ?2 WHERE id = ?3",
        rusqlite::params![other.expr_toml, other.expr_hash, created_pos.id],
    )
    .unwrap();
    assert!(matches!(
        registry.stored_equivalent_expr(&c_oriented),
        Err(FactorServiceError::Storage(_))
    ));
}

#[test]
fn register_watermark_scheme_b_and_parent_propagation() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let r_early = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "r_early",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2022-12-31",
            ..Default::default()
        })
        .unwrap();
    let r_late = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "r_late",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();

    // 1) Manual NULL stays NULL on Mined reuse.
    let c_null = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'close'",
    )
    .unwrap();
    let f_null = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: Some("manual_null"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_null,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        _ => unreachable!(),
    };
    assert!(f_null.discovery_end_date.is_none());
    let f_null_reused = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_null,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: r_early.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        _ => unreachable!(),
    };
    assert!(f_null_reused.discovery_end_date.is_none());

    // 2) Manual explicit watermark tightens on earlier Mined reuse (Scheme B).
    let c_wm = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'open'",
    )
    .unwrap();
    let f_wm = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: Some("manual_wm"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_wm,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2024-06-30".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        _ => unreachable!(),
    };
    assert_eq!(f_wm.discovery_end_date.as_deref(), Some("2024-06-30"));
    let f_wm_reused = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_wm,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gp,
                source_model: None,
                arena_id: r_early.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        _ => unreachable!(),
    };
    assert_eq!(
        f_wm_reused.discovery_end_date.as_deref(),
        Some("2022-12-31")
    );

    // 3) Parent propagation: Manual inherits max(watermark, w_parent); Mined rejects late parent.
    let c_late = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'high'",
    )
    .unwrap();
    let f_late = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_late,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: r_late.id,
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        _ => unreachable!(),
    };
    let c_child = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'low'",
    )
    .unwrap();
    assert!(
        s.create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_child,
                parents: &[f_late.id]
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gp,
                source_model: None,
                arena_id: r_early.id,
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .is_err()
    );
    let f_child = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_child,
                parents: &[f_late.id],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        _ => unreachable!(),
    };
    assert_eq!(f_child.discovery_end_date.as_deref(), Some("2024-12-31"));

    // 4) Status update never lowers watermark.
    let mut ev_early = report(&f_late, "all-stock");
    ev_early.config.start_date = "2020-01-02".parse().unwrap();
    ev_early.config.end_date = "2022-12-30".parse().unwrap();
    ev_early.config.data_latest_date = "2022-12-30".parse().unwrap();
    ev_early.config.neutralize = NeutralizeMode::Sector;
    let (_, eval_id) = s
        .save_factor_eval_in_arena(r_early.id, &f_late.id.to_string(), &ev_early)
        .unwrap();
    s.write_tx(|tx| {
        FactorService::upsert_mining_arena_factor_in(
            tx,
            r_early.id,
            f_late.id,
            eval_id,
            MiningArenaFactorStatus::Rejected,
            None,
            MiningArenaFactorOrigin::Llm,
        )
    })
    .unwrap();
    s.update_mining_arena_factor_status(
        &r_early.id.to_string(),
        &f_late.id.to_string(),
        MiningArenaFactorStatus::Accepted,
        None,
    )
    .unwrap();
    assert_eq!(
        s.get_global_factor(&f_late.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-12-31")
    );
}

#[test]
fn expr_candidates_dedup_and_firewall_pagination() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let c1 = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'close - open'",
    )
    .unwrap();
    let c1_dup = qsuite_factor::compile_expr(
        m,
        "[steps]
output = '-(open - close)'",
    )
    .unwrap();
    let c2 = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'high - low'",
    )
    .unwrap();
    let c3 = qsuite_factor::compile_expr(
        m,
        "[steps]
output = 'open / close'",
    )
    .unwrap();

    let id1 = s
        .save_expr_candidate(SaveExprCandidateCmd {
            market: m,
            checked: &c1,
            source: "llm",
            source_model: Some("m1"),
            hypothesis: Some("h1"),
            generated_end_date: Some("2024-12-31".parse().unwrap()),
        })
        .unwrap();
    let id1_again = s
        .save_expr_candidate(SaveExprCandidateCmd {
            market: m,
            checked: &c1_dup,
            source: "gp",
            source_model: None,
            hypothesis: None,
            generated_end_date: Some("2022-12-31".parse().unwrap()),
        })
        .unwrap();
    assert_eq!(id1, id1_again);
    let id2 = s
        .save_expr_candidate(SaveExprCandidateCmd {
            market: m,
            checked: &c2,
            source: "llm",
            source_model: None,
            hypothesis: None,
            generated_end_date: Some("2025-12-31".parse().unwrap()),
        })
        .unwrap();
    let id3 = s
        .save_expr_candidate(SaveExprCandidateCmd {
            market: m,
            checked: &c3,
            source: "llm",
            source_model: None,
            hypothesis: None,
            generated_end_date: None,
        })
        .unwrap();

    let page1 = s
        .list_unpromoted_candidates(m, Some("2023-12-31".parse().unwrap()), None, 1)
        .unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].id, id1);
    let page2 = s
        .list_unpromoted_candidates(m, Some("2023-12-31".parse().unwrap()), Some(id1), 10)
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].id, id3); // id2 blocked by firewall

    // Promoting c1 hides it from unpromoted listing.
    s.create_factor(CreateFactorCmd {
        market: m,
        name: None,
        description: None,
        definition: FactorDefinition::Expr {
            checked: &c1,
            parents: &[],
        },
        origin: FactorCreateOrigin::Manual { watermark: None },
        on_duplicate: DuplicatePolicy::RejectExisting,
    })
    .unwrap();
    let after = s
        .list_unpromoted_candidates(m, None, None, 10)
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect::<Vec<_>>();
    assert_eq!(after, vec![id2, id3]);
}

#[test]
fn list_factors_by_ids_firewall_and_chunking() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let mut ids = Vec::with_capacity(520);
    for i in 1..=520 {
        let checked = qsuite_factor::compile_expr(
            m,
            &format!(
                "[steps]
output = 'close * {i}.0'"
            ),
        )
        .unwrap();
        let rec = match s
            .create_factor(CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual {
                    watermark: if i == 520 {
                        Some("2025-01-01".parse().unwrap())
                    } else {
                        Some("2022-01-01".parse().unwrap())
                    },
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            CreateFactorOutcome::Created { factor } => factor,
            _ => unreachable!(),
        };
        ids.push(rec.id);
    }

    let ok = s
        .list_factors_by_ids(m, &ids[..519], Some("2023-12-31".parse().unwrap()))
        .unwrap();
    assert_eq!(ok.len(), 519);
    assert!(
        s.list_factors_by_ids(m, &ids, Some("2023-12-31".parse().unwrap()))
            .is_err()
    );
    assert!(
        s.list_factors_by_ids(qsuite_core::MarketDomain::Crypto, &ids[..1], None)
            .is_err()
    );
}

#[test]
fn factor_set_filter_spec_ignores_legacy_include_composites_json() {
    let parsed: FactorSetFilterSpec =
        serde_json::from_str(r#"{"include_composites":true,"max_factors":10}"#).unwrap();
    assert_eq!(parsed.max_factors, Some(10));
    let out = serde_json::to_value(&parsed).unwrap();
    assert!(out.get("include_composites").is_none());
}

#[test]
fn save_rejected_candidate_and_check_candidates_decoupled_from_mining_attempts() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let arena = test_range(s, "rej_arena");
    let c_a = qsuite_factor::compile_expr(m, "[steps]\noutput = 'close - open'").unwrap();
    let c_neg = qsuite_factor::compile_expr(m, "[steps]\noutput = 'open - close'").unwrap();
    let c_orphan = qsuite_factor::compile_expr(m, "[steps]\noutput = 'high - low'").unwrap();
    let c_fresh = qsuite_factor::compile_expr(m, "[steps]\noutput = 'volume'").unwrap();

    // Seed an orphan mining_attempts row (NO mining_arena_rejections row).
    let run = s.create_mining_run_in_arena(arena.id, run_input()).unwrap();
    s.record_mining_attempt(CreateMiningAttemptInput {
        run_id: run.id,
        round_no: 1,
        candidate_index: 0,
        factor_id: None,
        expr_hash: Some(&c_orphan.expr_hash),
        canonical_hash: Some(&c_orphan.canonical_hash),
        hypothesis: None,
        raw_expr_toml: &c_orphan.expr_toml,
        repair_count: 0,
        outcome: MiningOutcome::QualityFailed,
        diagnostic_json: "{}",
    })
    .unwrap();

    let cid = s
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: None,
            checked: &c_a,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m1"),
            hypothesis: Some("intraday spread"),
            reason: ArenaRejectReason::QualityFailed,
            summary_json: r#"{"ir":0.1}"#,
        })
        .unwrap();
    // Idempotent save returns same candidate id.
    let cid2 = s
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: None,
            checked: &c_a,
            origin: ArenaRejectionOrigin::Gp,
            source_model: Some("stgp"),
            hypothesis: None,
            reason: ArenaRejectReason::TooCorrelated,
            summary_json: "{}",
        })
        .unwrap();
    assert_eq!(cid, cid2);

    // Directed check: matches c_a, does NOT match c_neg or orphan mining_attempts row!
    let directed = s
        .check_candidates(arena.id, &[&c_a, &c_neg, &c_orphan, &c_fresh], false)
        .unwrap();
    assert_eq!(
        directed,
        vec![
            Some(ArenaCandidateMatch::Rejected {
                candidate_id: cid,
                reason: ArenaRejectReason::QualityFailed,
            }),
            None,
            None,
            None,
        ]
    );
    // Undirected check: matches c_neg too.
    let undirected = s
        .check_candidates(arena.id, &[&c_a, &c_neg, &c_orphan], true)
        .unwrap();
    assert_eq!(
        undirected,
        vec![
            Some(ArenaCandidateMatch::Rejected {
                candidate_id: cid,
                reason: ArenaRejectReason::QualityFailed,
            }),
            Some(ArenaCandidateMatch::Rejected {
                candidate_id: cid,
                reason: ArenaRejectReason::QualityFailed,
            }),
            None,
        ]
    );
    // Bounded pagination & filter.
    let page = s
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Llm),
                reason: Some(ArenaRejectReason::QualityFailed),
                limit: 10,
                offset: 0,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].candidate_id, cid);
    assert_eq!(
        s.list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Gp),
                ..Default::default()
            },
        )
        .unwrap()
        .total,
        0
    );
}

#[test]
fn save_mined_factor_atomic_and_rejects_manual_origin() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let arena = test_range(s, "save_arena");
    let other_arena = test_range(s, "other_arena");
    let checked = qsuite_factor::compile_expr(m, "[steps]\noutput = 'close / open'").unwrap();

    // Seed an unpromoted candidate first to verify promoted_factor_id backfill.
    let cid = s
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: other_arena.id,
            job_id: None,
            checked: &checked,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m1"),
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();

    let mut ev = report(
        &FactorRecord {
            id: 0,
            kind: FactorKind::Expr,
            name: None,
            description: None,
            expr_toml: Some(checked.expr_toml.clone()),
            expr_hash: checked.expr_hash.clone(),
            canonical_hash: Some(checked.canonical_hash.clone()),
            oriented_canonical_hash: Some(checked.oriented_canonical_hash.clone()),
            field_groups: checked.field_groups.clone(),
            discovery_end_date: None,
            status: FactorStatus::Draft,
            status_note: None,
            source: FactorSource::Llm,
            source_model: None,
            parent_ids: vec![],
            created_at: String::new(),
            updated_at: String::new(),
        },
        "000300.SH",
    );
    ev.config.start_date = "2020-01-02".parse().unwrap();
    ev.config.end_date = arena.end_date.parse().unwrap();
    ev.config.data_latest_date = arena.end_date.parse().unwrap();

    // Reject Manual origin.
    assert!(
        s.save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .is_err()
    );
    // Reject mismatched arena_id.
    assert!(
        s.save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: other_arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .is_err()
    );

    let saved = s
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: Some("mined"),
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert!(!saved.reused_existing);
    assert_eq!(saved.factor.status, FactorStatus::Accepted);
    let promoted: Option<i64> = Connection::open(s.path())
        .unwrap()
        .query_row(
            "SELECT promoted_factor_id FROM expr_candidates WHERE id=?1",
            [cid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(promoted, Some(saved.factor.id));
}

#[test]
fn six_facade_handles_cover_all_domain_boundaries() {
    use qsuite_core::MarketDomain;
    let f = Fixture::new();
    let svc = &f.store;
    let market = MarketDomain::CnA;

    // 1. StudyService
    let studies = svc.studies();
    let study = studies.resolve(None).unwrap();
    assert_eq!(studies.get_detail(&study.name).unwrap().study.id, study.id);
    assert!(!studies.list_templates().unwrap().is_empty());
    assert!(studies.list(&ListStudiesQuery::default()).unwrap().total >= 1);

    // 2. FactorRegistry
    let registry = svc.registry();
    let checked = qsuite_factor::compile_expr(market, "[steps]\noutput='close'").unwrap();
    assert!(
        registry
            .check_expr_presence(market, &checked)
            .unwrap()
            .is_none()
    );
    let created = match registry
        .create_factor(CreateFactorCmd {
            market,
            name: Some("facade_close"),
            description: Some("init"),
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        CreateFactorOutcome::ReusedExisting { .. } => panic!("expected fresh factor"),
    };
    assert_eq!(
        registry.resolve_factor_id(market, "facade_close").unwrap(),
        created.id
    );
    assert!(
        registry
            .check_expr_presence(market, &checked)
            .unwrap()
            .is_some()
    );
    assert_eq!(
        registry
            .list_factors_by_ids(market, &[created.id], None)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        registry
            .list_factors(&ListFactorsQuery::default())
            .unwrap()
            .items
            .len(),
        1
    );
    let updated = registry
        .update_factor_meta(
            created.id,
            FactorMetaPatch {
                name: None,
                description: Some(Some("updated")),
            },
        )
        .unwrap();
    assert_eq!(updated.description.as_deref(), Some("updated"));
    assert_eq!(
        registry
            .get_factor_detail("facade_close")
            .unwrap()
            .factor
            .id,
        created.id
    );
    let attached = studies
        .attach_factor(study.id, created.id, StudyFactorOrigin::Manual)
        .unwrap();
    assert_eq!(attached.id, created.id);

    // 3. MiningArenaService
    let arenas = svc.arenas();
    let arena = arenas
        .create(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "facade_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    assert_eq!(arenas.get("facade_arena").unwrap().arena.id, arena.id);
    assert!(
        !arenas
            .list(&ListMiningArenasQuery::default())
            .unwrap()
            .items
            .is_empty()
    );
    let rej_checked = qsuite_factor::compile_expr(market, "[steps]\noutput='open'").unwrap();
    let rej_cid = arenas
        .save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: arena.id,
            job_id: None,
            checked: &rej_checked,
            origin: ArenaRejectionOrigin::Llm,
            source_model: Some("m1"),
            hypothesis: Some("h"),
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        })
        .unwrap();
    assert_eq!(
        arenas
            .list_rejections("facade_arena", &ArenaRejectionQuery::default())
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        arenas
            .list_rejection_hashes(arena.id, None, 100)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        registry
            .list_unpromoted_candidates(market, None, None, 100)
            .unwrap()[0]
            .id,
        rej_cid
    );
    let hits = arenas
        .check_candidates(arena.id, &[&rej_checked], false)
        .unwrap();
    assert!(matches!(
        hits[0],
        Some(ArenaCandidateMatch::Rejected { .. })
    ));

    let mut ev = report(&created, "all-stock");
    ev.expr_hash = rej_checked.expr_hash.clone();
    ev.config.start_date = "2024-01-01".parse().unwrap();
    ev.config.end_date = "2024-12-31".parse().unwrap();
    ev.config.data_latest_date = "2024-12-31".parse().unwrap();
    ev.config.neutralize = NeutralizeMode::Sector;
    let mined = arenas
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &rej_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Rejected,
            status_note: None,
        })
        .unwrap();
    svc.write_tx(|tx| {
        MiningArenaService::finalize_factor_status_in(
            tx,
            arena.id,
            mined.factor.id,
            MiningArenaFactorStatus::Accepted,
            Some("promoted"),
            Some("facade_close"), // collides with existing name -> retries as facade_close_2
        )
    })
    .unwrap();
    assert_eq!(
        arenas
            .get_factor(arena.id, &mined.factor.id.to_string())
            .unwrap()
            .name
            .as_deref(),
        Some("facade_close_2")
    );
    assert!(arenas.accepted_generation(arena.id).unwrap() >= 1);
    assert_eq!(
        arenas
            .list_factor_hashes(arena.id, None, 100)
            .unwrap()
            .len(),
        1
    );

    // 4. FactorEvalArchive
    let evals = svc.evals();
    let fp = fingerprint("facade-fp");
    evals.upsert_fingerprints(&[(created.id, &fp)]).unwrap();
    assert_eq!(
        evals
            .list_fingerprints("facade-fp", &[created.id])
            .unwrap()
            .len(),
        1
    );
    assert_eq!(evals.active_fingerprint_blob_hashes().unwrap().len(), 1);
    assert_eq!(evals.active_blob_hashes().unwrap().len(), 1);
    assert_eq!(
        evals
            .get_factor_full_detail("facade_close")
            .unwrap()
            .factor
            .id,
        created.id
    );

    // 5. FactorCurationService
    let curation = svc.curation();
    assert_eq!(
        curation
            .stats_for_market(Some(market))
            .unwrap()
            .total_expr_factors,
        2
    );
    let rec = curation
        .set_override("facade_close", Some(CurationOverride::ForceKeep))
        .unwrap();
    assert_eq!(rec.manual_override, Some(CurationOverride::ForceKeep));
    assert_eq!(
        curation
            .get_factor_curation_detail("facade_close")
            .unwrap()
            .curation
            .factor_id,
        created.id
    );
    let run = curation.start_run(CurationRunMode::Incremental).unwrap();
    assert_eq!(curation.get_run(run.id).unwrap().id, run.id);
    assert_eq!(curation.list_runs(10).unwrap().len(), 1);
    assert_eq!(curation.recover_stale_runs().unwrap(), 1);

    // 6. FactorSyncPort
    let sync = svc.sync_export();
    assert!(matches!(
        sync.get_factor_source_spec(created.id).unwrap(),
        qsuite_factor_types::FactorSourceSpec::Expr { factor_id, .. } if factor_id == created.id
    ));
    assert_eq!(
        sync.list_factor_source_specs(&[created.id, mined.factor.id])
            .unwrap()
            .len(),
        2
    );
    let _ = sync.estimate_study_seed_candidates(study.id).unwrap();
    let _ = sync.list_study_seed_runs(study.id, 10).unwrap();
}

#[test]
fn facade_registry_and_sync_port_contract() {
    let f = Fixture::new();
    let svc = &f.store;
    let market = qsuite_core::MarketDomain::CnA;
    let registry = svc.registry();
    let sync = svc.sync_export();
    let studies = svc.studies();

    let study = studies.resolve(None).unwrap();
    let checked = qsuite_factor::compile_expr(market, "[steps]\noutput='close'").unwrap();
    let created = svc
        .write_tx(|tx| {
            let outcome = FactorRegistry::create_factor_in(
                tx,
                CreateFactorCmd {
                    market,
                    name: Some("reg_base"),
                    description: Some("initial"),
                    definition: FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Manual {
                        watermark: Some("2024-06-30".parse().unwrap()),
                    },
                    on_duplicate: DuplicatePolicy::RejectExisting,
                },
            )?;
            let matched = FactorRegistry::check_expr_presence_in(tx, market, &checked)?;
            let ids = match outcome {
                CreateFactorOutcome::Created { factor } => vec![factor.id],
                CreateFactorOutcome::ReusedExisting { factor, .. } => vec![factor.id],
            };
            let listed = FactorRegistry::list_factors_by_ids_in(tx, market, &ids, None)?;
            let updated = FactorRegistry::update_factor_meta_in(
                tx,
                ids[0],
                FactorMetaPatch {
                    name: Some(Some("reg_renamed")),
                    description: Some(Some("updated desc")),
                },
            )?;
            Ok::<_, FactorServiceError>((matched, listed, updated))
        })
        .unwrap();
    assert_eq!(created.0.unwrap().factor_id, created.2.id);
    assert_eq!(created.1.len(), 1);
    assert_eq!(created.2.name.as_deref(), Some("reg_renamed"));
    assert_eq!(created.2.description.as_deref(), Some("updated desc"));

    let full = registry.get_factor_full_detail("reg_renamed").unwrap();
    assert_eq!(full.factor.id, created.2.id);
    assert_eq!(full.evals.len(), 0);

    let cand_checked = qsuite_factor::compile_expr(market, "[steps]\noutput='volume'").unwrap();
    let c1 = registry
        .save_expr_candidate(SaveExprCandidateCmd {
            market,
            checked: &cand_checked,
            source: "llm",
            source_model: Some("m1"),
            hypothesis: Some("hyp"),
            generated_end_date: Some("2024-06-30".parse().unwrap()),
        })
        .unwrap();
    let c2 = svc
        .write_tx(|tx| {
            FactorRegistry::save_expr_candidate_in(
                tx,
                SaveExprCandidateCmd {
                    market,
                    checked: &cand_checked,
                    source: "llm",
                    source_model: Some("m1"),
                    hypothesis: Some("hyp2"),
                    generated_end_date: Some("2024-03-31".parse().unwrap()),
                },
            )
        })
        .unwrap();
    assert_eq!(c1, c2);
    let unpromoted = registry
        .list_unpromoted_candidates(market, Some("2024-04-01".parse().unwrap()), None, 10)
        .unwrap();
    assert_eq!(unpromoted.len(), 1);
    assert_eq!(
        unpromoted[0].generated_end_date.as_deref(),
        Some("2024-03-31")
    );

    // Attach via StudyService and test FactorSyncPort segment & seed run helpers.
    let attached = studies
        .attach_factor(study.id, created.2.id, StudyFactorOrigin::Manual)
        .unwrap();
    assert_eq!(attached.id, created.2.id);
    let seg_spec = sync
        .get_factor_source_spec_for_study_segment(created.2.id, study.id, study.current_segment_seq)
        .unwrap();
    assert!(matches!(
        seg_spec,
        qsuite_factor_types::FactorSourceSpec::Expr { factor_id, .. } if factor_id == created.2.id
    ));
    let seed_run = sync
        .create_study_seed_run(Some(&study.id.to_string()), &StudySeedOptions::default())
        .unwrap();
    assert_eq!(
        sync.get_study_seed_run(seed_run.id).unwrap().id,
        seed_run.id
    );
    assert_eq!(sync.list_study_seed_runs(study.id, 10).unwrap().len(), 1);
}

#[test]
fn facade_arenas_and_evals_contract() {
    let f = Fixture::new();
    let svc = &f.store;
    let market = qsuite_core::MarketDomain::CnA;
    let arenas = svc.arenas();
    let evals = svc.evals();

    let (arena, resolved) = svc
        .write_tx(|tx| {
            let a = MiningArenaService::create_in(
                tx,
                CreateMiningArenaInput {
                    market: "cn_a",
                    bar_interval: "1d",
                    fee_bps: 0.0,
                    name: "fac_arena",
                    description: "d1",
                    universe: "all-stock",
                    benchmark: "000300.SH",
                    min_list_days: 60,
                    neutralize: "sector",
                    exec_price: "open",
                    start_date: "2024-01-01",
                    end_date: "2024-12-31",
                    ..Default::default()
                },
            )?;
            let r = MiningArenaService::resolve_in(tx, "fac_arena")?;
            Ok::<_, FactorServiceError>((a, r))
        })
        .unwrap();
    assert_eq!(arena.id, resolved.id);

    let updated = arenas
        .update(
            "fac_arena",
            UpdateMiningArenaInput {
                description: Some("d2"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated.arena.description, "d2");

    let (upd_id, cancelled_ids) = svc
        .write_tx(|tx| {
            MiningArenaService::update_in(
                tx,
                "fac_arena",
                UpdateMiningArenaInput {
                    description: Some("d3"),
                    ..Default::default()
                },
            )
        })
        .unwrap();
    assert_eq!(upd_id, arena.id);
    assert!(cancelled_ids.is_empty());

    let checked = qsuite_factor::compile_expr(market, "[steps]\noutput='high'").unwrap();
    let rej_checked = qsuite_factor::compile_expr(market, "[steps]\noutput='low'").unwrap();
    let dummy_rec = svc
        .registry()
        .create_factor(CreateFactorCmd {
            market,
            name: Some("eval_dummy"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &qsuite_factor::compile_expr(market, "[steps]\noutput='vwap'").unwrap(),
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let dummy_id = match dummy_rec {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let mut ev = report(
        &svc.registry()
            .get_factor_full_detail("eval_dummy")
            .unwrap()
            .factor,
        "all-stock",
    );
    ev.expr_hash = checked.expr_hash.clone();
    ev.config.start_date = "2024-01-01".parse().unwrap();
    ev.config.end_date = "2024-12-31".parse().unwrap();
    ev.config.data_latest_date = "2024-12-31".parse().unwrap();
    ev.config.neutralize = NeutralizeMode::Sector;

    let (mined, rej_id, matches_in, got_in, gen_in, acc_in, updated_st) = svc
        .write_tx(|tx| {
            let m = MiningArenaService::save_mined_factor_in(
                tx,
                SaveMinedFactorCmd {
                    arena_id: arena.id,
                    job_id: None,
                    factor: CreateFactorCmd {
                        market,
                        name: Some("mined_fac"),
                        description: None,
                        definition: FactorDefinition::Expr {
                            checked: &checked,
                            parents: &[],
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Gp,
                            source_model: None,
                            arena_id: arena.id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: EvalReportPayload::CrossSectional(&ev),
                    fingerprint: None,
                    status: MiningArenaFactorStatus::Rejected,
                    status_note: Some("init"),
                },
            )?;
            let r_id = MiningArenaService::save_rejected_candidate_in(
                tx,
                SaveArenaRejectionCmd {
                    arena_id: arena.id,
                    job_id: None,
                    checked: &rej_checked,
                    origin: ArenaRejectionOrigin::Gp,
                    source_model: None,
                    hypothesis: None,
                    reason: ArenaRejectReason::QualityFailed,
                    summary_json: "{}",
                },
            )?;
            let hits = MiningArenaService::check_candidates_in(tx, arena.id, &[&checked], false)?;
            let got = MiningArenaService::get_factor_in(tx, arena.id, &m.factor.id.to_string())?;
            let st = MiningArenaService::update_factor_status_in(
                tx,
                arena.id,
                m.factor.id,
                MiningArenaFactorStatus::Accepted,
                Some("ok"),
                Some("mined_fac_acc"),
            )?;
            let g = MiningArenaService::accepted_generation_in(tx, arena.id)?;
            let a = MiningArenaService::is_factor_accepted_in(tx, arena.id, m.factor.id)?;
            Ok::<_, FactorServiceError>((m, r_id, hits, got, g, a, st))
        })
        .unwrap();
    assert!(rej_id > 0);
    assert!(matches!(
        matches_in[0],
        Some(ArenaCandidateMatch::InArena { factor_id, .. }) if factor_id == mined.factor.id
    ));
    assert_eq!(got_in.id, mined.factor.id);
    assert_eq!(updated_st.name.as_deref(), Some("mined_fac_acc"));
    assert!(gen_in >= 1);
    assert!(acc_in);

    arenas
        .update_factor_status(
            "fac_arena",
            &mined.factor.id.to_string(),
            MiningArenaFactorStatus::Accepted,
            Some("reaffirmed"),
        )
        .unwrap();
    let page = arenas
        .list_factors("fac_arena", &ListMiningArenaFactorsQuery::default())
        .unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].factor_id, mined.factor.id);

    // FactorEvalArchive compressed + raw fingerprint write paths and detail helpers.
    let fp = fingerprint("fac-fp-1");
    let expected_sha =
        FactorService::prepare_fingerprint_blob_in(&f.dir.join("fp_src"), &fp).unwrap();
    let blob_bytes = std::fs::read(
        qsuite_storage::blobs::blob_path(&f.dir.join("fp_src"), &expected_sha).unwrap(),
    )
    .unwrap();
    let compressed = qsuite_factor_types::eval::CompressedFingerprint {
        fp_config_hash: fp.fp_config_hash,
        data_latest_date: fp.data_latest_date,
        start_date: fp.start_date,
        end_date: fp.end_date,
        universe: fp.universe,
        neutralize: fp.neutralize,
        sample_days: fp.sample_days,
        security_count: fp.security_count,
        coverage_ratio: fp.coverage_ratio,
        expanded_len: fp.data.len(),
        blob_sha256: qsuite_factor_types::BlobSha256::new(expected_sha.clone()).unwrap(),
        blob_bytes,
    };
    let stored_sha = evals
        .prepare_verified_zlib_blob(&compressed.blob_bytes, &expected_sha)
        .unwrap();
    assert_eq!(stored_sha, expected_sha);
    evals
        .upsert_compressed_fingerprints(&[(mined.factor.id, &compressed)])
        .unwrap();
    svc.write_tx(|tx| {
        FactorEvalArchive::write_compressed_fingerprints_in(
            tx,
            &[(dummy_id, &compressed, &stored_sha)],
        )?;
        let raw_fp = PreparedRawFingerprint {
            factor_id: dummy_id,
            fp_config_hash: "fac-fp-raw",
            data_latest_date: "2024-12-31",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            universe: "all-stock",
            neutralize: "sector",
            sample_days: compressed.sample_days,
            security_count: compressed.security_count,
            coverage_ratio: compressed.coverage_ratio,
            blob_sha256: &stored_sha,
        };
        FactorEvalArchive::write_prepared_raw_fingerprints_in(tx, &[raw_fp])
    })
    .unwrap();
    let meta = arenas
        .list_accepted_fingerprints(
            arena.id,
            "fac-fp-1",
            (compressed.sample_days, compressed.security_count),
            0,
            10,
        )
        .unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0].factor_id, mined.factor.id);
    assert_eq!(
        evals.get_factor_detail("eval_dummy").unwrap().factor.id,
        dummy_id
    );
}

#[test]
fn facade_curation_and_studies_contract() {
    let f = Fixture::new();
    let svc = &f.store;
    let market = qsuite_core::MarketDomain::CnA;
    let curation = svc.curation();
    let studies = svc.studies();

    let s_list = studies.list_templates().unwrap();
    assert!(!s_list.is_empty());
    let segs = vec![
        StudySegmentInput {
            name: "s1".into(),
            start_date: "2024-01-01".into(),
            end_date: Some("2024-06-30".into()),
        },
        StudySegmentInput {
            name: "s2".into(),
            start_date: "2024-07-01".into(),
            end_date: None,
        },
    ];
    let phases = vec![
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorScreening,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorCombine,
            segment_seq: 2,
        },
    ];
    let st = studies
        .create(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "fac_study",
            description: "d1",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &segs,
            phases: &phases,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    assert_eq!(
        studies
            .resolve_for_market(Some("fac_study"), Some("cn_a"))
            .unwrap()
            .id,
        st.id
    );
    assert_eq!(studies.get_detail("fac_study").unwrap().study.id, st.id);
    assert!(
        studies
            .list(&ListStudiesQuery::default())
            .unwrap()
            .items
            .iter()
            .any(|i| i.study.id == st.id)
    );
    assert!(
        studies
            .list_page(&ListStudiesQuery::default())
            .unwrap()
            .total
            >= 2
    );
    let updated_st = studies
        .update(
            "fac_study",
            UpdateStudyInput {
                description: Some("d2"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(updated_st.description, "d2");
    assert_eq!(studies.set_default("fac_study").unwrap().id, st.id);

    let checked = qsuite_factor::compile_expr(market, "[steps]\noutput='close'").unwrap();
    let fid = match svc
        .registry()
        .create_factor(CreateFactorCmd {
            market,
            name: Some("cur_fac"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    svc.write_tx(|tx| StudyService::attach_factor_in(tx, st.id, fid, StudyFactorOrigin::Manual))
        .unwrap();
    assert_eq!(
        studies
            .list_factors(&ListFactorsQuery {
                study_id: Some(st.id),
                ..Default::default()
            })
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        studies
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(st.id),
                ..Default::default()
            })
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        studies
            .get_factor_detail(Some(st.id), "cur_fac")
            .unwrap()
            .factor
            .id,
        fid
    );
    let advanced = studies.advance("fac_study").unwrap();
    assert_eq!(advanced.current_segment_seq, 2);

    // FactorCurationService lifecycle
    assert_eq!(curation.stats().unwrap().total_expr_factors, 1);
    let owned = curation
        .start_owned_run(market, CurationRunMode::Incremental, None)
        .unwrap();
    assert_eq!(owned.status, CurationRunStatus::Running);
    svc.write_tx(|tx| {
        let n = FactorCurationService::fail_running_runs_in(tx, "restart test")?;
        assert_eq!(n, 1);
        Ok::<_, FactorServiceError>(())
    })
    .unwrap();
    let r2 = curation.start_run(CurationRunMode::Incremental).unwrap();
    curation.fail_run(r2.id, "manual fail").unwrap();
    assert_eq!(
        curation.get_run(r2.id).unwrap().status,
        CurationRunStatus::Failed
    );
    let r3 = curation.start_run(CurationRunMode::Incremental).unwrap();
    svc.write_tx(|tx| FactorCurationService::fail_run_in(tx, r3.id, "tx fail"))
        .unwrap();
    assert_eq!(
        curation.get_run(r3.id).unwrap().status,
        CurationRunStatus::Failed
    );
    let task_run = svc
        .write_tx(|tx| {
            let tid = qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Curation,
                "cur",
                None,
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            tx.execute("INSERT INTO curation_tasks(task_id) VALUES (?1)", [tid])?;
            FactorCurationService::start_run_for_task_in(
                tx,
                tid,
                market,
                CurationRunMode::FullRebuild,
            )
        })
        .unwrap();
    assert_eq!(task_run.status, CurationRunStatus::Running);
    curation.fail_run(task_run.id, "done").unwrap();
    let _ = curation
        .set_override("cur_fac", Some(CurationOverride::ForceKeep))
        .unwrap();
    assert_eq!(
        curation
            .get_factor_curation("cur_fac")
            .unwrap()
            .unwrap()
            .manual_override,
        Some(CurationOverride::ForceKeep)
    );
    svc.write_tx(|tx| FactorCurationService::reset_in(tx, Some(market)))
        .unwrap();
    curation.reset_for_full_rebuild().unwrap();
    assert_eq!(
        curation
            .get_factor_curation("cur_fac")
            .unwrap()
            .unwrap()
            .manual_override,
        Some(CurationOverride::ForceKeep)
    );
    let session = curation.research_session(true).unwrap();
    assert!(matches!(
        session.sync_study(st.id),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn register_and_arena_validation_error_paths() {
    let f = Fixture::new();
    let svc = &f.store;
    let cn = qsuite_core::MarketDomain::CnA;
    let crypto = qsuite_core::MarketDomain::Crypto;
    let checked_cn = qsuite_factor::compile_expr(cn, "[steps]\noutput='close'").unwrap();
    let checked_crypto = qsuite_factor::compile_expr(crypto, "[steps]\noutput='close'").unwrap();

    // check_expr_presence market mismatch
    assert!(matches!(
        svc.check_expr_presence(crypto, &checked_cn),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // list_factors_by_ids empty / missing / wrong market / watermark bound
    assert!(svc.list_factors_by_ids(cn, &[], None).unwrap().is_empty());
    assert!(matches!(
        svc.list_factors_by_ids(cn, &[99999], None),
        Err(FactorServiceError::NotFound(_))
    ));
    let cn_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "err_cn_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-06-30",
            ..Default::default()
        })
        .unwrap();
    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "err_crypto_arena",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-06-30",
            ..Default::default()
        })
        .unwrap();

    // create_factor origin & market mismatch errors
    let bad_manual_mkt = svc.create_factor(CreateFactorCmd {
        market: crypto,
        name: None,
        description: None,
        definition: FactorDefinition::Expr {
            checked: &checked_cn,
            parents: &[],
        },
        origin: FactorCreateOrigin::Manual { watermark: None },
        on_duplicate: DuplicatePolicy::RejectExisting,
    });
    assert!(matches!(
        bad_manual_mkt,
        Err(FactorServiceError::InvalidInput(_))
    ));
    let bad_expr_gru = svc.create_factor(CreateFactorCmd {
        market: cn,
        name: None,
        description: None,
        definition: FactorDefinition::Expr {
            checked: &checked_cn,
            parents: &[],
        },
        origin: FactorCreateOrigin::Mined {
            source: MinedFactorSource::Gru,
            source_model: None,
            arena_id: cn_arena.id,
        },
        on_duplicate: DuplicatePolicy::ReuseOriented,
    });
    assert!(matches!(
        bad_expr_gru,
        Err(FactorServiceError::InvalidInput(_))
    ));
    let bad_mined_arena_mkt = svc.create_factor(CreateFactorCmd {
        market: cn,
        name: None,
        description: None,
        definition: FactorDefinition::Expr {
            checked: &checked_cn,
            parents: &[],
        },
        origin: FactorCreateOrigin::Mined {
            source: MinedFactorSource::Llm,
            source_model: None,
            arena_id: crypto_arena.id,
        },
        on_duplicate: DuplicatePolicy::ReuseOriented,
    });
    assert!(matches!(
        bad_mined_arena_mkt,
        Err(FactorServiceError::InvalidInput(_))
    ));
    let bad_parent_missing = svc.create_factor(CreateFactorCmd {
        market: cn,
        name: None,
        description: None,
        definition: FactorDefinition::Expr {
            checked: &checked_cn,
            parents: &[99999],
        },
        origin: FactorCreateOrigin::Manual { watermark: None },
        on_duplicate: DuplicatePolicy::RejectExisting,
    });
    assert!(matches!(
        bad_parent_missing,
        Err(FactorServiceError::NotFound(_))
    ));

    // Create valid CN factor with late watermark -> reject cross-market parent & arena bound & study bound.
    let late_id = match svc
        .create_factor(CreateFactorCmd {
            market: cn,
            name: Some("late_wm"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked_cn,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: Some("2025-12-31".parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    assert!(matches!(
        svc.list_factors_by_ids(crypto, &[late_id], None),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.list_factors_by_ids(cn, &[late_id], Some("2024-12-31".parse().unwrap())),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let other_cn = qsuite_factor::compile_expr(cn, "[steps]\noutput='open'").unwrap();
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: cn,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &other_cn,
                parents: &[late_id],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: cn_arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: crypto,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked_crypto,
                parents: &[late_id],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Candidate validation errors + unpromoted limit guards.
    assert!(matches!(
        svc.save_expr_candidate(SaveExprCandidateCmd {
            market: crypto,
            checked: &checked_cn,
            source: "llm",
            source_model: None,
            hypothesis: None,
            generated_end_date: None,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.save_expr_candidate(SaveExprCandidateCmd {
            market: cn,
            checked: &checked_cn,
            source: "invalid",
            source_model: None,
            hypothesis: None,
            generated_end_date: None,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.list_unpromoted_candidates(cn, None, None, 0),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.list_unpromoted_candidates(cn, None, None, 10000),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.save_rejected_candidate(SaveArenaRejectionCmd {
            arena_id: cn_arena.id,
            job_id: None,
            checked: &checked_crypto,
            origin: ArenaRejectionOrigin::Llm,
            source_model: None,
            hypothesis: None,
            reason: ArenaRejectReason::QualityFailed,
            summary_json: "{}",
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));

    // Study attach guards: already attached & unregistered factor status update.
    let study = svc.resolve_study(None).unwrap();
    svc.attach_factor_to_study(study.id, late_id, StudyFactorOrigin::Manual)
        .unwrap();
    assert!(matches!(
        svc.attach_factor_to_study(study.id, late_id, StudyFactorOrigin::Manual),
        Err(FactorServiceError::Conflict(_))
    ));
    assert!(matches!(
        svc.update_mining_arena_factor_status(
            "err_cn_arena",
            &late_id.to_string(),
            MiningArenaFactorStatus::Accepted,
            None,
        ),
        Err(FactorServiceError::NotFound(_))
    ));
    assert_eq!(
        svc.get_factor_in_arena(cn_arena.id, &late_id.to_string())
            .unwrap()
            .id,
        late_id
    );
    assert!(matches!(
        svc.list_factor_source_specs(&[99999]),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(svc.list_factor_source_specs(&[]).unwrap().is_empty());

    // Archive arena cancels queued jobs referencing it.
    let job_tid = svc
        .write_tx(|tx| {
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS jobs(
                task_id INTEGER PRIMARY KEY,
                mining_arena_id INTEGER,
                pricing_model TEXT,
                currency TEXT,
                max_cost_per_factor TEXT,
                window_secs INTEGER,
                total_cost TEXT,
                created_at TEXT,
                updated_at TEXT
            );",
        )?;
        let tid = qsuite_storage::tasks::TaskStore::create_task_in(
            tx,
            qsuite_storage::tasks::TaskKind::Mining,
            "m",
            None,
            qsuite_storage::tasks::TaskPriority::Normal,
            None,
            "2026-01-01T00:00:00Z",
        )?;
        tx.execute(
            "INSERT INTO jobs(task_id,mining_arena_id,pricing_model,currency,max_cost_per_factor,window_secs,total_cost,created_at,updated_at)
             VALUES(?1,?2,'m','CNY','10',60,'0','2026-01-01','2026-01-01')",
            rusqlite::params![tid, cn_arena.id],
        )?;
        Ok::<_, FactorServiceError>(tid)
    })
    .unwrap();
    let (_, cancelled) = svc
        .write_tx(|tx| {
            FactorService::update_mining_arena_in(
                tx,
                "err_cn_arena",
                UpdateMiningArenaInput {
                    status: Some(MiningArenaStatus::Archived),
                    ..Default::default()
                },
            )
        })
        .unwrap();
    assert_eq!(cancelled, vec![job_tid]);
}

#[test]
fn lgbm_runs_gru_and_gp_seed_error_paths() {
    let f = Fixture::new();
    let svc = &f.store;
    assert!(matches!(
        svc.get_study_combine_run(99999),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        svc.cancel_study_combine_run(None, 99999),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        svc.mark_study_combine_run_running(99999),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        svc.study_single_factor_benchmark(99999, Some(1)),
        Err(FactorServiceError::StudyNotFound(_))
    ));
    assert!(matches!(
        svc.pending_lgbm_evaluations(99999, 1),
        Err(FactorServiceError::StudyNotFound(_))
    ));
    assert!(matches!(
        svc.pending_gru_evaluations(99999, 1),
        Err(FactorServiceError::StudyNotFound(_))
    ));
    assert!(matches!(
        svc.get_segment_eval_task(99999),
        Err(FactorServiceError::NotFound(_))
    ));
    assert!(matches!(
        svc.pending_accepted_single_factors(99999, 1),
        Err(FactorServiceError::StudyNotFound(_))
    ));
    assert!(matches!(
        svc.get_gru_mining_run(99999),
        Err(FactorServiceError::Storage(ref msg)) if msg.contains("no rows")
    ));
    assert!(matches!(
        svc.create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(1),
            study_id: Some(1),
            segment_seq: None,
            trials_total: 1,
            config_hash: "h",
            config_toml: "",
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));

    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp_seed_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let market = qsuite_core::MarketDomain::CnA;
    let c = qsuite_factor::compile_expr(market, "[steps]\noutput='close'").unwrap();
    let created = svc
        .registry()
        .create_factor(CreateFactorCmd {
            market,
            name: Some("seed_dummy"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gp,
                source_model: None,
                arena_id: arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    let factor = match created {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };
    let mut ev = report(&factor, "all-stock");
    ev.expr_hash = c.expr_hash.clone();
    ev.config.start_date = "2024-01-01".parse().unwrap();
    ev.config.end_date = "2024-12-31".parse().unwrap();
    ev.config.data_latest_date = "2024-12-31".parse().unwrap();
    ev.config.neutralize = NeutralizeMode::Sector;
    svc.arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Gp,
                    source_model: None,
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let all_seeds = svc
        .list_accepted_expr_seeds_in_arena(arena.id, None)
        .unwrap();
    assert_eq!(all_seeds.len(), 1);
    assert_eq!(all_seeds[0].0, factor.id);
    let explicit = svc
        .list_accepted_expr_seeds_in_arena(arena.id, Some(&[factor.id]))
        .unwrap();
    assert_eq!(explicit, all_seeds);
}

#[test]
fn time_series_arena_eval_and_standalone_gru_paths() {
    let f = Fixture::new();
    let svc = &f.store;
    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "ts_crypto_arena",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let cn_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "ts_cn_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let crypto_checked =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, "[steps]\noutput='close'")
            .unwrap();
    let ts_report = qsuite_factor_types::eval::TimeSeriesEvalReport {
        expr_hash: crypto_checked.expr_hash.clone(),
        eval_config_hash: "ts_arena_cfg".into(),
        interval: "1h".into(),
        instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
        position_mode: qsuite_factor_types::eval::TimeSeriesPositionMode::LongShort,
        exec_price: Some(qsuite_factor_types::eval::ExecPriceMode::Open),
        fee_bps: 5.0,
        start_time_ms: 1_704_067_200_000, // 2024-01-01T00:00:00Z
        end_time_ms: 1_706_745_600_000,   // 2024-02-01T00:00:00Z
        data_cutoff_time_ms: 1_706_745_600_000,
        metrics: qsuite_factor_types::eval::TimeSeriesEvalMetrics {
            bars: 744,
            days: 31.0,
            total_net_return: 0.12,
            total_gross_return: 0.15,
            total_funding_drag: 0.01,
            total_fee_drag: 0.02,
            ann_net_return: 1.4,
            net_sharpe: Some(1.85),
            gross_sharpe: Some(2.1),
            net_sortino: Some(2.4),
            net_calmar: Some(3.2),
            max_drawdown: 0.08,
            max_dd_duration_days: 5.0,
            profit_factor: Some(1.6),
            net_bps_per_turnover: Some(12.0),
            daily_turnover: 0.4,
            long_net_sharpe: Some(1.2),
            long_net_return: 0.07,
            short_net_sharpe: Some(1.1),
            short_net_return: 0.05,
            benchmark_net_return: 0.04,
            excess_vs_hodl: 0.08,
            positive_subperiod_ratio: 0.75,
            worst_subperiod_sharpe: Some(0.5),
            active_exposure_ratio: 0.9,
            valid_coverage_ratio: 1.0,
            first_valid_time_ms: Some(1_704_067_200_000),
            signal_half_life_bars: Some(4.0),
            bankrupted: false,
            bankruptcy_time_ms: None,
        },
        subperiods: Vec::new(),
        daily_curve: Vec::new(),
    };
    let saved = svc
        .arenas()
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: crypto_arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: qsuite_core::MarketDomain::Crypto,
                name: Some("ts_arena_f"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &crypto_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: crypto_arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::TimeSeries(&ts_report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert!(saved.eval_id > 0);
    assert_eq!(saved.factor.status, FactorStatus::Accepted);

    // Non-crypto arena, invalid epoch ms, mismatched bar_interval/fee_bps/instruments, and expr_hash errors.
    assert!(matches!(
        svc.save_time_series_eval_in_arena(cn_arena.id, "ts_arena_f", &ts_report),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_interval = ts_report.clone();
    bad_interval.interval = "4h".into();
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_interval),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_fee = ts_report.clone();
    bad_fee.fee_bps = 10.0;
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_fee),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_inst = ts_report.clone();
    bad_inst.instruments = vec!["ETHUSDT-PERP.BINANCE".into()];
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_inst),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_ms_order = ts_report.clone();
    bad_ms_order.start_time_ms = 1_706_745_600_001;
    bad_ms_order.end_time_ms = 1_706_745_600_000;
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_ms_order),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_epoch = ts_report.clone();
    bad_epoch.start_time_ms = i64::MAX;
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_epoch),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let mut bad_hash = ts_report;
    bad_hash.expr_hash = "0".repeat(64);
    assert!(matches!(
        svc.save_time_series_eval_in_arena(crypto_arena.id, "ts_arena_f", &bad_hash),
        Err(FactorServiceError::Storage(_))
    ));

    // Cross-sectional arena contract validation: rejects any mismatch on market, dates outside
    // [start_date, end_date], universe, benchmark, min_list_days, neutralize, or exec_price,
    // while permitting snapped trading-day boundaries inside [start_date, end_date].
    let cs_checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        "[steps]\noutput='high / low'",
    )
    .unwrap();
    let cs_base = {
        let mut r = report(
            &FactorRecord {
                id: 0,
                kind: FactorKind::Expr,
                name: None,
                description: None,
                expr_toml: Some(cs_checked.expr_toml.clone()),
                expr_hash: cs_checked.expr_hash.clone(),
                canonical_hash: Some(cs_checked.canonical_hash.clone()),
                oriented_canonical_hash: Some(cs_checked.oriented_canonical_hash.clone()),
                discovery_end_date: None,
                status: FactorStatus::Draft,
                status_note: None,
                source: FactorSource::Llm,
                source_model: None,
                field_groups: vec![],
                parent_ids: vec![],
                created_at: String::new(),
                updated_at: String::new(),
            },
            "all-stock",
        );
        r.config.start_date = "2024-01-02".parse().unwrap();
        r.config.end_date = "2024-12-30".parse().unwrap();
        r.config.data_latest_date = "2024-12-30".parse().unwrap();
        r.config.neutralize = NeutralizeMode::Sector;
        r
    };
    let save_cs = |arena_id: i64, ev: &FactorEvalReport| {
        svc.arenas().save_mined_factor(SaveMinedFactorCmd {
            arena_id,
            job_id: None,
            factor: CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &cs_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(ev),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
    };
    // Cross-sectional payload into crypto arena rejected.
    assert!(matches!(
        save_cs(crypto_arena.id, &cs_base),
        Err(FactorServiceError::InvalidInput(_))
    ));
    // Every single contract field mismatch is rejected.
    let mut bad_start = cs_base.clone();
    bad_start.config.start_date = "2023-12-31".parse().unwrap();
    let mut bad_end = cs_base.clone();
    bad_end.config.end_date = "2025-01-02".parse().unwrap();
    let mut bad_universe = cs_base.clone();
    bad_universe.config.universe = "000300.SH".into();
    let mut bad_benchmark = cs_base.clone();
    bad_benchmark.config.benchmark = "000905.SH".into();
    let mut bad_min_list = cs_base.clone();
    bad_min_list.config.min_list_days = 30;
    let mut bad_neutralize = cs_base.clone();
    bad_neutralize.config.neutralize = NeutralizeMode::Market;
    let mut bad_exec = cs_base.clone();
    bad_exec.config.exec_price = ExecPriceMode::Vwap;
    for bad in [
        &bad_start,
        &bad_end,
        &bad_universe,
        &bad_benchmark,
        &bad_min_list,
        &bad_neutralize,
        &bad_exec,
    ] {
        assert!(matches!(
            save_cs(cn_arena.id, bad),
            Err(FactorServiceError::InvalidInput(_))
        ));
    }
    // Valid trading-day window inside [2024-01-01, 2024-12-31] with exact 5 contract fields succeeds.
    assert!(save_cs(cn_arena.id, &cs_base).is_ok());

    // StandaloneGru validation & collision branches in register.rs.
    let gru_cfg = qsuite_factor_types::gru::GruTrainConfig::default();
    let blob_sha = qsuite_factor_types::BlobSha256::new("a".repeat(64)).unwrap();
    let make_gru_spec = || StandaloneGruSpecInput {
        train_universe: "all-stock",
        train_benchmark: "000300.SH",
        train_min_list_days: 60,
        train_start_date: "2024-01-01",
        train_end_date: "2024-12-31",
        gru_config: &gru_cfg,
        extra_factors: &[],
        folds: &[],
        oos_predicted_cells: 16,
    };
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::StandaloneGru {
                spec_hash: "gru_manual_err",
                spec: make_gru_spec(),
                model_blob_sha256: &blob_sha,
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::StandaloneGru {
                spec_hash: "gru_mkt_err",
                spec: make_gru_spec(),
                model_blob_sha256: &blob_sha,
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gru,
                source_model: Some("gru_v1"),
                arena_id: crypto_arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        }),
        Err(FactorServiceError::InvalidInput(_))
    ));
    let cn_checked =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, "[steps]\noutput='high'")
            .unwrap();
    let expr_id = match svc
        .create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("collide_expr"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &cn_checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor.id,
        CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::StandaloneGru {
                spec_hash: &cn_checked.expr_hash,
                spec: make_gru_spec(),
                model_blob_sha256: &blob_sha,
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Gru,
                source_model: Some("gru_v1"),
                arena_id: cn_arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        }),
        Err(FactorServiceError::DuplicateFactor {
            existing_id,
            equivalence: qsuite_factor::ExprEquivalence::Exact,
        }) if existing_id == expr_id
    ));

    // Empty check_candidates + update rename + unregistered finalize_status_in error.
    assert!(
        svc.arenas()
            .check_candidates(cn_arena.id, &[], false)
            .unwrap()
            .is_empty()
    );
    let renamed = svc
        .arenas()
        .update(
            "ts_cn_arena",
            UpdateMiningArenaInput {
                name: Some("ts_cn_arena_renamed"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(renamed.arena.name, "ts_cn_arena_renamed");
    assert!(matches!(
        svc.write_tx(|tx| MiningArenaService::finalize_factor_status_in(
            tx,
            cn_arena.id,
            expr_id,
            MiningArenaFactorStatus::Accepted,
            None,
            None,
        )),
        Err(FactorServiceError::NotFound(_))
    ));
}

#[test]
fn mined_reuse_can_replay_only_the_stored_source_with_a_legacy_local_name() {
    let fixture = Fixture::empty();
    let svc = &fixture.store;
    let arena = test_range(svc, "legacy");
    let market = qsuite_core::MarketDomain::CnA;
    let create = |checked: &qsuite_factor::CheckedFactor| {
        svc.create_factor(CreateFactorCmd {
            market,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOriented,
        })
    };
    let legacy =
        qsuite_factor::compile_expr(market, "[steps]\nid_vol = 'close'\noutput = 'id_vol'")
            .unwrap();
    assert!(matches!(
        create(&legacy),
        Err(FactorServiceError::Factor(_))
    ));
    let valid = qsuite_factor::compile_expr(market, "[steps]\noutput = 'close'").unwrap();
    let CreateFactorOutcome::Created { factor } = create(&valid).unwrap() else {
        panic!("expected a new factor");
    };
    // Simulate an expression written before id_vol became a built-in field.
    svc.write_tx(|tx| {
        tx.execute(
            "UPDATE factors SET expr_toml=?1, expr_hash=?2 WHERE id=?3",
            rusqlite::params![legacy.expr_toml, legacy.expr_hash, factor.id],
        )?;
        Ok(())
    })
    .unwrap();
    let twin = qsuite_factor::compile_expr(market, "[steps]\noutput = '-neg(close)'").unwrap();
    let stored = svc.stored_equivalent_expr(&twin).unwrap().unwrap();
    assert!(matches!(create(&stored).unwrap(),
        CreateFactorOutcome::ReusedExisting { factor: reused, .. } if reused.id == factor.id));
    let edited =
        qsuite_factor::compile_expr(market, &format!("{}\n# edited", legacy.expr_toml)).unwrap();
    assert_eq!(edited.expr_hash, legacy.expr_hash);
    assert!(matches!(
        create(&edited),
        Err(FactorServiceError::Factor(_))
    ));
}

#[test]
fn create_factor_enforces_market_scoped_builtin_shadowing_guard() {
    let fixture = Fixture::empty();
    let svc = &fixture.store;

    let id_vol_expr = "[steps]\nid_vol = 'close'\noutput = 'id_vol'";
    let ps_param_expr = "[params]\nps = 5\n[steps]\noutput = 'ts_mean(close, ps)'";
    let fr_expr = "[steps]\nfunding_rate = 'close'\noutput = 'funding_rate'";

    // CnA rejects CnA builtins (`id_vol` step, `ps` param) and allows crypto-only `funding_rate`.
    let cna_id_vol =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, id_vol_expr).unwrap();
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("bad_cna_id_vol"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &cna_id_vol,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::Factor(_))
    ));
    let cna_ps_param =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, ps_param_expr).unwrap();
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("bad_cna_ps_param"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &cna_ps_param,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::Factor(_))
    ));
    let cna_fr = qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, fr_expr).unwrap();
    assert!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("ok_cna_funding_rate"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &cna_fr,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .is_ok()
    );

    // Crypto rejects crypto builtin (`funding_rate`) and allows CnA-only `id_vol`.
    let crypto_fr =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, fr_expr).unwrap();
    assert!(matches!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::Crypto,
            name: Some("bad_crypto_funding_rate"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &crypto_fr,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        }),
        Err(FactorServiceError::Factor(_))
    ));
    let crypto_id_vol =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, id_vol_expr).unwrap();
    assert!(
        svc.create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::Crypto,
            name: Some("ok_crypto_id_vol"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &crypto_id_vol,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .is_ok()
    );
}

mod top5_screen {
    use super::*;
    use qsuite_storage::sqlite::SqlitePool;
    use std::{collections::HashMap, slice::from_ref};

    fn screen(store: &FactorService, expr: &str) -> Top5Screen {
        let factor = create(store, expr, expr, &[]).unwrap();
        Top5Screen {
            factor_id: factor.id,
            expr_hash: factor.expr_hash,
            ann_excess: Some(f64::from_bits(1)),
            ir: Some(2.8_f64.next_down()),
            one_sided_turnover: Some(-0.0),
        }
    }

    #[test]
    fn migration_v32_preserves_archived_evaluation_and_segment_binding() {
        let f = Fixture::new();
        let factor = create(&f.store, "alpha", "close", &[]).unwrap();
        let (_, eval_id) = f
            .store
            .save_factor_eval("alpha", &report(&factor, "all-stock"))
            .unwrap();
        let db = Connection::open(f.store.path()).unwrap();
        db.execute_batch(
            "DROP TRIGGER trg_factors_invalidate_top5_screens;
             DROP TABLE factor_top5_screens;
             DROP INDEX IF EXISTS idx_factor_gru_seg_models_blob;
             DROP TABLE IF EXISTS factor_gru_segment_models;
             ALTER TABLE mining_arenas DROP COLUMN max_two_sided_turnover;
             ALTER TABLE mining_arenas DROP COLUMN min_margin_bps;
             ALTER TABLE mining_arenas DROP COLUMN min_rank_autocorr_1d;
             ALTER TABLE mining_arenas DROP COLUMN ic_horizon;
             ALTER TABLE mining_arenas DROP COLUMN min_rank_ic;
             ALTER TABLE mining_arenas DROP COLUMN min_rank_ic_ann_ir;
             ALTER TABLE mining_arena_rejections DROP COLUMN ic_horizon;
             ALTER TABLE factors DROP COLUMN field_groups_json;
             ALTER TABLE study_factor_sets DROP COLUMN quota_shortfalls_json;
             ALTER TABLE study_factor_set_slices DROP COLUMN quota_shortfalls_json;
             DROP INDEX IF EXISTS idx_mining_arena_factors_arena_job;
             DROP INDEX IF EXISTS idx_mining_arena_rejections_arena_job;
             ALTER TABLE mining_arena_factors DROP COLUMN job_id;
             ALTER TABLE mining_arena_rejections DROP COLUMN job_id;
             DELETE FROM schema_migrations WHERE namespace='factor' AND version>=32;",
        )
        .unwrap();
        assert_eq!(factor_version(&db), 31);
        let archived = || {
            db.query_row(
                "SELECT e.*, s.* FROM factor_evals e JOIN study_segment_evals s
                 ON s.eval_id=e.id AND s.factor_id=e.factor_id WHERE e.id=?",
                [eval_id],
                |row| {
                    (0..row.as_ref().column_count())
                        .map(|i| row.get(i))
                        .collect::<rusqlite::Result<Vec<rusqlite::types::Value>>>()
                },
            )
            .unwrap()
        };
        let before = archived();
        let store = FactorService::open_pool_default(f.store.path()).unwrap();
        assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
        assert!(
            store
                .load_top5_screens("all-stock", 5, &[factor.id])
                .unwrap()
                .is_empty()
        );
        let item = Top5Screen {
            factor_id: factor.id,
            expr_hash: factor.expr_hash,
            ann_excess: None,
            ir: None,
            one_sided_turnover: None,
        };
        store
            .upsert_top5_screens("all-stock", 5, from_ref(&item))
            .unwrap();
        drop(store);
        let reopened = FactorService::open_pool_default(f.store.path()).unwrap();
        assert_eq!(
            reopened
                .load_top5_screens("all-stock", 5, &[factor.id])
                .unwrap()[&factor.id],
            item
        );
        assert_eq!(archived(), before);
        assert_fk(&db);
    }

    #[test]
    fn exact_metrics_missing_values_and_window_horizon_isolation() {
        let f = Fixture::new();
        let store = &f.store;
        let a = screen(store, "open");
        let b = screen(store, "high");
        let missing = Top5Screen {
            ir: None,
            ann_excess: None,
            one_sided_turnover: None,
            ..a.clone()
        };
        for (window, horizon) in [("a", 1), ("a", 5), ("a", 10), ("a", 20), ("b", 5)] {
            store
                .upsert_top5_screens(window, horizon, from_ref(&a))
                .unwrap();
        }
        store
            .upsert_top5_screens("a", 5, &[missing.clone(), b.clone()])
            .unwrap();
        let mut ids = vec![a.factor_id; 501];
        ids.extend([i64::MAX, b.factor_id]);
        assert_eq!(
            store.load_top5_screens("a", 5, &ids).unwrap(),
            HashMap::from([(a.factor_id, missing), (b.factor_id, b)])
        );
        for (window, horizon) in [("a", 1), ("a", 10), ("a", 20), ("b", 5)] {
            let hits = store.load_top5_screens(window, horizon, &ids).unwrap();
            assert_eq!(hits.len(), 1);
            let hit = &hits[&a.factor_id];
            assert_eq!(hit, &a);
            assert_eq!(
                hit.one_sided_turnover.map(f64::to_bits),
                Some((-0.0_f64).to_bits())
            );
        }
        assert!(store.load_top5_screens("a", 5, &[]).unwrap().is_empty());
        assert!(store.get_factor_detail("open").unwrap().evals.is_empty());
    }

    #[test]
    fn expression_change_invalidates_all_windows_and_stale_batch_rolls_back() {
        let f = Fixture::new();
        let store = &f.store;
        let a = screen(store, "open");
        let b = screen(store, "high");
        let ids = [a.factor_id, b.factor_id];
        store
            .upsert_top5_screens("w", 5, &[a.clone(), b.clone()])
            .unwrap();
        store.upsert_top5_screens("x", 10, from_ref(&b)).unwrap();
        store
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factors SET expr_hash='new' WHERE id=?",
                    [b.factor_id],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(store.load_top5_screens("x", 10, &ids).unwrap().is_empty());
        let changed = Top5Screen {
            ir: None,
            ..a.clone()
        };
        for stale in [
            b.clone(),
            Top5Screen {
                factor_id: i64::MAX,
                ..b.clone()
            },
        ] {
            assert!(
                matches!(store.upsert_top5_screens("w", 5, &[changed.clone(), stale]),
                Err(FactorServiceError::InvalidInput(msg)) if msg.contains("expr_hash"))
            );
            assert_eq!(
                store.load_top5_screens("w", 5, &ids).unwrap(),
                HashMap::from([(a.factor_id, a.clone())])
            );
        }
        let fresh = Top5Screen {
            expr_hash: "new".into(),
            ..b
        };
        store.upsert_top5_screens("w", 5, from_ref(&fresh)).unwrap();
        assert_eq!(
            store.load_top5_screens("w", 5, &ids).unwrap()[&fresh.factor_id],
            fresh
        );
        store
            .write_tx(|tx| {
                tx.execute(
                    "DELETE FROM study_factors WHERE factor_id=?",
                    [fresh.factor_id],
                )?;
                tx.execute("DELETE FROM factors WHERE id=?", [fresh.factor_id])?;
                Ok(())
            })
            .unwrap();
        let db = Connection::open(store.path()).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM factor_top5_screens WHERE factor_id=?",
                [fresh.factor_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0
        );
        assert_eq!(
            store.load_top5_screens("w", 5, &ids).unwrap(),
            HashMap::from([(a.factor_id, a)])
        );
        assert_fk(&db);
    }

    #[test]
    fn invalid_inputs_and_fenced_writes_leave_cache_unchanged() {
        let f = Fixture::new();
        let store = &f.store;
        let a = screen(store, "low");
        for (hash, horizon) in [(" ", 5), ("w", 0), ("w", 3), ("w", usize::MAX)] {
            assert!(
                store
                    .load_top5_screens(hash, horizon, &[a.factor_id])
                    .is_err()
            );
            assert!(
                store
                    .upsert_top5_screens(hash, horizon, from_ref(&a))
                    .is_err()
            );
        }
        assert!(
            store
                .upsert_top5_screens("w", 5, &[a.clone(), a.clone()])
                .is_err()
        );
        for invalid in [
            Top5Screen {
                ann_excess: Some(f64::NAN),
                ..a.clone()
            },
            Top5Screen {
                ir: Some(f64::INFINITY),
                ..a.clone()
            },
            Top5Screen {
                one_sided_turnover: Some(f64::NEG_INFINITY),
                ..a.clone()
            },
        ] {
            assert!(store.upsert_top5_screens("w", 5, &[invalid]).is_err());
        }
        let pool = SqlitePool::open(store.path(), &Default::default(), 1).unwrap();
        let fenced = FactorService::from_pool(pool.for_task(i64::MAX, 1));
        fenced.upsert_top5_screens("w", 5, &[]).unwrap();
        assert!(fenced.upsert_top5_screens("w", 5, from_ref(&a)).is_err());
        assert!(
            fenced
                .load_top5_screens("w", 5, &[a.factor_id])
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn factor_set_watermark_and_source_filter_serde_validation_and_matrix() {
    let f = Fixture::empty();
    let s = &f.store;
    let db = Connection::open(s.path()).unwrap();

    // 1. Serde compatibility, omit defaults, null mapping, and strict rejection of "ignore".
    let default_json = serde_json::to_value(FactorSetFilterSpec::default()).unwrap();
    assert!(default_json.get("max_discovery_end_date").is_none());
    assert!(default_json.get("sources").is_none());
    assert!(default_json.get("exclude_sources").is_none());

    let roll_default = serde_json::to_value(FactorSetRollingSpec {
        step_bars: 20,
        window_bars: 60,
        eval_horizon: 5,
        head_quantile: 0.05,
        max_replacements: None,
        auto_import_global: true,
        watermark_mode: None,
    })
    .unwrap();
    assert!(roll_default.get("watermark_mode").is_none());

    let parsed_null: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "max_discovery_end_date": null,
        "sources": null,
        "exclude_sources": null,
        "rolling": {
            "step_bars": 20,
            "window_bars": 60,
            "eval_horizon": 5,
            "watermark_mode": null
        }
    }))
    .unwrap();
    assert!(parsed_null.max_discovery_end_date.is_none());
    assert!(parsed_null.sources.is_empty());
    assert!(parsed_null.exclude_sources.is_empty());
    assert!(
        parsed_null
            .rolling
            .as_ref()
            .unwrap()
            .watermark_mode
            .is_none()
    );

    for mode_str in ["slice_end", "segment_end"] {
        let parsed_mode: RollingWatermarkMode = mode_str.parse().unwrap();
        assert_eq!(parsed_mode.to_string(), mode_str);
        let spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
            "max_discovery_end_date": "2024-12-31",
            "sources": ["llm", "gp"],
            "exclude_sources": ["manual"],
            "rolling": {
                "step_bars": 20,
                "window_bars": 60,
                "eval_horizon": 5,
                "watermark_mode": mode_str
            }
        }))
        .unwrap();
        let round = serde_json::to_value(&spec).unwrap();
        assert_eq!(round["max_discovery_end_date"], "2024-12-31");
        assert_eq!(round["sources"], serde_json::json!(["llm", "gp"]));
        assert_eq!(round["exclude_sources"], serde_json::json!(["manual"]));
        assert_eq!(round["rolling"]["watermark_mode"], mode_str);
        assert_eq!(
            serde_json::from_value::<FactorSetFilterSpec>(round).unwrap(),
            spec
        );
    }

    assert!("ignore".parse::<RollingWatermarkMode>().is_err());
    assert!(
        serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
            "rolling": {
                "step_bars": 20,
                "window_bars": 60,
                "eval_horizon": 5,
                "watermark_mode": "ignore"
            }
        }))
        .is_err()
    );
    assert!(
        serde_json::from_value::<FactorSetFilterSpec>(serde_json::json!({
            "unknown_watermark_field": true
        }))
        .is_err()
    );

    // 2. Create strict two-segment cn_a study and crypto RFC3339 study.
    let segs = [
        StudySegmentInput {
            name: "Train".into(),
            start_date: "2018-01-02".into(),
            end_date: Some("2024-12-31".into()),
        },
        StudySegmentInput {
            name: "Holdout".into(),
            start_date: "2025-01-02".into(),
            end_date: Some("2026-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let strict_study = s
        .create_study(study_input("wm-strict", &segs, &phases))
        .unwrap();
    let crypto_study = s
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 0.0,
            name: "wm-crypto-strict",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            set_default: false,
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2024-01-01T00:00:00Z".into(),
                    end_date: Some("2024-12-31T23:59:59Z".into()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: "2025-01-01T00:00:00Z".into(),
                    end_date: Some("2025-12-31T23:59:59Z".into()),
                },
            ],
            phases: &phases,
        })
        .unwrap();

    // Populate global factors across sources & watermarks.
    let mk_factor = |name: &str, expr: &str, src: &str, wm: Option<&str>, created: &str| {
        let rec = create(s, name, expr, &[]).unwrap();
        db.execute(
            "UPDATE factors SET source=?1, discovery_end_date=?2, created_at=?3 WHERE id=?4",
            rusqlite::params![src, wm, created, rec.id],
        )
        .unwrap();
        rec.id
    };
    let f_llm_2024 = mk_factor(
        "llm_2024",
        "close",
        "llm",
        Some("2024-12-14"),
        "2024-12-15T00:00:00Z",
    );
    let f_gp_2024 = mk_factor(
        "gp_2024",
        "open",
        "gp",
        Some("2024-12-14"),
        "2024-12-15T00:00:00Z",
    );
    let f_llm_2025 = mk_factor(
        "llm_2025",
        "high",
        "llm",
        Some("2025-12-14"),
        "2025-12-15T00:00:00Z",
    );
    let f_llm_2026 = mk_factor(
        "llm_2026",
        "low",
        "llm",
        Some("2026-12-04"),
        "2026-12-05T00:00:00Z",
    );
    let f_man_null_pre = mk_factor(
        "man_null_pre",
        "close + low",
        "manual",
        None,
        "2024-06-01T00:00:00Z",
    );
    let f_man_2024 = mk_factor(
        "man_2024",
        "close + open",
        "manual",
        Some("2024-12-14"),
        "2024-12-15T00:00:00Z",
    );
    let f_man_null_post = mk_factor(
        "man_null_post",
        "close + high",
        "manual",
        None,
        "2025-06-01T00:00:00Z",
    );

    // Attach subset to strict_study (with evaluated status) for static, PIT, and auto_import=false tests.
    for fid in [
        f_llm_2024,
        f_gp_2024,
        f_llm_2025,
        f_man_null_pre,
        f_man_2024,
    ] {
        db.execute(
                "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                 VALUES(?1, ?2, 'evaluated', 'manual', '2024-01-01T00:00:00Z', '2024-01-01T00:00:00Z')
                 ON CONFLICT(study_id, factor_id) DO UPDATE SET status='evaluated'",
                rusqlite::params![strict_study.id, fid],
            )
            .unwrap();
    }

    // 3. Validation error paths.
    for bad_spec in [
        FactorSetFilterSpec {
            sources: vec![FactorSource::Gru],
            ..Default::default()
        },
        FactorSetFilterSpec {
            exclude_sources: vec![FactorSource::Combine],
            ..Default::default()
        },
        FactorSetFilterSpec {
            sources: vec![FactorSource::Llm],
            exclude_sources: vec![FactorSource::Llm],
            ..Default::default()
        },
        FactorSetFilterSpec {
            exclude_sources: vec![FactorSource::Manual, FactorSource::Llm, FactorSource::Gp],
            ..Default::default()
        },
        FactorSetFilterSpec {
            max_discovery_end_date: Some("2025-01-01".parse().unwrap()),
            ..Default::default()
        },
        FactorSetFilterSpec {
            exclude_sources: vec![FactorSource::Manual],
            include_ids: vec![f_man_2024],
            ..Default::default()
        },
        FactorSetFilterSpec {
            max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
            include_ids: vec![f_llm_2025],
            ..Default::default()
        },
        FactorSetFilterSpec {
            max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
            include_ids: vec![f_man_null_pre],
            ..Default::default()
        },
    ] {
        let err = s.create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "invalid-wm-src".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: bad_spec,
                factor_ids: None,
                tags: vec![],
            },
        );
        assert!(matches!(err, Err(FactorServiceError::InvalidInput(_))));
    }

    // Strict crypto study with RFC3339 end_date rejects max_discovery_end_date > segment end date.
    let crypto_err = s.create_study_factor_set(
        Some(&crypto_study.id.to_string()),
        &CreateStudyFactorSetInput {
            name: "crypto-over-end".into(),
            description: None,
            source_kind: FactorSetSourceKind::Derived,
            source_model_id: None,
            spec: FactorSetFilterSpec {
                max_discovery_end_date: Some("2025-01-01".parse().unwrap()),
                ..Default::default()
            },
            factor_ids: None,
            tags: vec![],
        },
    );
    assert!(matches!(
        crypto_err,
        Err(FactorServiceError::InvalidInput(_))
    ));

    // 4. Rolling candidate matrix across all 3 SQL branches (auto_import=true, parent_set_id, auto_import=false).
    // Save the parent under the loose policy so it legitimately contains the 2025 factor.
    let set_policy = |ignore| {
        s.update_study(
            &strict_study.name,
            UpdateStudyInput {
                ignore_discovery_watermark: Some(ignore),
                ..Default::default()
            },
        )
        .unwrap()
    };
    assert!(set_policy(true).ignore_discovery_watermark);
    let parent_set = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "wm-parent".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![
                    f_llm_2024,
                    f_gp_2024,
                    f_llm_2025,
                    f_man_null_pre,
                    f_man_2024,
                ]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    assert!(!set_policy(false).ignore_discovery_watermark);
    let ids_of = |scope: &RollingSliceScope<'_>, spec: &FactorSetFilterSpec| {
        s.rolling_slice_candidates(scope, spec)
            .unwrap()
            .into_iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>()
    };
    let mk_roll = |mode: Option<RollingWatermarkMode>, auto_import: bool| {
        Some(FactorSetRollingSpec {
            step_bars: 20,
            window_bars: 60,
            eval_horizon: 5,
            head_quantile: 0.05,
            max_replacements: None,
            auto_import_global: auto_import,
            watermark_mode: mode,
        })
    };
    let scope_seg1_2022 = RollingSliceScope {
        study_id: strict_study.id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2022-12-20".parse().unwrap(),
        resolved_segment_end: "2024-12-31".parse().unwrap(),
        holdout_unlocked_at: Some("2025-01-02T00:00:00Z"),
    };

    // Strict study default (None) cuts at window_end=2022-12-20 -> empty.
    assert!(
        ids_of(
            &scope_seg1_2022,
            &FactorSetFilterSpec {
                rolling: mk_roll(None, true),
                ..Default::default()
            },
        )
        .is_empty()
    );
    // SegmentEnd admits <= 2024-12-31 (fail-closed on NULL watermark) across all 3 branches.
    let seg_end_global = FactorSetFilterSpec {
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), true),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&scope_seg1_2022, &seg_end_global),
        vec![f_llm_2024, f_gp_2024, f_man_2024]
    );
    let seg_end_no_man = FactorSetFilterSpec {
        exclude_sources: vec![FactorSource::Manual],
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), true),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&scope_seg1_2022, &seg_end_no_man),
        vec![f_llm_2024, f_gp_2024]
    );
    let seg_end_only_llm = FactorSetFilterSpec {
        sources: vec![FactorSource::Llm],
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), true),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&scope_seg1_2022, &seg_end_only_llm),
        vec![f_llm_2024]
    );
    let seg_end_parent = FactorSetFilterSpec {
        parent_set_id: Some(parent_set.id),
        exclude_sources: vec![FactorSource::Manual],
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), false),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&scope_seg1_2022, &seg_end_parent),
        vec![f_llm_2024, f_gp_2024]
    );
    let seg_end_local = FactorSetFilterSpec {
        sources: vec![FactorSource::Llm],
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), false),
        ..Default::default()
    };
    assert_eq!(ids_of(&scope_seg1_2022, &seg_end_local), vec![f_llm_2024]);

    // Holdout continuation (segment_seq=2, build_segment_seq=1) uses max(build_seg_end, window_end).
    let holdout_2025 = RollingSliceScope {
        segment_seq: 2,
        window_end: "2025-12-24".parse().unwrap(),
        resolved_segment_end: "2026-12-31".parse().unwrap(),
        ..scope_seg1_2022
    };
    assert_eq!(
        ids_of(&holdout_2025, &seg_end_no_man),
        vec![f_llm_2024, f_gp_2024, f_llm_2025]
    );
    let holdout_2026 = RollingSliceScope {
        window_end: "2026-12-24".parse().unwrap(),
        ..holdout_2025
    };
    assert_eq!(
        ids_of(&holdout_2026, &seg_end_no_man),
        vec![f_llm_2024, f_gp_2024, f_llm_2025, f_llm_2026]
    );
    let holdout_overlap = RollingSliceScope {
        window_end: "2024-12-26".parse().unwrap(),
        ..holdout_2025
    };
    assert_eq!(
        ids_of(&holdout_overlap, &seg_end_no_man),
        vec![f_llm_2024, f_gp_2024]
    );
    // Orthogonal max_discovery_end_date tightens Holdout continuation below window_end.
    let holdout_capped = FactorSetFilterSpec {
        max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
        exclude_sources: vec![FactorSource::Manual],
        rolling: mk_roll(Some(RollingWatermarkMode::SegmentEnd), true),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&holdout_2025, &holdout_capped),
        vec![f_llm_2024, f_gp_2024]
    );

    // Open-ended single-segment study uses resolved_segment_end for SegmentEnd.
    let open_study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "wm-open-ended",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            set_default: false,
            segments: &[StudySegmentInput {
                name: "All".into(),
                start_date: "2020-01-02".into(),
                end_date: None,
            }],
            phases: &[binding(PhaseKind::FactorScreening, 1)],
        })
        .unwrap();
    let open_scope = RollingSliceScope {
        study_id: open_study.id,
        segment_seq: 1,
        build_segment_seq: 1,
        window_end: "2022-01-01".parse().unwrap(),
        resolved_segment_end: "2025-12-31".parse().unwrap(),
        holdout_unlocked_at: None,
    };
    assert_eq!(
        ids_of(&open_scope, &seg_end_no_man),
        vec![f_llm_2024, f_gp_2024, f_llm_2025]
    );

    // Loose study (ignore_discovery_watermark=true): default admits late & pre-unlock NULL, blocks post-unlock NULL;
    // max_discovery_end_date tightens cleanly (and allows dates past segment end in loose study); SliceEnd tightens to window_end.
    let mut loose_in = study_input("wm-loose", &segs, &phases);
    loose_in.ignore_discovery_watermark = true;
    let loose_study = s.create_study(loose_in).unwrap();
    let loose_scope = RollingSliceScope {
        study_id: loose_study.id,
        ..scope_seg1_2022
    };
    assert_eq!(
        ids_of(
            &loose_scope,
            &FactorSetFilterSpec {
                rolling: mk_roll(None, true),
                ..Default::default()
            },
        ),
        vec![
            f_llm_2024,
            f_gp_2024,
            f_llm_2025,
            f_llm_2026,
            f_man_null_pre,
            f_man_2024
        ]
    );
    let loose_capped = FactorSetFilterSpec {
        max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
        exclude_sources: vec![FactorSource::Manual],
        rolling: mk_roll(None, true),
        ..Default::default()
    };
    assert_eq!(
        ids_of(&loose_scope, &loose_capped),
        vec![f_llm_2024, f_gp_2024]
    );
    let loose_slice_end = FactorSetFilterSpec {
        rolling: mk_roll(Some(RollingWatermarkMode::SliceEnd), true),
        ..Default::default()
    };
    assert!(ids_of(&loose_scope, &loose_slice_end).is_empty());
    assert_eq!(
        ids_of(
            &RollingSliceScope {
                window_end: "2024-12-14".parse().unwrap(),
                ..loose_scope
            },
            &loose_slice_end,
        ),
        vec![f_llm_2024, f_gp_2024, f_man_2024]
    );
    let _ = f_man_null_post;

    // 5. Static preview, root/derived create, exact_orthogonal create, and PIT create filtering.
    let prev_root = s
        .preview_study_factor_set(
            Some(&strict_study.id.to_string()),
            &FactorSetFilterSpec {
                max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                exclude_sources: vec![FactorSource::Manual],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        prev_root
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![f_llm_2024, f_gp_2024]
    );
    let prev_derived = s
        .preview_study_factor_set(
            Some(&strict_study.id.to_string()),
            &FactorSetFilterSpec {
                parent_set_id: Some(parent_set.id),
                sources: vec![FactorSource::Llm],
                max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        prev_derived
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![f_llm_2024]
    );
    let static_created = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-llm-2024".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    sources: vec![FactorSource::Llm],
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    include_ids: vec![f_llm_2024],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(static_created.factor_ids, vec![f_llm_2024]);

    let exact_created = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "exact-gp-2024".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    sources: vec![FactorSource::Gp],
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    exact_orthogonal: true,
                    include_ids: vec![f_gp_2024],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(exact_created.factor_ids, vec![f_gp_2024]);

    let pit_created = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit-no-manual-2024".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    eval_start: Some("2020-01-02".parse().unwrap()),
                    eval_end: Some("2024-12-31".parse().unwrap()),
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    exclude_sources: vec![FactorSource::Manual],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let pit_plan = s
        .prepare_factor_set_build(pit_created.task_id.unwrap())
        .unwrap();
    assert_eq!(
        pit_plan
            .candidates
            .iter()
            .map(|c| c.factor_id)
            .collect::<Vec<_>>(),
        vec![f_llm_2024, f_gp_2024]
    );

    // Cover include_ids fallback insertion branches across preview (evaluate_set),
    // exact_orthogonal create, non-exact create, and prepare_factor_set_build (both branches).
    let prev_include = s
        .preview_study_factor_set(
            Some(&strict_study.id.to_string()),
            &FactorSetFilterSpec {
                min_ir: Some(99.0),
                sources: vec![FactorSource::Llm],
                max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                include_ids: vec![f_llm_2024],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        prev_include
            .items
            .iter()
            .map(|i| i.factor_id)
            .collect::<Vec<_>>(),
        vec![f_llm_2024]
    );
    let static_include = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "static-include-fallback".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    min_ir: Some(99.0),
                    sources: vec![FactorSource::Llm],
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    include_ids: vec![f_llm_2024],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(static_include.factor_ids, vec![f_llm_2024]);
    let exact_include = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "exact-include-fallback".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    min_ir: Some(99.0),
                    sources: vec![FactorSource::Gp],
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    exact_orthogonal: true,
                    include_ids: vec![f_gp_2024],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(exact_include.factor_ids, vec![f_gp_2024]);
    let orth_with_frozen = s
        .create_study_factor_set(
            Some(&strict_study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "orth-frozen-include".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    min_ir: Some(99.0),
                    max_abs_rank_corr: Some(0.8),
                    sources: vec![FactorSource::Llm],
                    max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
                    include_ids: vec![f_llm_2024],
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let orth_tid = orth_with_frozen.task_id.unwrap();
    // Also cover the empty-frozen-inputs branch of prepare_factor_set_build.
    let frozen_plan = s.prepare_factor_set_build(orth_tid).unwrap();
    assert_eq!(frozen_plan.valid_include_ids, vec![f_llm_2024]);
    db.execute(
        "DELETE FROM study_factor_set_inputs WHERE task_id = ?1",
        [orth_tid],
    )
    .unwrap();
    let unfrozen_plan = s.prepare_factor_set_build(orth_tid).unwrap();
    assert_eq!(unfrozen_plan.valid_include_ids, vec![f_llm_2024]);
    // Cover the frozen-inputs-present + include_id-not-in-frozen-ids branch.
    db.execute(
        "INSERT INTO study_factor_set_inputs(task_id, seq, factor_id) VALUES(?1, 0, ?2)",
        rusqlite::params![orth_tid, f_gp_2024],
    )
    .unwrap();
    let diff_plan = s.prepare_factor_set_build(orth_tid).unwrap();
    assert_eq!(diff_plan.valid_include_ids, vec![f_llm_2024]);
}

#[test]
fn gp_schema_v33_quota_exceeded_and_copy_checkpoint_progress() {
    let f = Fixture::new();
    let s = &f.store;
    let arena = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-v33-arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let cfg = qsuite_factor_types::gp::GpMineConfig::default();
    let old_run = s
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp-old",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let new_run = s
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp-new",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();

    // No checkpoint -> returns false.
    let copied_empty = s
        .write_tx(|tx| {
            FactorService::copy_gp_checkpoint_progress_in(tx, old_run.task_id, new_run.task_id)
        })
        .unwrap();
    assert!(!copied_empty);

    // Record QuotaExceeded elite (requires schema_v33 CHECK constraint).
    s.write_tx(|tx| {
        FactorService::record_gp_elite_in(
            tx,
            old_run.task_id,
            InsertGpEliteInput {
                elite_index: 0,
                generation_found: 0,
                factor_id: None,
                expr_hash: "h-quota",
                expr_toml: "[steps]\noutput = 'close - open'",
                parent_factor_ids: &[],
                ast_nodes: 3,
                ast_depth: 2,
                train_icir: Some(1.2),
                val_icir: Some(0.9),
                rank_autocorr_1d: Some(0.7),
                max_range_corr: Some(0.2),
                outcome: qsuite_factor_types::gp::GpEliteOutcome::QuotaExceeded,
                diagnostic_json: r#"{"reason":"max_accepted_reached"}"#,
                elapsed_ms: 0,
            },
        )?;
        FactorService::record_gp_generation_in(
            tx,
            old_run.task_id,
            &qsuite_factor_types::gp::GpGenerationSummary {
                generation: 0,
                evaluated_count: 10,
                dedup_skipped_count: 2,
                viable_count: 4,
                best_fitness: Some(1.5),
                best_train_icir: Some(1.2),
                median_train_icir: Some(0.4),
                mean_ast_nodes: 5.0,
                mean_ast_depth: 3.0,
                unique_skeletons: 8,
                hall_of_fame_count: 3,
                elapsed_ms: 50,
            },
            10,
            2,
            3,
            Some(1.2),
        )?;
        tx.execute(
            "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, snapshot_ref, cursor_json, artifact_refs, updated_at)
             VALUES(?1, 1, 2, NULL, '{\"gen\":1}', NULL, '2024-01-01T00:00:00Z')",
            [old_run.task_id],
        )?;
        tx.execute(
            "UPDATE tasks SET stage = 'gp_evolving' WHERE task_id = ?1",
            [old_run.task_id],
        )?;
        Ok(())
    })
    .unwrap();
    let old_detail = s
        .get_gp_mining_run_detail(old_run.task_id, Some(arena.id))
        .unwrap();
    assert_eq!(old_detail.elites.len(), 1);
    assert_eq!(
        old_detail.elites[0].outcome,
        qsuite_factor_types::gp::GpEliteOutcome::QuotaExceeded
    );

    // Copy checkpoint & generation stats to new_run.
    let copied = s
        .write_tx(|tx| {
            FactorService::copy_gp_checkpoint_progress_in(tx, old_run.task_id, new_run.task_id)
        })
        .unwrap();
    assert!(copied);
    let new_detail = s
        .get_gp_mining_run_detail(new_run.task_id, Some(arena.id))
        .unwrap();
    assert_eq!(new_detail.run.generations_completed, 1);
    assert_eq!(new_detail.run.total_evaluated, 10);
    assert_eq!(new_detail.run.total_dedup_skipped, 2);
    assert_eq!(new_detail.run.stage.as_deref(), Some("gp_evolving"));
    assert_eq!(new_detail.run.progress_done, 1);
    assert_eq!(new_detail.generations.len(), 1);
}

#[test]
fn crypto_study_rejects_ownership_sample_filter_before_phase_conflict() {
    let f = Fixture::new();
    let s = &f.store;
    let crypto_study = s
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto-own-reject",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-01".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: true,
        })
        .unwrap();
    let cfg = qsuite_factor_types::combine::CombineConfig {
        sample_filter: Some(Box::new(qsuite_factor_types::combine::SampleFilter {
            ownership_types: Some(vec![qsuite_core::OwnershipType::CentralSoe]),
            ..Default::default()
        })),
        ..Default::default()
    };
    let input = CreateStudyCombineRunInput {
        combine_config: cfg,
        ..Default::default()
    };
    let dry_err = s
        .dry_run_study_combine(Some(&crypto_study.id.to_string()), &input)
        .unwrap_err();
    assert!(matches!(dry_err, FactorServiceError::InvalidInput(_)));
    assert!(dry_err.to_string().contains("ownership_types"));
    let create_err = s
        .create_study_combine_run(Some(&crypto_study.id.to_string()), &input)
        .unwrap_err();
    assert!(matches!(create_err, FactorServiceError::InvalidInput(_)));
    assert!(create_err.to_string().contains("ownership_types"));
}

#[test]
fn migration_v35_allows_linear_target_kind_preserving_rows_indexes_and_fks() {
    let f = Fixture::new();
    let mut db = Connection::open(f.store.path()).unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    db.execute_batch(
        "PRAGMA foreign_keys = OFF;
         DROP TABLE factor_eval_tasks;
         CREATE TABLE factor_eval_tasks (
             task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
             mining_arena_id     INTEGER REFERENCES mining_arenas(id) ON DELETE CASCADE,
             study_id            INTEGER REFERENCES studies(id) ON DELETE CASCADE,
             segment_seq         INTEGER,
             factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
             target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'gru')),
             request_json        TEXT    NOT NULL,
             result_summary_json TEXT,
             created_at          TEXT    NOT NULL,
             updated_at          TEXT    NOT NULL,
             CHECK (
                 (mining_arena_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
                 OR (mining_arena_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
             )
         );
         CREATE INDEX idx_factor_eval_tasks_arena
             ON factor_eval_tasks(mining_arena_id, task_id DESC)
             WHERE mining_arena_id IS NOT NULL;
         CREATE INDEX idx_factor_eval_tasks_study
             ON factor_eval_tasks(study_id, segment_seq, task_id DESC);
         ALTER TABLE mining_arenas DROP COLUMN max_two_sided_turnover;
         ALTER TABLE mining_arenas DROP COLUMN min_margin_bps;
         ALTER TABLE mining_arenas DROP COLUMN min_rank_autocorr_1d;
         ALTER TABLE mining_arenas DROP COLUMN ic_horizon;
         ALTER TABLE mining_arenas DROP COLUMN min_rank_ic;
         ALTER TABLE mining_arenas DROP COLUMN min_rank_ic_ann_ir;
         ALTER TABLE mining_arena_rejections DROP COLUMN ic_horizon;
         ALTER TABLE factors DROP COLUMN field_groups_json;
         ALTER TABLE study_factor_sets DROP COLUMN quota_shortfalls_json;
         ALTER TABLE study_factor_set_slices DROP COLUMN quota_shortfalls_json;
         DROP INDEX IF EXISTS idx_mining_arena_factors_arena_job;
         DROP INDEX IF EXISTS idx_mining_arena_rejections_arena_job;
         ALTER TABLE mining_arena_factors DROP COLUMN job_id;
         ALTER TABLE mining_arena_rejections DROP COLUMN job_id;
         DELETE FROM schema_migrations WHERE namespace='factor' AND version>=35;
         PRAGMA foreign_keys = ON;
         INSERT INTO mining_arenas(id,market,bar_interval,fee_bps,name,description,universe,benchmark,min_list_days,neutralize,exec_price,start_date,end_date,status,created_at,updated_at)
         VALUES(91,'cn_a','1d',0.0,'arena_v34','','all-stock','000300.SH',60,'sector','open','2020-01-01','2024-12-31','active','2026-01-01','2026-01-01');
         INSERT INTO studies(id,market,name,description,universe,benchmark,min_list_days,neutralize,exec_price,current_segment_seq,status,created_at,updated_at)
         VALUES(91,'cn_a','study_v34','','all-stock','000300.SH',60,'sector','open',1,'active','2026-01-01','2026-01-01');
         INSERT INTO factors(id,market,name,kind,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
         VALUES
           (91,'cn_a','f_expr_v34','expr','manual','[steps]\noutput=''close''','eh_expr_v34','ch_expr_v34','och_expr_v34','2026-01-01','2026-01-01'),
           (92,'cn_a','f_linear_v34','linear','combine',NULL,'eh_lin_v34',NULL,NULL,'2026-01-01','2026-01-01');
         INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at)
         VALUES
           (901,'factor_eval','study eval',10,'completed','2026-01-01','2026-01-01','2026-01-01'),
           (902,'factor_eval','arena eval',10,'queued','2026-01-01','2026-01-01','2026-01-01'),
           (903,'factor_eval','linear eval',10,'queued','2026-01-01','2026-01-01','2026-01-01');
         INSERT INTO factor_eval_tasks(task_id,mining_arena_id,study_id,segment_seq,factor_id,target_kind,request_json,result_summary_json,created_at,updated_at)
         VALUES
           (901,NULL,91,1,91,'expr','{\"k\":\"study\"}','{\"ok\":true}','2026-01-01','2026-01-02'),
           (902,91,NULL,NULL,91,'lgbm','{\"k\":\"arena\"}',NULL,'2026-01-03','2026-01-04');",
    )
    .unwrap();
    assert_eq!(factor_version(&db), 34);

    let before_err = db
        .execute(
            "INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
             VALUES(903,91,1,92,'linear','{}','2026-01-05','2026-01-05')",
            [],
        )
        .unwrap_err();
    assert!(before_err.to_string().contains("CHECK constraint failed"));

    let snapshot = |conn: &Connection| {
        conn.prepare(
            "SELECT task_id, mining_arena_id, study_id, segment_seq, factor_id,
                    target_kind, request_json, result_summary_json, created_at, updated_at
             FROM factor_eval_tasks
             ORDER BY task_id",
        )
        .unwrap()
        .query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
    };
    let rows_before = snapshot(&db);

    migrate_factor_schema(&mut db).unwrap();
    assert_eq!(factor_version(&db), CURRENT_DB_VERSION);
    assert_fk(&db);
    assert_eq!(snapshot(&db), rows_before);

    let arena_idx_sql: String = db
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type='index' AND name='idx_factor_eval_tasks_arena'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert!(arena_idx_sql.contains("WHERE mining_arena_id IS NOT NULL"));
    let study_idx_exists: bool = db
        .prepare(
            "SELECT 1 FROM sqlite_schema WHERE type='index' AND name='idx_factor_eval_tasks_study'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(study_idx_exists);

    db.execute(
        "INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
         VALUES(903,91,1,92,'linear','{\"k\":\"lin\"}','2026-01-05','2026-01-05')",
        [],
    )
    .unwrap();
    assert!(
        db.execute(
            "INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
             VALUES(904,91,1,92,'bogus','{}','2026-01-05','2026-01-05')",
            [],
        )
        .is_err()
    );
    assert!(
        db.execute(
            "INSERT INTO factor_eval_tasks(task_id,mining_arena_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
             VALUES(904,91,91,1,92,'linear','{}','2026-01-05','2026-01-05')",
            [],
        )
        .is_err()
    );

    // Foreign keys remain active: factor deletion sets NULL; task deletion cascades.
    db.execute("DELETE FROM factors WHERE id=92", []).unwrap();
    let factor_after: Option<i64> = db
        .query_row(
            "SELECT factor_id FROM factor_eval_tasks WHERE task_id=903",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(factor_after, None);
    db.execute("DELETE FROM tasks WHERE task_id=903", [])
        .unwrap();
    let remaining: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM factor_eval_tasks WHERE task_id=903",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(remaining, 0);
}

#[test]
fn v35_to_v36_to_v37_migration_backfills_field_groups_and_skips_legacy() {
    let f = Fixture::empty();
    std::fs::create_dir_all(&f.dir).unwrap();
    let db_path = f.dir.join("v35_upgrade.db");
    let mut conn = FactorService::open_at_version(&db_path, 35).unwrap();
    assert_eq!(factor_version(&conn), 35);

    let toml_id = "[steps]\noutput = 'id_ret_first30m + ts_ret(close, 5)'";
    let toml_ind = "[steps]\noutput = 'cs_ind_neutralize_industry(fin_roe)'";
    let toml_shadow = "[steps]\nid_vol = 'close - open'\noutput = 'id_vol'";
    let toml_crypto = "[steps]\noutput = 'funding_rate + taker_buy_ratio'";
    let toml_legacy = "[steps]\noutput = 'nonexistent_legacy_field_xyz'";
    for (id, market, kind, source, expr_toml, hash) in [
        (1, "cn_a", "expr", "llm", Some(toml_id), "h_id"),
        (2, "cn_a", "expr", "gp", Some(toml_ind), "h_ind"),
        (3, "cn_a", "expr", "manual", Some(toml_shadow), "h_shadow"),
        (4, "crypto", "expr", "llm", Some(toml_crypto), "h_crypto"),
        (5, "cn_a", "expr", "manual", Some(toml_legacy), "h_legacy"),
        (6, "cn_a", "lgbm", "combine", None, "h_lgbm"),
    ] {
        let canon = expr_toml.map(|_| hash);
        conn.execute(
            "INSERT INTO factors(id, market, kind, source, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z')",
            rusqlite::params![id, market, kind, source, expr_toml, hash, canon],
        )
        .unwrap();
    }

    conn.execute(
        "INSERT INTO mining_arenas(id, market, bar_interval, fee_bps, name, description, universe, benchmark, min_list_days, neutralize, exec_price, start_date, end_date, status, created_at, updated_at)
         VALUES (1, 'cn_a', '1d', 0.0, 'v35_arena', '', 'all-stock', '000300.SH', 60, 'sector', 'open', '2020-01-01', '2024-12-31', 'active', '2025-01-01T00:00:00Z', '2025-01-01T00:00:00Z')",
        [],
    )
    .unwrap();

    migrate_factor_schema(&mut conn).unwrap();
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    assert_eq!(
        i64::from(CURRENT_DB_VERSION),
        FACTOR_MIGRATIONS.last().unwrap().version
    );

    // Verify v36 (mining_arenas admission gate columns) applied cleanly in the v35->v36->v37 chain.
    let v36_gates: (Option<f64>, Option<f64>, Option<f64>) = conn
        .query_row(
            "SELECT max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d FROM mining_arenas WHERE id = 1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(v36_gates, (None, None, None));

    let raw_col = |id: i64| -> Option<String> {
        conn.query_row(
            "SELECT field_groups_json FROM factors WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert_eq!(raw_col(1).as_deref(), Some(r#"["ohlcv","intraday"]"#));
    assert_eq!(raw_col(2).as_deref(), Some(r#"["industry","fundamental"]"#));
    assert_eq!(raw_col(3).as_deref(), Some(r#"["ohlcv"]"#));
    assert_eq!(
        raw_col(4).as_deref(),
        Some(r#"["crypto_orderflow","crypto_perp"]"#)
    );
    assert_eq!(raw_col(5), None);
    assert_eq!(raw_col(6), None);
    drop(conn);

    let svc = FactorService::open_pool_default(&db_path).unwrap();
    assert_eq!(
        svc.get_global_factor("1").unwrap().field_groups,
        vec![FieldGroup::Ohlcv, FieldGroup::Intraday]
    );
    assert_eq!(
        svc.get_global_factor("2").unwrap().field_groups,
        vec![FieldGroup::Industry, FieldGroup::Fundamental]
    );
    assert!(svc.get_global_factor("5").unwrap().field_groups.is_empty());
    assert!(svc.get_global_factor("6").unwrap().field_groups.is_empty());
}

fn create_accepted_exact(store: &FactorService, name: &str, expr: &str) -> i64 {
    let toml = format!("[steps]\noutput = '{expr}'\n");
    let factor = store
        .test_create_factor(CreateFactorInput {
            name: Some(name),
            expr_toml: &toml,
            description: None,
            parents: &[],
            source: FactorSource::Manual,
            source_model: None,
        })
        .unwrap();
    store
        .save_factor_eval(name, &report(&factor, "stocks"))
        .unwrap();
    status(store, name, FactorStatus::Accepted).unwrap().id
}

#[test]
fn factor_field_groups_register_and_list_filter_without_curation() {
    let f = Fixture::new();
    let s = &f.store;
    let study = s.resolve_study(None).unwrap();
    let f_ohlcv = create_accepted_exact(s, "fg_ohlcv", "close - open");
    let f_id_mix = create_accepted_exact(s, "fg_id_mix", "id_ret_first30m + ts_ret(close, 5)");
    let f_id_pure = create_accepted_exact(s, "fg_id_pure", "id_amihud");
    let f_fund = create_accepted_exact(s, "fg_fund", "cs_ind_neutralize_subindustry(fin_roe)");
    let f_own = create_accepted_exact(s, "fg_own", "where(is_soe, cs_rank(close), 0.0)");

    // Never ran curation -> curation is None, yet factor.field_groups is populated.
    let detail = s
        .get_global_factor_full_detail(&f_id_mix.to_string())
        .unwrap();
    assert!(detail.curation.is_none());
    assert_eq!(
        detail.factor.field_groups,
        vec![FieldGroup::Ohlcv, FieldGroup::Intraday]
    );

    // Global list filter by field_group.
    let global_id = s
        .list_global_factors_page(&ListFactorsQuery {
            market: Some("cn_a".into()),
            field_groups: vec![FieldGroup::Intraday],
            ..Default::default()
        })
        .unwrap();
    let global_ids: Vec<i64> = global_id.items.iter().map(|i| i.factor.id).collect();
    assert_eq!(global_id.total, 2);
    assert!(global_ids.contains(&f_id_mix));
    assert!(global_ids.contains(&f_id_pure));
    assert!(!global_ids.contains(&f_ohlcv));

    // Study-scoped list filter by field_group.
    let study_ind = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            field_groups: vec![FieldGroup::Industry],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(study_ind.total, 1);
    assert_eq!(study_ind.items[0].factor.id, f_fund);

    let study_own = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            field_groups: vec![FieldGroup::Ownership],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(study_own.total, 1);
    assert_eq!(study_own.items[0].factor.id, f_own);
}

#[test]
fn factor_set_field_group_filter_and_quota_validation_and_compat() {
    // Backward compatibility: historical spec_json without new fields round-trips identically.
    let legacy_json = r#"{"accepted_only":true,"max_factors":10,"exact_orthogonal":true}"#;
    let parsed: FactorSetFilterSpec = serde_json::from_str(legacy_json).unwrap();
    assert!(parsed.include_field_groups.is_empty());
    assert!(parsed.exclude_field_groups.is_empty());
    assert!(parsed.field_group_quotas.is_empty());
    let serialized = serde_json::to_value(&parsed).unwrap();
    assert!(serialized.get("include_field_groups").is_none());
    assert!(serialized.get("exclude_field_groups").is_none());
    assert!(serialized.get("field_group_quotas").is_none());

    // Unknown field inside FieldGroupQuota is rejected.
    assert!(
        serde_json::from_str::<FactorSetFilterSpec>(
            r#"{"max_factors":10,"field_group_quotas":{"intraday":{"min":2,"bogus":1}}}"#
        )
        .is_err()
    );

    let f = Fixture::new();
    let s = &f.store;
    let f_id1 = create_accepted_exact(s, "qval_id1", "id_vol + ts_ret(close, 5)");
    let f_id2 = create_accepted_exact(s, "qval_id2", "id_amihud + ts_ret(open, 5)");
    let f_fund = create_accepted_exact(s, "qval_fund", "fin_roe");

    let bad_specs = [
        // 1. Overlapping include & exclude field groups.
        serde_json::json!({
            "include_field_groups": ["intraday"],
            "exclude_field_groups": ["intraday"]
        }),
        // 2. Empty quota entry.
        serde_json::json!({
            "max_factors": 10,
            "field_group_quotas": {"intraday": {}}
        }),
        // 3. Ratio out of [0, 1].
        serde_json::json!({
            "max_factors": 10,
            "field_group_quotas": {"intraday": {"min_ratio": 1.2}}
        }),
        serde_json::json!({
            "max_factors": 10,
            "field_group_quotas": {"intraday": {"max_ratio": -0.1}}
        }),
        // 4. Ratio without max_factors.
        serde_json::json!({
            "field_group_quotas": {"intraday": {"min_ratio": 0.2}}
        }),
        serde_json::json!({
            "field_group_quotas": {"intraday": {"max_ratio": 0.5}}
        }),
        // 5. eff_min > eff_max (integer + ratio combination: ceil(0.6*10)=6 > floor(0.4*10)=4).
        serde_json::json!({
            "max_factors": 10,
            "field_group_quotas": {"intraday": {"min": 5, "max": 4}}
        }),
        serde_json::json!({
            "max_factors": 10,
            "field_group_quotas": {"intraday": {"min_ratio": 0.6, "max_ratio": 0.4}}
        }),
        // 6. Single group eff_min > max_factors.
        serde_json::json!({
            "max_factors": 4,
            "field_group_quotas": {"intraday": {"min": 5}}
        }),
        // 7. Excluded group with eff_min > 0.
        serde_json::json!({
            "max_factors": 10,
            "exclude_field_groups": ["fundamental"],
            "field_group_quotas": {"fundamental": {"min": 1}}
        }),
        // 8. include_ids violates exclude_field_groups.
        serde_json::json!({
            "exclude_field_groups": ["fundamental"],
            "include_ids": [f_fund]
        }),
        // 9. include_ids violates include_field_groups.
        serde_json::json!({
            "include_field_groups": ["intraday"],
            "include_ids": [f_fund]
        }),
        // 10. include_ids exceeds eff_max.
        serde_json::json!({
            "max_factors": 5,
            "include_ids": [f_id1, f_id2],
            "field_group_quotas": {"intraday": {"max": 1}}
        }),
        // 11. True fraction ratio rounding still strictly applies ceil/floor.
        serde_json::json!({
            "max_factors": 100,
            "field_group_quotas": {"intraday": {"min_ratio": 0.0701, "max": 7}}
        }),
        serde_json::json!({
            "max_factors": 100,
            "field_group_quotas": {"intraday": {"min": 29, "max_ratio": 0.2899}}
        }),
        // 12. Rolling include_ids count exceeding max_factors is rejected.
        serde_json::json!({
            "max_factors": 1,
            "include_ids": [f_id1, f_id2],
            "rolling": {"step_bars": 5, "window_bars": 20, "eval_horizon": 5}
        }),
    ];
    for (idx, bad) in bad_specs.into_iter().enumerate() {
        let spec: FactorSetFilterSpec = serde_json::from_value(bad).unwrap();
        let err = s.preview_study_factor_set(None, &spec);
        assert!(
            matches!(err, Err(FactorServiceError::InvalidInput(_))),
            "case #{idx} expected InvalidInput, got {err:?}"
        );
    }

    // IEEE-754 integer boundary ratios must not over-ceil or under-floor.
    for (ratio, cap, expected) in [
        (0.07, 100usize, 7usize),
        (0.29, 100, 29),
        (0.14, 100, 14),
        (0.58, 100, 58),
        (0.07, 1_000_000, 70_000),
        (0.0, 100, 0),
        (1.0, 100, 100),
    ] {
        let q = FieldGroupQuota {
            min: Some(expected),
            max: Some(expected),
            min_ratio: Some(ratio),
            max_ratio: Some(ratio),
        };
        let resolved = q.resolve(FieldGroup::Intraday, Some(cap)).unwrap();
        assert_eq!(
            resolved.min, expected,
            "ratio={ratio} cap={cap} min mismatch"
        );
        assert_eq!(
            resolved.max,
            Some(expected),
            "ratio={ratio} cap={cap} max mismatch"
        );
    }
    let true_frac_up = FieldGroupQuota {
        min_ratio: Some(0.0701),
        ..Default::default()
    }
    .resolve(FieldGroup::Intraday, Some(100))
    .unwrap();
    assert_eq!(true_frac_up.min, 8);
    let true_frac_down = FieldGroupQuota {
        max_ratio: Some(0.2899),
        ..Default::default()
    }
    .resolve(FieldGroup::Intraday, Some(100))
    .unwrap();
    assert_eq!(true_frac_down.max, Some(28));

    // Exact decimal rational edge cases (must never swallow true decimals via epsilon tolerance).
    for (ratio, cap, expected_floor, expected_ceil) in [
        (0.07000000000001, 100usize, 7usize, 8usize),
        (0.28999999999999, 100, 28, 29),
        (0.9999999999999, 100, 99, 100),
        (0.009999999999999, 100, 0, 1),
        (0.5, 1_000_000_000_001, 500_000_000_000, 500_000_000_001),
        (0.25, 1_000_000_000_001, 250_000_000_000, 250_000_000_001),
        (1e-300, 100, 0, 1),
    ] {
        let q_min = FieldGroupQuota {
            min_ratio: Some(ratio),
            ..Default::default()
        }
        .resolve(FieldGroup::Intraday, Some(cap))
        .unwrap();
        assert_eq!(
            q_min.min, expected_ceil,
            "ceil mismatch for ratio={ratio} cap={cap}"
        );
        let q_max = FieldGroupQuota {
            max_ratio: Some(ratio),
            ..Default::default()
        }
        .resolve(FieldGroup::Intraday, Some(cap))
        .unwrap();
        assert_eq!(
            q_max.max,
            Some(expected_floor),
            "floor mismatch for ratio={ratio} cap={cap}"
        );
    }

    // Multi-label: sum(eff_min) > max_factors IS VALID (ohlcv.min=3 + intraday.min=3 = 6 > cap=4).
    let overlap_spec: FactorSetFilterSpec = serde_json::from_value(serde_json::json!({
        "max_factors": 4,
        "field_group_quotas": {
            "ohlcv": {"min": 3},
            "intraday": {"min": 3}
        }
    }))
    .unwrap();
    let preview = s.preview_study_factor_set(None, &overlap_spec).unwrap();
    assert_eq!(preview.selected_count, 3);
    assert_eq!(
        preview.field_group_counts.get(&FieldGroup::Intraday),
        Some(&2)
    );
    assert_eq!(preview.field_group_counts.get(&FieldGroup::Ohlcv), Some(&2));
    assert_eq!(
        preview.field_group_counts.get(&FieldGroup::Fundamental),
        Some(&1)
    );
}

#[test]
fn factor_set_preview_and_static_direct_quotas_multilabel_and_shortfalls() {
    let f = Fixture::new();
    let s = &f.store;
    let study = s.resolve_study(None).unwrap();
    let db = Connection::open(f.dir.join("factors.db")).unwrap();
    let create_with_fitness = |name: &str, expr: &str, fitness: f64| -> i64 {
        let id = create_accepted_exact(s, name, expr);
        db.execute(
            "UPDATE factor_evals SET fitness = ?1 WHERE factor_id = ?2",
            rusqlite::params![fitness, id],
        )
        .unwrap();
        id
    };

    // High-fitness pure ohlcv factors (would dominate without quotas).
    let o1 = create_with_fitness("s_o1", "close - open", 5.0);
    let o2 = create_with_fitness("s_o2", "high - low", 4.9);
    let o3 = create_with_fitness("s_o3", "close + high", 4.8);
    // Multi-label ohlcv + intraday factors.
    let oi1 = create_with_fitness("s_oi1", "id_vol + ts_ret(close, 5)", 4.0);
    let oi2 = create_with_fitness("s_oi2", "id_amihud + ts_ret(open, 5)", 3.9);
    // Pure intraday factor.
    let i1 = create_with_fitness("s_i1", "id_path_efficiency", 3.5);
    // Fundamental factor (only 1 exists).
    let fund1 = create_with_fitness("s_fund1", "fin_roe", 3.0);

    // 1. Preview ANY include + exclude priority.
    let prev = s
        .preview_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "include_field_groups": ["intraday", "fundamental"],
                "exclude_field_groups": ["ohlcv"]
            }))
            .unwrap(),
        )
        .unwrap();
    let prev_ids: Vec<i64> = prev.items.iter().map(|i| i.factor_id).collect();
    assert_eq!(prev_ids, vec![i1, fund1]);
    assert_eq!(prev.field_group_counts.get(&FieldGroup::Intraday), Some(&1));
    assert_eq!(
        prev.field_group_counts.get(&FieldGroup::Fundamental),
        Some(&1)
    );
    assert!(!prev.field_group_counts.contains_key(&FieldGroup::Ohlcv));

    // 2. Static direct create with multi-label overlap + ratio bounds:
    //    intraday: min=2, min_ratio=0.6 -> max(2, ceil(2.4))=3, max_ratio=0.75 -> floor(3.0)=3
    //    ohlcv: min_ratio=0.25 -> ceil(1.0)=1, max=3
    //    Trace: rem=4 <= def=4: o1 admitted (ohlcv=1, rem=3, def=3) -> o2/o3 skipped (ohlcv met)
    //    -> oi1 admitted (ohlcv=2, intraday=1, rem=2, def=2)
    //    -> oi2 admitted (ohlcv=3, intraday=2, rem=1, def=1)
    //    -> i1 admitted (intraday=3, rem=0, def=0). Total counts: ohlcv=3, intraday=3 (sum=6 > cap=4)!
    let balanced = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "balanced-multilabel",
                "source_kind": "derived",
                "spec": {
                    "exact_orthogonal": false,
                    "max_factors": 4,
                    "sort_by": "fitness",
                    "field_group_quotas": {
                        "intraday": {"min": 2, "min_ratio": 0.6, "max_ratio": 0.75},
                        "ohlcv": {"min_ratio": 0.25, "max": 3}
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(balanced.set.status, FactorSetStatus::Ready);
    assert_eq!(balanced.factor_ids, vec![o1, oi1, oi2, i1]);
    assert!(balanced.quota_shortfalls.is_empty());
    assert_eq!(
        balanced.field_group_counts.get(&FieldGroup::Intraday),
        Some(&3)
    );
    assert_eq!(
        balanced.field_group_counts.get(&FieldGroup::Ohlcv),
        Some(&3)
    );

    // 3. Infeasible min (fundamental.min = 3 when only 1 exists) -> Best-Effort backfill fills to 4 + persists shortfall.
    let best_effort = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "best-effort-shortfall",
                "source_kind": "derived",
                "spec": {
                    "exact_orthogonal": false,
                    "max_factors": 4,
                    "sort_by": "fitness",
                    "field_group_quotas": {
                        "fundamental": {"min": 3},
                        "ohlcv": {"max": 3}
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(best_effort.factor_ids.len(), 4);
    assert!(best_effort.factor_ids.contains(&fund1));
    assert_eq!(
        best_effort.quota_shortfalls,
        vec![FieldGroupQuotaShortfall {
            field_group: FieldGroup::Fundamental,
            required_min: 3,
            actual_count: 1,
        }]
    );
    // Re-read from DB to verify quota_shortfalls_json persisted properly.
    let reloaded = s
        .get_study_factor_set(Some(&study.id.to_string()), best_effort.set.id)
        .unwrap();
    assert_eq!(reloaded.quota_shortfalls, best_effort.quota_shortfalls);
    assert_eq!(
        reloaded.field_group_counts.get(&FieldGroup::Fundamental),
        Some(&1)
    );
    assert_eq!(
        reloaded.field_group_counts.get(&FieldGroup::Ohlcv),
        Some(&3)
    );
    // 4. Non-derived source_kinds (manual / seed_import / model_prune) omitting factor_ids still enforce quotas & persist shortfalls.
    for kind in ["manual", "seed_import", "model_prune"] {
        let non_derived = s
            .create_study_factor_set(
                None,
                &serde_json::from_value(serde_json::json!({
                    "name": format!("non-derived-{kind}"),
                    "source_kind": kind,
                    "spec": {
                        "max_factors": 2,
                        "sort_by": "fitness",
                        "field_group_quotas": {
                            "ohlcv": {"max": 1},
                            "fundamental": {"min": 2}
                        }
                    }
                }))
                .unwrap(),
            )
            .unwrap();
        assert_eq!(non_derived.set.status, FactorSetStatus::Ready);
        assert_eq!(
            non_derived.field_group_counts.get(&FieldGroup::Ohlcv),
            Some(&1),
            "kind={kind}"
        );
        assert_eq!(
            non_derived.quota_shortfalls,
            vec![FieldGroupQuotaShortfall {
                field_group: FieldGroup::Fundamental,
                required_min: 2,
                actual_count: 1,
            }],
            "kind={kind}"
        );
    }

    // 5. Static exact_orthogonal=true without max_abs_rank_corr: adding loose ohlcv.max=2 must NOT
    //    reorder include_ids=[o2] ahead of higher-ranked o1 when max_factors=1.
    let exact_no_quota = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "exact-no-corr-no-quota",
                "source_kind": "derived",
                "spec": {
                    "exact_orthogonal": true,
                    "max_factors": 1,
                    "sort_by": "fitness",
                    "include_ids": [o2]
                }
            }))
            .unwrap(),
        )
        .unwrap();
    let exact_loose_quota = s
        .create_study_factor_set(
            None,
            &serde_json::from_value(serde_json::json!({
                "name": "exact-no-corr-loose-quota",
                "source_kind": "derived",
                "spec": {
                    "exact_orthogonal": true,
                    "max_factors": 1,
                    "sort_by": "fitness",
                    "include_ids": [o2],
                    "field_group_quotas": {"ohlcv": {"max": 2}}
                }
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(exact_no_quota.factor_ids, vec![o1]);
    assert_eq!(exact_loose_quota.factor_ids, vec![o1]);
    assert!(exact_loose_quota.quota_shortfalls.is_empty());

    // Unused identifiers guard.
    assert_ne!(o2, o3);
    assert_ne!(oi2, i1);
}

#[test]
fn factor_set_neutralize_same_mode_static_override_guard_and_fingerprint_scope() {
    use qsuite_factor_types::eval::NeutralizeMode;
    let f = Fixture::new();
    let s = &f.store;
    let study = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "neut_service_study",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector_size",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            set_default: true,
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-06-28".into()),
            }],
            phases: &[
                binding(PhaseKind::FactorScreening, 1),
                binding(PhaseKind::FactorCombine, 1),
            ],
        })
        .unwrap();
    let fac = s
        .test_create_factor_in_study(
            study.id,
            CreateFactorInput {
                name: Some("neut_svc_f1"),
                ..expr_input("[steps]\noutput='close'")
            },
        )
        .unwrap();
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
            rusqlite::params![study.id, fac.id],
        )?;
        Ok(())
    })
    .unwrap();

    // 1. Same neutralize mode as study: static create stays synchronous (ready, no build_task_id).
    let same_set = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "same_neut".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    neutralize: Some(NeutralizeMode::SectorSize),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    assert_eq!(same_set.set.status, FactorSetStatus::Ready);
    assert!(same_set.set.build_task_id.is_none());
    assert_eq!(same_set.factor_ids, vec![fac.id]);

    // 2. Cross-mode neutralize without PIT/rolling is rejected by validate() and preview().
    let cross_spec = FactorSetFilterSpec {
        neutralize: Some(NeutralizeMode::Market),
        ..Default::default()
    };
    let preview_err = s
        .preview_study_factor_set(Some(&study.id.to_string()), &cross_spec)
        .unwrap_err();
    assert!(matches!(preview_err, FactorServiceError::InvalidInput(_)));
    assert!(
        preview_err
            .to_string()
            .contains("neutralize override preview is not supported")
    );
    let create_err = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "cross_static_bad".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: cross_spec,
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap_err();
    assert!(matches!(create_err, FactorServiceError::InvalidInput(_)));
    assert!(create_err.to_string().contains("point-in-time"));

    // 3. all-etf error uses Display format (`sector_size`) rather than Debug (`SectorSize`).
    let etf = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "etf_fmt_study",
            description: "",
            universe: "all-etf",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            set_default: false,
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-06-28".into()),
            }],
            phases: &[binding(PhaseKind::FactorScreening, 1)],
        })
        .unwrap();
    let etf_err = s
        .preview_study_factor_set(
            Some(&etf.id.to_string()),
            &FactorSetFilterSpec {
                neutralize: Some(NeutralizeMode::SectorSize),
                ..Default::default()
            },
        )
        .unwrap_err();
    let etf_msg = etf_err.to_string();
    assert!(etf_msg.contains("sector_size"), "got {etf_msg}");
    assert!(!etf_msg.contains("SectorSize"), "got {etf_msg}");

    // 4. records() resolves has_fingerprint using spec.neutralize rather than study.neutralize.
    let mut pit_eval = report(&fac, "000300.SH");
    pit_eval.eval_config_hash = "pit_market_eval_hash".into();
    pit_eval.config.start_date = "2024-01-02".parse().unwrap();
    pit_eval.config.end_date = "2024-05-31".parse().unwrap();
    pit_eval.config.data_latest_date = "2024-05-31".parse().unwrap();
    pit_eval.config.neutralize = NeutralizeMode::Market;
    s.save_factor_eval(&fac.id.to_string(), &pit_eval).unwrap();

    let pit_set = s
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "pit_market_override".into(),
                description: None,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: FactorSetFilterSpec {
                    eval_end: Some("2024-05-31".parse().unwrap()),
                    neutralize: Some(NeutralizeMode::Market),
                    ..Default::default()
                },
                factor_ids: None,
                tags: vec![],
            },
        )
        .unwrap();
    let task_id = pit_set.set.build_task_id.expect("PIT async task");
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE tasks SET status='running' WHERE task_id=?",
            [task_id],
        )?;
        Ok(())
    })
    .unwrap();
    let run_epoch = s.prepare_factor_set_build(task_id).unwrap().run_epoch;
    assert!(
        s.complete_factor_set_build(
            task_id,
            run_epoch,
            study.id,
            1,
            pit_set.set.id,
            &[(fac.id, 0)],
            Some("pit_market_eval_hash"),
            &[],
        )
        .unwrap()
    );

    // Fingerprint for study.neutralize (sector_size) MUST NOT match spec.neutralize (market).
    let fp_study_neut = FactorFingerprint {
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp_pit_ss").unwrap(),
        data_latest_date: "2024-05-31".parse().unwrap(),
        start_date: "2024-01-02".parse().unwrap(),
        end_date: "2024-05-31".parse().unwrap(),
        universe: "000300.SH".into(),
        neutralize: NeutralizeMode::SectorSize,
        sample_days: 2,
        security_count: 3,
        coverage_ratio: 1.0,
        data: vec![-100, 0, 100, -100, 0, 100],
    };
    s.upsert_fingerprints(&[(fac.id, &fp_study_neut)]).unwrap();
    let before = s
        .get_study_factor_set(Some(&study.id.to_string()), pit_set.set.id)
        .unwrap();
    assert_eq!(before.items.len(), 1);
    assert!(!before.items[0].has_fingerprint);

    // Fingerprint matching spec.neutralize (market) flips has_fingerprint to true.
    let mut fp_spec_neut = fp_study_neut;
    fp_spec_neut.fp_config_hash =
        qsuite_factor_types::FingerprintConfigHash::new("fp_pit_mkt").unwrap();
    fp_spec_neut.neutralize = NeutralizeMode::Market;
    s.upsert_fingerprints(&[(fac.id, &fp_spec_neut)]).unwrap();
    let after = s
        .get_study_factor_set(Some(&study.id.to_string()), pit_set.set.id)
        .unwrap();
    assert_eq!(after.items.len(), 1);
    assert!(after.items[0].has_fingerprint);
}

#[test]
fn v36_mining_arena_admission_gates_validation_locking_and_tightening() {
    let f = Fixture::empty();
    let s = &f.store;

    // 1. Create cn_a sector_size arena with all 3 optional admission gates.
    let arena = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cn_a_sector_size_2018_2024",
            description: "sector_size strict arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector_size",
            exec_price: "open",
            start_date: "2018-01-02",
            end_date: "2024-12-31",
            max_two_sided_turnover: Some(0.60),
            min_margin_bps: Some(15.0),
            min_rank_autocorr_1d: Some(0.50),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(arena.neutralize, "sector_size");
    assert_eq!(arena.max_two_sided_turnover, Some(0.60));
    assert_eq!(arena.min_margin_bps, Some(15.0));
    assert_eq!(arena.min_rank_autocorr_1d, Some(0.50));

    // 2. Boundary validation failures on cn_a.
    for (max_to, min_mb, min_ac, expected_substr) in [
        (Some(0.0), None, None, "max_two_sided_turnover"),
        (Some(2.01), None, None, "max_two_sided_turnover"),
        (Some(f64::NAN), None, None, "max_two_sided_turnover"),
        (None, Some(-0.01), None, "min_margin_bps"),
        (None, Some(f64::INFINITY), None, "min_margin_bps"),
        (None, None, Some(-1.01), "min_rank_autocorr_1d"),
        (None, None, Some(1.01), "min_rank_autocorr_1d"),
        (None, None, Some(f64::NAN), "min_rank_autocorr_1d"),
    ] {
        let err = s
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "bad_gate_arena",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector_size",
                exec_price: "open",
                start_date: "2018-01-02",
                end_date: "2024-12-31",
                max_two_sided_turnover: max_to,
                min_margin_bps: min_mb,
                min_rank_autocorr_1d: min_ac,
                ..Default::default()
            })
            .unwrap_err();
        assert!(matches!(err, FactorServiceError::InvalidInput(_)), "{err}");
        assert!(err.to_string().contains(expected_substr), "{err}");
    }

    // 3. Crypto arena rejects cross-sectional admission gates with explicit field list.
    let crypto_err = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_bad_gate",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2024-12-31",
            max_two_sided_turnover: Some(0.8),
            min_margin_bps: Some(5.0),
            min_rank_autocorr_1d: Some(0.3),
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(crypto_err, FactorServiceError::InvalidInput(_)));
    let msg = crypto_err.to_string();
    assert!(msg.contains("max_two_sided_turnover"), "{msg}");
    assert!(msg.contains("min_margin_bps"), "{msg}");
    assert!(msg.contains("min_rank_autocorr_1d"), "{msg}");

    // 4. Unlocked update can modify and clear admission gates; locked arena rejects gate edits.
    let cleared = s
        .update_mining_arena(
            &arena.id.to_string(),
            UpdateMiningArenaInput {
                max_two_sided_turnover: Some(None),
                min_margin_bps: Some(Some(20.0)),
                min_rank_autocorr_1d: Some(Some(-0.2)),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(cleared.arena.max_two_sided_turnover, None);
    assert_eq!(cleared.arena.min_margin_bps, Some(20.0));
    assert_eq!(cleared.arena.min_rank_autocorr_1d, Some(-0.2));

    let restored = s
        .update_mining_arena(
            &arena.id.to_string(),
            UpdateMiningArenaInput {
                max_two_sided_turnover: Some(Some(0.60)),
                min_margin_bps: Some(Some(15.0)),
                min_rank_autocorr_1d: Some(Some(0.50)),
                ..Default::default()
            },
        )
        .unwrap();

    // Lock the arena via a GP run and verify gate changes are rejected with Conflict.
    let gp_cfg = qsuite_factor_types::gp::GpMineConfig::default();
    s.create_gp_mining_run(CreateGpMiningRunInput {
        mining_arena_id: arena.id,
        name: "lock_gp",
        config: &gp_cfg,
        submitted_by: None,
    })
    .unwrap();
    for patch in [
        UpdateMiningArenaInput {
            max_two_sided_turnover: Some(Some(0.80)),
            ..Default::default()
        },
        UpdateMiningArenaInput {
            min_margin_bps: Some(None),
            ..Default::default()
        },
        UpdateMiningArenaInput {
            min_rank_autocorr_1d: Some(Some(0.20)),
            ..Default::default()
        },
    ] {
        let err = s
            .update_mining_arena(&arena.id.to_string(), patch)
            .unwrap_err();
        assert!(matches!(err, FactorServiceError::Conflict(_)), "{err}");
    }
    // Name/description edits remain allowed on locked arenas, and locked gate values stayed unchanged.
    let meta_ok = s
        .update_mining_arena(
            &arena.id.to_string(),
            UpdateMiningArenaInput {
                description: Some("updated desc"),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(meta_ok.arena.description, "updated desc");
    assert_eq!(meta_ok.arena.max_two_sided_turnover, Some(0.60));
    assert_eq!(meta_ok.arena.min_margin_bps, Some(15.0));
    assert_eq!(meta_ok.arena.min_rank_autocorr_1d, Some(0.50));

    // 4b. Locked crypto arena PUT with non-null cross-sectional gates returns InvalidInput
    //     naming unsupported fields BEFORE lock Conflict.
    let crypto_arena = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_locked_gate_check",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    s.create_mining_run_in_arena(
        crypto_arena.id,
        CreateMiningRunInput {
            model: "test-model",
            endpoint: "http://localhost",
            config_hash: "crypto-lock-hash",
            config_toml: "",
        },
    )
    .unwrap();
    let locked_crypto_gate_err = s
        .update_mining_arena(
            &crypto_arena.id.to_string(),
            UpdateMiningArenaInput {
                max_two_sided_turnover: Some(Some(0.50)),
                min_margin_bps: Some(Some(10.0)),
                min_rank_autocorr_1d: Some(Some(0.30)),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        matches!(locked_crypto_gate_err, FactorServiceError::InvalidInput(_)),
        "expected InvalidInput before lock Conflict, got {locked_crypto_gate_err}"
    );
    let cmsg = locked_crypto_gate_err.to_string();
    assert!(cmsg.contains("max_two_sided_turnover"), "{cmsg}");
    assert!(cmsg.contains("min_margin_bps"), "{cmsg}");
    assert!(cmsg.contains("min_rank_autocorr_1d"), "{cmsg}");
    // Regular locked contract edit on the same crypto arena still returns Conflict.
    let locked_crypto_window_err = s
        .update_mining_arena(
            &crypto_arena.id.to_string(),
            UpdateMiningArenaInput {
                end_date: Some("2024-11-30"),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        matches!(locked_crypto_window_err, FactorServiceError::Conflict(_)),
        "{locked_crypto_window_err}"
    );

    // 5. tighten_quality_gate and tighten_gp_config enforce tighten-only inheritance.
    let mut loose = qsuite_factor_types::gate::QualityGateConfig {
        max_two_sided_turnover: None,
        min_margin_bps: 2.0,
        min_rank_autocorr_1d: None,
        ..Default::default()
    };
    restored.arena.tighten_quality_gate(&mut loose);
    assert_eq!(loose.max_two_sided_turnover, Some(0.60));
    assert_eq!(loose.min_margin_bps, 15.0);
    assert_eq!(loose.min_rank_autocorr_1d, Some(0.50));

    let mut stricter = qsuite_factor_types::gate::QualityGateConfig {
        max_two_sided_turnover: Some(0.40),
        min_margin_bps: 25.0,
        min_rank_autocorr_1d: Some(0.70),
        ..Default::default()
    };
    restored.arena.tighten_quality_gate(&mut stricter);
    assert_eq!(stricter.max_two_sided_turnover, Some(0.40));
    assert_eq!(stricter.min_margin_bps, 25.0);
    assert_eq!(stricter.min_rank_autocorr_1d, Some(0.70));

    let mut gp_loose = qsuite_factor_types::gp::GpMineConfig::default();
    gp_loose.fitness.min_rank_autocorr = 0.25;
    gp_loose.quality_gate.max_two_sided_turnover = Some(1.20);
    restored.arena.tighten_gp_config(&mut gp_loose);
    assert_eq!(gp_loose.quality_gate.max_two_sided_turnover, Some(0.60));
    assert_eq!(gp_loose.quality_gate.min_margin_bps, 15.0);
    assert_eq!(gp_loose.quality_gate.min_rank_autocorr_1d, Some(0.50));
    assert_eq!(gp_loose.fitness.min_rank_autocorr, 0.50);
}

#[test]
fn list_factors_server_filters_global_and_study_parity() {
    let f = Fixture::new();
    let s = &f.store;
    let study = s.resolve_study(None).unwrap();
    let db = Connection::open(s.path()).unwrap();

    let mk_expr =
        |name: &str, expr: &str, source: &str, wm: Option<&str>, rank_ic_5d: f64| -> i64 {
            let id = create_accepted_exact(s, name, expr);
            db.execute(
                "UPDATE factors SET source=?1, discovery_end_date=?2 WHERE id=?3",
                rusqlite::params![source, wm, id],
            )
            .unwrap();
            let detail = serde_json::json!({
                "research": {"rank_ic_5d": rank_ic_5d},
                "yearly_breakdown": [],
                "quantiles": null
            })
            .to_string();
            db.execute(
                "UPDATE factor_evals SET detail_json=?1 WHERE factor_id=?2",
                rusqlite::params![detail, id],
            )
            .unwrap();
            id
        };

    let f_llm_2024_fund = mk_expr(
        "f_llm_2024_fund",
        "fin_roe",
        "llm",
        Some("2024-12-31"),
        0.08,
    );
    let f_gp_2024_event = mk_expr(
        "f_gp_2024_event",
        "evt_pledge_ratio + ts_ret(close, 5)",
        "gp",
        Some("2024-12-31"),
        0.09,
    );
    let f_llm_2025_fund = mk_expr(
        "f_llm_2025_fund",
        "fin_roe * 2.0",
        "llm",
        Some("2025-01-01"),
        0.10,
    );
    let f_man_null_fund = mk_expr("f_man_null_fund", "fin_roe + 1.0", "manual", None, 0.11);
    let f_man_2024_id = mk_expr(
        "f_man_2024_id",
        "id_amihud",
        "manual",
        Some("2024-06-30"),
        0.07,
    );
    let f_llm_2024_empty_fg = mk_expr(
        "f_llm_2024_empty_fg",
        "close",
        "llm",
        Some("2024-12-31"),
        0.06,
    );
    db.execute(
        "UPDATE factors SET field_groups_json='[]' WHERE id=?1",
        [f_llm_2024_empty_fg],
    )
    .unwrap();

    // Insert non-expr model factors (combine + gru) with NULL field_groups_json and attach to study.
    let insert_model = |name: &str,
                        kind: &str,
                        source: &str,
                        wm: Option<&str>,
                        rank_ic_5d: f64|
     -> i64 {
        db.execute(
            "INSERT INTO factors(market,kind,name,expr_hash,source,discovery_end_date,field_groups_json,created_at,updated_at)
             VALUES('cn_a',?1,?2,?3,?4,?5,NULL,'2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
            rusqlite::params![kind, name, format!("hash_{name}"), source, wm],
        )
        .unwrap();
        let id = db.last_insert_rowid();
        db.execute(
            "INSERT INTO study_factors(study_id,factor_id,origin,status,added_at,updated_at)
             VALUES(?1,?2,'manual','accepted','2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
            rusqlite::params![study.id, id],
        )
        .unwrap();
        let detail = serde_json::json!({
            "research": {"rank_ic_5d": rank_ic_5d},
            "yearly_breakdown": [],
            "quantiles": null
        })
        .to_string();
        db.execute(
            "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
             VALUES(?1,?2,'cn_a','1d',0.0,'2024-12-31','2020-01-02','2024-12-31',200,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',20,1,0.1,0.1,0.1,2.0,3.0,0,0,0.5,10,100,0,0,0,0,?3,'2024-12-31T00:00:00Z')",
            rusqlite::params![id, format!("eval_{name}"), detail],
        )
        .unwrap();
        let eval_id = db.last_insert_rowid();
        db.execute(
            "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
            rusqlite::params![study.id, id, eval_id],
        )
        .unwrap();
        id
    };
    let f_combine_2024 = insert_model(
        "f_combine_2024",
        "lgbm",
        "combine",
        Some("2024-12-31"),
        0.085,
    );
    let f_gru_2024 = insert_model("f_gru_2024", "gru", "gru", Some("2024-12-31"), 0.082);

    let run_both = |mut q: ListFactorsQuery| -> (FactorPage, FactorPage) {
        q.sort = FactorSortField::Id;
        q.order = Some(FactorSortOrder::Asc);
        let mut gq = q.clone();
        gq.study_id = None;
        gq.market = Some("cn_a".into());
        let global = s.list_global_factors_page(&gq).unwrap();
        let mut sq = q;
        sq.study_id = Some(study.id);
        sq.market = None;
        let scoped = s.list_factors_page(&sq).unwrap();
        let g_ids: Vec<i64> = global.items.iter().map(|i| i.factor.id).collect();
        let s_ids: Vec<i64> = scoped.items.iter().map(|i| i.factor.id).collect();
        assert_eq!(g_ids, s_ids, "global vs study parity mismatch");
        assert_eq!(global.total, scoped.total, "global vs study total mismatch");
        (global, scoped)
    };
    let ids = |p: &FactorPage| -> Vec<i64> { p.items.iter().map(|i| i.factor.id).collect() };

    // 1. max_discovery_end_date = 2024-12-31: includes <= cutoff, excludes > cutoff AND excludes NULL.
    let (wm_page, _) = run_both(ListFactorsQuery {
        max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
        ..Default::default()
    });
    assert_eq!(wm_page.total, 6);
    assert_eq!(
        ids(&wm_page),
        vec![
            f_llm_2024_fund,
            f_gp_2024_event,
            f_man_2024_id,
            f_llm_2024_empty_fg,
            f_combine_2024,
            f_gru_2024,
        ]
    );
    assert!(!ids(&wm_page).contains(&f_llm_2025_fund));
    assert!(!ids(&wm_page).contains(&f_man_null_fund));

    // 2. exclude_sources (with duplicates) excludes manual & gp, keeps llm, combine, gru.
    let (exc_page, _) = run_both(ListFactorsQuery {
        exclude_sources: vec![FactorSource::Manual, FactorSource::Manual, FactorSource::Gp],
        ..Default::default()
    });
    assert_eq!(exc_page.total, 5);
    assert_eq!(
        ids(&exc_page),
        vec![
            f_llm_2024_fund,
            f_llm_2025_fund,
            f_llm_2024_empty_fg,
            f_combine_2024,
            f_gru_2024,
        ]
    );

    // 3. Excluding all 3 expr sources is valid on factor list (retains combine & gru).
    let (models_only, _) = run_both(ListFactorsQuery {
        exclude_sources: vec![FactorSource::Manual, FactorSource::Llm, FactorSource::Gp],
        ..Default::default()
    });
    assert_eq!(models_only.total, 2);
    assert_eq!(ids(&models_only), vec![f_combine_2024, f_gru_2024]);

    // 4. field_groups OR/ANY semantics (with duplicates); strictly excludes [] and NULL.
    let (fg_page, _) = run_both(ListFactorsQuery {
        field_groups: vec![
            FieldGroup::Fundamental,
            FieldGroup::Fundamental,
            FieldGroup::Event,
        ],
        ..Default::default()
    });
    assert_eq!(fg_page.total, 4);
    assert_eq!(
        ids(&fg_page),
        vec![
            f_llm_2024_fund,
            f_gp_2024_event,
            f_llm_2025_fund,
            f_man_null_fund,
        ]
    );

    // 5. All 3 filters + research filter + pagination.
    let mut combo = ListFactorsQuery {
        max_discovery_end_date: Some("2024-12-31".parse().unwrap()),
        exclude_sources: vec![FactorSource::Manual],
        field_groups: vec![FieldGroup::Fundamental, FieldGroup::Event],
        research: ResearchFilter {
            min_rank_ic_10d: None,
            min_abs_rank_ic_5d: Some(0.075),
            ..Default::default()
        },
        limit: 1,
        offset: 0,
        ..Default::default()
    };
    let (p0, _) = run_both(combo.clone());
    assert_eq!(p0.total, 2);
    assert_eq!(ids(&p0), vec![f_llm_2024_fund]);
    combo.offset = 1;
    let (p1, _) = run_both(combo);
    assert_eq!(p1.total, 2);
    assert_eq!(ids(&p1), vec![f_gp_2024_event]);

    // 6. Overlapping source and exclude_sources rejected on both global and study paths.
    let overlap_global = s
        .list_global_factors_page(&ListFactorsQuery {
            market: Some("cn_a".into()),
            source: Some(FactorSource::Manual),
            exclude_sources: vec![FactorSource::Manual],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(
        overlap_global,
        FactorServiceError::InvalidInput(_)
    ));
    assert!(
        overlap_global
            .to_string()
            .contains("source and exclude_sources cannot overlap")
    );
    let overlap_study = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            source: Some(FactorSource::Llm),
            exclude_sources: vec![FactorSource::Manual, FactorSource::Llm],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(overlap_study, FactorServiceError::InvalidInput(_)));
    assert!(
        overlap_study
            .to_string()
            .contains("source and exclude_sources cannot overlap")
    );
}

#[test]
fn effective_round_trip_cost_bps_prevents_double_counting_and_enforces_holdout_fee_contract() {
    assert_eq!(
        effective_round_trip_cost_bps(0.0, None).to_bits(),
        DEFAULT_ROUND_TRIP_COST_BPS.to_bits()
    );
    assert_eq!(
        effective_round_trip_cost_bps(-0.0, None).to_bits(),
        DEFAULT_ROUND_TRIP_COST_BPS.to_bits()
    );
    assert_eq!(
        effective_round_trip_cost_bps(0.0, Some(20.0)).to_bits(),
        20.0_f64.to_bits()
    );
    assert_eq!(
        effective_round_trip_cost_bps(15.0, None).to_bits(),
        0.0_f64.to_bits()
    );
    assert_eq!(
        effective_round_trip_cost_bps(15.0, Some(10.0)).to_bits(),
        10.0_f64.to_bits()
    );

    let f = Fixture::new();
    let s = &f.store;
    let arena = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 12.5,
            name: "fee-arena",
            description: "",
            start_date: "2025-01-02",
            end_date: "2025-01-02",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "market",
            exec_price: "open",
            min_list_days: 60,
            ..Default::default()
        })
        .unwrap();
    let study_fee = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "fee-15-study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2025-01-02".into(),
                    end_date: Some("2025-01-02".into()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: "2025-01-03".into(),
                    end_date: Some("2025-01-03".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    let study_zero = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "fee-0-study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2025-01-02".into(),
                end_date: Some("2025-01-02".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();

    let factor = s
        .test_create_factor(CreateFactorInput {
            name: Some("fee_alpha"),
            expr_toml: "[steps]\noutput='close'",
            description: None,
            parents: &[],
            source: FactorSource::Manual,
            source_model: None,
        })
        .unwrap();
    let db = Connection::open(s.path()).unwrap();
    let mut rep_arena = report(&factor, "all-stock");
    rep_arena.eval_config_hash = "hash_arena_12_5".into();
    rep_arena.config.fee_bps = 12.5;
    let (_, arena_eval_id) = s
        .save_factor_eval_in_arena(arena.id, &factor.id.to_string(), &rep_arena)
        .unwrap();
    let stored_arena_fee: f64 = db
        .query_row(
            "SELECT fee_bps FROM factor_evals WHERE id=?",
            [arena_eval_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored_arena_fee, 12.5);
    assert_eq!(
        FactorEvalSummary::from_report(arena_eval_id, &rep_arena, "2025-01-02T00:00:00Z".into())
            .fee_bps,
        12.5
    );

    // Save net-of-fee report (top5_ann_excess_5d = 0.08, turnover = 0.5):
    // Under 0 bps study (default 35 bps round-trip), 5d net = 0.08 - 0.5*(242/5)*0.0035 = -0.0047 < 0.05 (rejected).
    // Under 15 bps study (effective default 0 bps), 5d net = 0.08 >= 0.05 (accepted, no double counting).
    // With explicit round_trip_cost_bps = 15.0 on 15 bps study: 0.08 - 0.5*(242/5)*0.0015 = 0.0437 < 0.05 (rejected).
    let mut rep15 = report(&factor, "all-stock");
    rep15.eval_config_hash = "hash_study_15".into();
    rep15.config.fee_bps = 15.0;
    rep15.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.08),
        top5_one_sided_turnover_5d: Some(0.5),
        ..Default::default()
    });
    let (_, eval15_id) = s
        .save_factor_eval_in_study(study_fee.id, Some(1), &factor.id.to_string(), &rep15)
        .unwrap();
    let stored_15: f64 = db
        .query_row(
            "SELECT fee_bps FROM factor_evals WHERE id=?",
            [eval15_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stored_15, 15.0);

    let mut rep0 = rep15.clone();
    rep0.eval_config_hash = "hash_study_0".into();
    rep0.config.fee_bps = 0.0;
    s.save_factor_eval_in_study(study_zero.id, Some(1), &factor.id.to_string(), &rep0)
        .unwrap();

    let spec_default = FactorSetFilterSpec {
        min_net_top5_excess_5d: Some(0.05),
        ..Default::default()
    };
    let preview_zero = s
        .preview_study_factor_set(Some(&study_zero.id.to_string()), &spec_default)
        .unwrap();
    assert_eq!(preview_zero.selected_count, 0);
    let preview_15 = s
        .preview_study_factor_set(Some(&study_fee.id.to_string()), &spec_default)
        .unwrap();
    assert_eq!(preview_15.selected_count, 1);

    let spec_extra_stress = FactorSetFilterSpec {
        min_net_top5_excess_5d: Some(0.05),
        round_trip_cost_bps: Some(15.0),
        ..Default::default()
    };
    let preview_15_stress = s
        .preview_study_factor_set(Some(&study_fee.id.to_string()), &spec_extra_stress)
        .unwrap();
    assert_eq!(preview_15_stress.selected_count, 0);

    // Advance study_fee to holdout segment and verify check_holdout_eval_contract rejects fee_bps drift.
    s.advance_study(&study_fee.id.to_string()).unwrap();
    let mut holdout_bad = rep15.clone();
    holdout_bad.eval_config_hash = "hash_holdout_bad".into();
    holdout_bad.config.start_date = "2025-01-03".parse().unwrap();
    holdout_bad.config.end_date = "2025-01-03".parse().unwrap();
    holdout_bad.config.fee_bps = 0.0;
    let err = s
        .save_factor_eval_in_study(study_fee.id, Some(2), &factor.id.to_string(), &holdout_bad)
        .unwrap_err();
    assert!(
        matches!(err, FactorServiceError::StudyBoundaryViolation(ref msg) if msg.contains("fee_bps")),
        "expected holdout fee_bps boundary violation, got {err:?}"
    );
    let mut holdout_ok = holdout_bad;
    holdout_ok.eval_config_hash = "hash_holdout_ok".into();
    holdout_ok.config.fee_bps = 15.0;
    let (_, hid) = s
        .save_factor_eval_in_study(study_fee.id, Some(2), &factor.id.to_string(), &holdout_ok)
        .unwrap();
    let stored_holdout_fee: f64 = db
        .query_row("SELECT fee_bps FROM factor_evals WHERE id=?", [hid], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(stored_holdout_fee, 15.0);
}

#[test]
fn upgraded_nonzero_fee_study_detects_stale_zero_fee_for_seed_and_excludes_from_static_factor_set()
{
    let f = Fixture::new();
    let s = &f.store;
    let study_fee = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "upgraded_fee_15",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2025-01-02".into(),
                end_date: Some("2025-01-02".into()),
            }],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    let study_zero = s
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "legacy_fee_0",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2025-01-02".into(),
                end_date: Some("2025-01-02".into()),
            }],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();

    let mk_factor = |name: &'static str, expr_toml: &'static str| {
        s.test_create_factor(CreateFactorInput {
            name: Some(name),
            description: None,
            expr_toml,
            source: FactorSource::Manual,
            source_model: None,
            parents: &[],
        })
        .unwrap()
    };
    let f1 = mk_factor("stale_gross_f1", "[steps]\noutput='close'");
    let f2 = mk_factor("stale_gross_f2", "[steps]\noutput='open'");

    // Simulate pre-upgrade state: study_fee has fee_bps=15.0, but segment 1 still points to legacy
    // fee_bps=0.0 evals with positive gross 5d excess (+6.71%).
    let mut legacy_f1 = report(&f1, "all-stock");
    legacy_f1.eval_config_hash = "legacy_zero_f1".into();
    legacy_f1.config.fee_bps = 0.0;
    legacy_f1.portfolio.ir = Some(1.8);
    legacy_f1.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.0671),
        top5_one_sided_turnover_5d: Some(0.618),
        ..Default::default()
    });
    let mut legacy_f2 = report(&f2, "all-stock");
    legacy_f2.eval_config_hash = "legacy_zero_f2".into();
    legacy_f2.config.fee_bps = 0.0;
    legacy_f2.portfolio.ir = Some(1.2);
    legacy_f2.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.0900),
        top5_one_sided_turnover_5d: Some(0.300),
        ..Default::default()
    });
    s.save_factor_eval_in_study(study_fee.id, Some(1), &f1.id.to_string(), &legacy_f1)
        .unwrap();
    s.save_factor_eval_in_study(study_fee.id, Some(1), &f2.id.to_string(), &legacy_f2)
        .unwrap();
    s.save_factor_eval_in_study(study_zero.id, Some(1), &f1.id.to_string(), &legacy_f1)
        .unwrap();
    s.save_factor_eval_in_study(study_zero.id, Some(1), &f2.id.to_string(), &legacy_f2)
        .unwrap();

    // 1. Legacy 0 bps study sees 0 pending sync candidates (100% backward compatible),
    // while upgraded 15 bps study detects BOTH stale 0.0 bps factors as pending sync!
    assert_eq!(
        s.get_study_detail("legacy_fee_0")
            .unwrap()
            .pending_sync_count,
        0
    );
    assert_eq!(
        s.get_study_detail("upgraded_fee_15")
            .unwrap()
            .pending_sync_count,
        2
    );

    // 2. Before re-evaluation at 15 bps, static preview/build and single-factor benchmark MUST NOT
    // treat stale fee_bps=0.0 gross (+6.71%) as 15 bps net excess.
    let spec_ge_zero = FactorSetFilterSpec {
        min_net_top5_excess_5d: Some(0.0),
        ..Default::default()
    };
    let stale_preview = s
        .preview_study_factor_set(Some(&study_fee.id.to_string()), &spec_ge_zero)
        .unwrap();
    assert_eq!(stale_preview.selected_count, 0);
    let stale_create = s.create_study_factor_set(
        Some(&study_fee.id.to_string()),
        &CreateStudyFactorSetInput {
            name: "stale_reject".into(),
            description: None,
            tags: vec![],
            source_kind: FactorSetSourceKind::Derived,
            source_model_id: None,
            spec: spec_ge_zero.clone(),
            factor_ids: None,
        },
    );
    assert!(
        stale_create.is_err(),
        "static factor set must not admit stale 0.0 bps factors under 15 bps study"
    );
    assert!(
        s.study_single_factor_benchmark(study_fee.id, Some(1))
            .unwrap()
            .is_none()
    );

    // 3. Re-evaluate both factors at 15.0 bps: f1 drops to real net -2.2335% (rejected),
    // f2 stays net +4.50% (admitted).
    let mut net_f1 = legacy_f1.clone();
    net_f1.eval_config_hash = "fee15_f1".into();
    net_f1.config.fee_bps = 15.0;
    net_f1.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(-0.022335),
        top5_one_sided_turnover_5d: Some(0.618),
        ..Default::default()
    });
    let mut net_f2 = legacy_f2.clone();
    net_f2.eval_config_hash = "fee15_f2".into();
    net_f2.config.fee_bps = 15.0;
    net_f2.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.045),
        top5_one_sided_turnover_5d: Some(0.300),
        ..Default::default()
    });
    s.save_factor_eval_in_study(study_fee.id, Some(1), &f1.id.to_string(), &net_f1)
        .unwrap();
    s.save_factor_eval_in_study(study_fee.id, Some(1), &f2.id.to_string(), &net_f2)
        .unwrap();

    assert_eq!(
        s.get_study_detail("upgraded_fee_15")
            .unwrap()
            .pending_sync_count,
        0
    );
    let fresh_preview = s
        .preview_study_factor_set(Some(&study_fee.id.to_string()), &spec_ge_zero)
        .unwrap();
    assert_eq!(fresh_preview.selected_count, 1);
    assert_eq!(fresh_preview.items[0].factor_id, f2.id);
    let created = s
        .create_study_factor_set(
            Some(&study_fee.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "fresh_fee15_set".into(),
                description: None,
                tags: vec![],
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                spec: spec_ge_zero,
                factor_ids: None,
            },
        )
        .unwrap();
    assert_eq!(created.factor_ids, vec![f2.id]);
    assert!(
        s.study_single_factor_benchmark(study_fee.id, Some(1))
            .unwrap()
            .is_some()
    );
}

#[test]
fn three_way_factor_list_net_top5_excess_sort_and_pagination_match_preview_by_eval_fee_bps() {
    let f = Fixture::new();
    let s = &f.store;
    let mk_study = |name: &'static str, fee_bps: f64| {
        s.create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2025-01-02".into(),
                end_date: Some("2025-01-02".into()),
            }],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap()
    };
    let study_15 = mk_study("sort_study_15", 15.0);
    let study_0 = mk_study("sort_study_0", 0.0);
    let arena_15 = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "sort_arena_15",
            description: "",
            start_date: "2025-01-02",
            end_date: "2025-01-02",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "market",
            exec_price: "open",
            min_list_days: 60,
            ..Default::default()
        })
        .unwrap();
    let arena_0 = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "sort_arena_0",
            description: "",
            start_date: "2025-01-02",
            end_date: "2025-01-02",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "market",
            exec_price: "open",
            min_list_days: 60,
            ..Default::default()
        })
        .unwrap();

    let mk_factor = |name: &'static str, expr_toml: &'static str| {
        s.test_create_factor(CreateFactorInput {
            name: Some(name),
            description: None,
            expr_toml,
            source: FactorSource::Manual,
            source_model: None,
            parents: &[],
        })
        .unwrap()
    };
    // 15 bps pair (QA exact reproduction: double-deducting 35 bps would invert [f1, f2] to [f2, f1]).
    let f1 = mk_factor("fee15_high_to", "[steps]\noutput='close'");
    let f2 = mk_factor("fee15_low_to", "[steps]\noutput='open'");
    let mut r1 = report(&f1, "all-stock");
    r1.eval_config_hash = "sort_h_15_1".into();
    r1.config.fee_bps = 15.0;
    r1.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(-0.022335),
        top5_one_sided_turnover_5d: Some(0.618),
        top5_ann_excess_10d: Some(-0.015),
        top5_one_sided_turnover_10d: Some(0.80),
        ..Default::default()
    });
    let mut r2 = report(&f2, "all-stock");
    r2.eval_config_hash = "sort_h_15_2".into();
    r2.config.fee_bps = 15.0;
    r2.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(-0.074353),
        top5_one_sided_turnover_5d: Some(0.007),
        top5_ann_excess_10d: Some(-0.065),
        top5_one_sided_turnover_10d: Some(0.01),
        ..Default::default()
    });
    let attach_arena =
        |arena_id: i64, fac: &FactorRecord, rep: &qsuite_factor_types::eval::FactorEvalReport| {
            s.write_tx(|tx| {
                let (_, eval_id) = FactorService::save_factor_eval_in_arena_in(
                    tx,
                    arena_id,
                    &fac.id.to_string(),
                    rep,
                )?;
                FactorService::upsert_mining_arena_factor_in(
                    tx,
                    arena_id,
                    fac.id,
                    eval_id,
                    MiningArenaFactorStatus::Accepted,
                    None,
                    MiningArenaFactorOrigin::Llm,
                )
            })
            .unwrap();
        };
    s.save_factor_eval_in_study(study_15.id, Some(1), &f1.id.to_string(), &r1)
        .unwrap();
    s.save_factor_eval_in_study(study_15.id, Some(1), &f2.id.to_string(), &r2)
        .unwrap();
    attach_arena(arena_15.id, &f1, &r1);
    attach_arena(arena_15.id, &f2, &r2);

    for (sort_field, priority) in [
        (
            FactorSortField::NetTop5Excess5d,
            FactorSetPriority::NetTop5Excess5d,
        ),
        (
            FactorSortField::NetTop5Excess10d,
            FactorSetPriority::NetTop5Excess10d,
        ),
    ] {
        let preview_ids: Vec<i64> = s
            .preview_study_factor_set(
                Some(&study_15.id.to_string()),
                &FactorSetFilterSpec {
                    sort_by: priority,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        assert_eq!(preview_ids, vec![f1.id, f2.id]);

        // Study list (full + pagination)
        let study_full: Vec<i64> = s
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(study_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 10,
                offset: 0,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let study_p0: Vec<i64> = s
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(study_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 1,
                offset: 0,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let study_p1: Vec<i64> = s
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(study_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 1,
                offset: 1,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        assert_eq!(study_full, preview_ids);
        assert_eq!(study_p0, vec![f1.id]);
        assert_eq!(study_p1, vec![f2.id]);

        // Global list (full + pagination)
        let global_full: Vec<i64> = s
            .list_global_factors_page(&ListFactorsQuery {
                arena_id: Some(arena_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 10,
                offset: 0,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let global_p0: Vec<i64> = s
            .list_global_factors_page(&ListFactorsQuery {
                arena_id: Some(arena_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 1,
                offset: 0,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let global_p1: Vec<i64> = s
            .list_global_factors_page(&ListFactorsQuery {
                arena_id: Some(arena_15.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 1,
                offset: 1,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        assert_eq!(global_full, preview_ids);
        assert_eq!(global_p0, vec![f1.id]);
        assert_eq!(global_p1, vec![f2.id]);

        // Arena list (full + pagination)
        let arena_full: Vec<i64> = s
            .list_mining_arena_factors(
                &arena_15.id.to_string(),
                &ListMiningArenaFactorsQuery {
                    sort: sort_field,
                    order: Some(FactorSortOrder::Desc),
                    limit: 10,
                    offset: 0,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        let arena_p0: Vec<i64> = s
            .list_mining_arena_factors(
                &arena_15.id.to_string(),
                &ListMiningArenaFactorsQuery {
                    sort: sort_field,
                    order: Some(FactorSortOrder::Desc),
                    limit: 1,
                    offset: 0,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        let arena_p1: Vec<i64> = s
            .list_mining_arena_factors(
                &arena_15.id.to_string(),
                &ListMiningArenaFactorsQuery {
                    sort: sort_field,
                    order: Some(FactorSortOrder::Desc),
                    limit: 1,
                    offset: 1,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        assert_eq!(arena_full, preview_ids);
        assert_eq!(arena_p0, vec![f1.id]);
        assert_eq!(arena_p1, vec![f2.id]);
    }

    // Explicit extra incremental cost on 15 bps preview flips [f1, f2] -> [f2, f1].
    let stress_ids: Vec<i64> = s
        .preview_study_factor_set(
            Some(&study_15.id.to_string()),
            &FactorSetFilterSpec {
                sort_by: FactorSetPriority::NetTop5Excess5d,
                round_trip_cost_bps: Some(35.0),
                ..Default::default()
            },
        )
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.factor_id)
        .collect();
    assert_eq!(stress_ids, vec![f2.id, f1.id]);

    // 0 bps legacy default 35 bps control: f3 (gross 0.20, to 0.90 => net 0.04754) vs
    // f4 (gross 0.12, to 0.10 => net 0.10306) must rank [f4, f3] everywhere.
    let f3 = mk_factor("fee0_high_to", "[steps]\noutput='high'");
    let f4 = mk_factor("fee0_low_to", "[steps]\noutput='low'");
    let mut r3 = report(&f3, "all-stock");
    r3.eval_config_hash = "sort_h_0_3".into();
    r3.config.fee_bps = 0.0;
    r3.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.20),
        top5_one_sided_turnover_5d: Some(0.90),
        top5_ann_excess_10d: Some(0.15),
        top5_one_sided_turnover_10d: Some(0.95),
        ..Default::default()
    });
    let mut r4 = report(&f4, "all-stock");
    r4.eval_config_hash = "sort_h_0_4".into();
    r4.config.fee_bps = 0.0;
    r4.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.12),
        top5_one_sided_turnover_5d: Some(0.10),
        top5_ann_excess_10d: Some(0.12),
        top5_one_sided_turnover_10d: Some(0.10),
        ..Default::default()
    });
    s.save_factor_eval_in_study(study_0.id, Some(1), &f3.id.to_string(), &r3)
        .unwrap();
    s.save_factor_eval_in_study(study_0.id, Some(1), &f4.id.to_string(), &r4)
        .unwrap();
    attach_arena(arena_0.id, &f3, &r3);
    attach_arena(arena_0.id, &f4, &r4);

    for (sort_field, priority) in [
        (
            FactorSortField::NetTop5Excess5d,
            FactorSetPriority::NetTop5Excess5d,
        ),
        (
            FactorSortField::NetTop5Excess10d,
            FactorSetPriority::NetTop5Excess10d,
        ),
    ] {
        let preview0: Vec<i64> = s
            .preview_study_factor_set(
                Some(&study_0.id.to_string()),
                &FactorSetFilterSpec {
                    sort_by: priority,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        let study0_ids: Vec<i64> = s
            .list_factors_page(&ListFactorsQuery {
                study_id: Some(study_0.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 10,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let global0_ids: Vec<i64> = s
            .list_global_factors_page(&ListFactorsQuery {
                arena_id: Some(arena_0.id),
                sort: sort_field,
                order: Some(FactorSortOrder::Desc),
                limit: 10,
                ..Default::default()
            })
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor.id)
            .collect();
        let arena0_ids: Vec<i64> = s
            .list_mining_arena_factors(
                &arena_0.id.to_string(),
                &ListMiningArenaFactorsQuery {
                    sort: sort_field,
                    order: Some(FactorSortOrder::Desc),
                    limit: 10,
                    ..Default::default()
                },
            )
            .unwrap()
            .items
            .into_iter()
            .map(|i| i.factor_id)
            .collect();
        assert_eq!(preview0, vec![f4.id, f3.id]);
        assert_eq!(study0_ids, vec![f4.id, f3.id]);
        assert_eq!(global0_ids, vec![f4.id, f3.id]);
        assert_eq!(arena0_ids, vec![f4.id, f3.id]);
    }

    // Mixed 0 bps + 15 bps global list: add f5 (15 bps, net +0.06, high turnover 0.90).
    // Expected 5d order: f4 (0 bps net +0.10306) > f5 (15 bps net +0.06) > f3 (0 bps net +0.04754) > f1 (-0.022335) > f2 (-0.074353).
    let f5 = mk_factor("fee15_mid_pos", "[steps]\noutput='volume'");
    let mut r5 = report(&f5, "all-stock");
    r5.eval_config_hash = "sort_h_15_5".into();
    r5.config.fee_bps = 15.0;
    r5.research = Some(ResearchMetrics {
        top5_ann_excess_5d: Some(0.06),
        top5_one_sided_turnover_5d: Some(0.90),
        ..Default::default()
    });
    attach_arena(arena_15.id, &f5, &r5);

    let mixed_all: Vec<i64> = s
        .list_global_factors_page(&ListFactorsQuery {
            sort: FactorSortField::NetTop5Excess5d,
            order: Some(FactorSortOrder::Desc),
            limit: 10,
            offset: 0,
            ..Default::default()
        })
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.factor.id)
        .collect();
    assert_eq!(mixed_all, vec![f4.id, f5.id, f3.id, f1.id, f2.id]);
    let mixed_p0: Vec<i64> = s
        .list_global_factors_page(&ListFactorsQuery {
            sort: FactorSortField::NetTop5Excess5d,
            order: Some(FactorSortOrder::Desc),
            limit: 2,
            offset: 0,
            ..Default::default()
        })
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.factor.id)
        .collect();
    let mixed_p1: Vec<i64> = s
        .list_global_factors_page(&ListFactorsQuery {
            sort: FactorSortField::NetTop5Excess5d,
            order: Some(FactorSortOrder::Desc),
            limit: 2,
            offset: 2,
            ..Default::default()
        })
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.factor.id)
        .collect();
    let mixed_p2: Vec<i64> = s
        .list_global_factors_page(&ListFactorsQuery {
            sort: FactorSortField::NetTop5Excess5d,
            order: Some(FactorSortOrder::Desc),
            limit: 2,
            offset: 4,
            ..Default::default()
        })
        .unwrap()
        .items
        .into_iter()
        .map(|i| i.factor.id)
        .collect();
    assert_eq!(mixed_p0, vec![f4.id, f5.id]);
    assert_eq!(mixed_p1, vec![f3.id, f1.id]);
    assert_eq!(mixed_p2, vec![f2.id]);
}

#[test]
fn closed_study_readonly_hard_lock_and_export_preservation() {
    let f = Fixture::empty();
    let s = &f.store;
    let db = rusqlite::Connection::open(f.dir.join("factors.db")).unwrap();
    let segments = [
        StudySegmentInput {
            name: "研发段".into(),
            start_date: "2020-01-02".into(),
            end_date: Some("2023-12-29".into()),
        },
        StudySegmentInput {
            name: "留出段".into(),
            start_date: "2024-01-02".into(),
            end_date: Some("2024-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::StrategyBacktest, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mk_study = |name: &str| {
        s.create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "orig_desc",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            segments: &segments,
            phases: &phases,
            set_default: false,
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
        })
        .unwrap()
    };
    let s_comp = mk_study("seal_completed");
    let s_void = mk_study("seal_voided");

    // Active study marking completed before final segment still returns InvalidStatusTransition (400).
    assert!(matches!(
        s.update_study(
            &s_comp.id.to_string(),
            UpdateStudyInput {
                status: Some(StudyStatus::Completed),
                ..Default::default()
            }
        ),
        Err(FactorServiceError::InvalidStatusTransition(_))
    ));

    // Seed factors, factor set, and combine run in both studies while active in seg 1.
    let f1 = s
        .test_create_factor_in_study(
            s_comp.id,
            CreateFactorInput {
                name: Some("seal_f1"),
                ..expr_input("[steps]\noutput='open'")
            },
        )
        .unwrap();
    let f2 = s
        .test_create_factor_in_study(
            s_comp.id,
            CreateFactorInput {
                name: Some("seal_f2"),
                ..expr_input("[steps]\noutput='close'")
            },
        )
        .unwrap();
    for sid in [s_comp.id, s_void.id] {
        if sid == s_void.id {
            s.attach_factor_to_study(sid, f1.id, StudyFactorOrigin::Manual)
                .unwrap();
            s.attach_factor_to_study(sid, f2.id, StudyFactorOrigin::Manual)
                .unwrap();
        }
        for fid in [f1.id, f2.id] {
            db.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                rusqlite::params![sid, fid],
            )
            .unwrap();
        }
    }
    let fs_comp = s
        .create_study_factor_set(
            Some(&s_comp.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "fs_comp".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1.id, f2.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    let fs_void = s
        .create_study_factor_set(
            Some(&s_void.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "fs_void".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f1.id, f2.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    let cb_comp = s
        .create_study_combine_run(
            Some(&s_comp.id.to_string()),
            &CreateStudyCombineRunInput {
                factor_set_id: Some(fs_comp.id),
                ..Default::default()
            },
        )
        .unwrap();
    let cb_void = s
        .create_study_combine_run(
            Some(&s_void.id.to_string()),
            &CreateStudyCombineRunInput {
                factor_set_id: Some(fs_void.id),
                ..Default::default()
            },
        )
        .unwrap();

    // Advance s_comp to seg 2 so it can transition to completed.
    s.advance_study(&s_comp.id.to_string()).unwrap();

    // Insert 1 write factor_eval_tasks row + 3 read-only export/corr/market_stats rows in s_comp.
    for (tid, req_json) in [
        (
            9501_i64,
            r#"{"factor_name":"seal_f1","effective_params":{},"include_series":false}"#,
        ),
        (
            9502_i64,
            r#"{"kind":"score_export","factor_name":"seal_f1"}"#,
        ),
        (9503_i64, r#"{"kind":"factor_corr","factor_ids":[1]}"#),
        (
            9504_i64,
            r#"{"kind":"market_stats","start_date":"2024-01-02"}"#,
        ),
    ] {
        db.execute(
            "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, created_at, enqueued_at, updated_at)
             VALUES(?1, 'factor_eval', 't', ?2, 2, 'queued', '2025-01-01', '2025-01-01', '2025-01-01')",
            rusqlite::params![tid, s_comp.id],
        )
        .unwrap();
        db.execute(
            "INSERT INTO factor_eval_tasks(task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at)
             VALUES(?1, ?2, 2, ?3, 'expr', ?4, '2025-01-01', '2025-01-01')",
            rusqlite::params![tid, s_comp.id, f1.id, req_json],
        )
        .unwrap();
    }
    // holdout_eval_status active_eval_task_count should count ONLY the 1 write eval task.
    let pre_detail = s.get_study_detail(&s_comp.id.to_string()).unwrap();
    assert_eq!(
        pre_detail
            .holdout_eval_status
            .as_ref()
            .unwrap()
            .active_eval_task_count,
        1
    );

    // Seal both studies: s_comp -> completed, s_void -> voided.
    let closed_comp = s
        .update_study(
            &s_comp.id.to_string(),
            UpdateStudyInput {
                status: Some(StudyStatus::Completed),
                ..Default::default()
            },
        )
        .unwrap();
    let closed_void = s
        .update_study(
            &s_void.id.to_string(),
            UpdateStudyInput {
                status: Some(StudyStatus::Voided),
                ..Default::default()
            },
        )
        .unwrap();

    // Verify write eval task 9501 was cancelled, while 3 read-only export tasks remain queued.
    let task_status = |tid: i64| -> String {
        db.query_row("SELECT status FROM tasks WHERE task_id=?1", [tid], |r| {
            r.get(0)
        })
        .unwrap()
    };
    assert_eq!(task_status(9501), "cancelled");
    assert_eq!(task_status(9502), "queued");
    assert_eq!(task_status(9503), "queued");
    assert_eq!(task_status(9504), "queued");

    // Verify all hard-locked mutations return StudyBoundaryViolation (409) for both terminal states.
    let seg_sha = "d".repeat(64);
    for (closed, fsid, cbid, seg_seq) in [
        (&closed_comp, fs_comp.id, cb_comp.id, 2),
        (&closed_void, fs_void.id, cb_void.id, 1),
    ] {
        let target = closed.id.to_string();
        for patch in [
            UpdateStudyInput {
                name: Some("hijack_name"),
                ..Default::default()
            },
            UpdateStudyInput {
                description: Some("hijack_desc"),
                ..Default::default()
            },
            UpdateStudyInput {
                status: Some(closed.status),
                ..Default::default()
            },
            UpdateStudyInput {
                status: Some(StudyStatus::Active),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                s.update_study(&target, patch),
                Err(FactorServiceError::StudyBoundaryViolation(_))
            ));
        }
        // updated_at, name, and description must be completely untouched.
        let reloaded = s.resolve_study(Some(&target)).unwrap();
        assert_eq!(reloaded.updated_at, closed.updated_at);
        assert_eq!(reloaded.name, closed.name);
        assert_eq!(reloaded.description, "orig_desc");

        assert!(matches!(
            s.advance_study(&target),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.set_default_study(&target),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.update_study_factor_set_meta(
                Some(&target),
                fsid,
                &UpdateAssetMetaInput {
                    add_tags: vec!["x".into()],
                    ..Default::default()
                },
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.update_study_combine_run_meta(
                Some(&target),
                cbid,
                &UpdateAssetMetaInput {
                    add_tags: vec!["x".into()],
                    ..Default::default()
                },
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        // Updating factor name/description via study scope is blocked and leaves global name intact.
        assert!(matches!(
            s.update_factor_in_study(
                closed.id,
                UpdateFactorInput {
                    target: &f1.id.to_string(),
                    status: None,
                    name: Some(Some("hijacked_global_factor")),
                    description: Some(Some("hijacked")),
                    status_note: None,
                },
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert_eq!(
            s.get_global_factor(&f1.id.to_string())
                .unwrap()
                .name
                .as_deref(),
            Some("seal_f1")
        );

        // SegmentEval continuation write-backs must reject closed studies.
        assert!(matches!(
            s.append_rolling_factor_set_slices(
                closed.id,
                fsid,
                seg_seq,
                &[FactorSetSliceRecord {
                    set_id: fsid,
                    segment_seq: seg_seq,
                    slice_seq: 0,
                    window_start: "2024-01-02".into(),
                    window_end: "2024-06-01".into(),
                    effective_date: "2024-06-03".into(),
                    eval_config_hash: "h_closed".into(),
                    factor_ids: vec![f1.id],
                    field_group_counts: std::collections::BTreeMap::new(),
                    quota_shortfalls: Vec::new(),
                    replaced_count: 0,
                    jaccard_prev: None,
                    created_at: String::new(),
                }],
            ),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.save_segment_combine_model(&SegmentCombineModelRecord {
                factor_id: f1.id,
                study_id: closed.id,
                segment_seq: seg_seq,
                input_factors: vec![],
                extra_factors: vec![],
                model_blob_sha256: seg_sha.clone(),
                folds: vec![],
                oos_predicted_cells: 1,
                created_at: String::new(),
            }),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
        assert!(matches!(
            s.save_segment_gru_model(&SegmentGruModelRecord {
                factor_id: f1.id,
                study_id: closed.id,
                segment_seq: seg_seq,
                extra_factors: vec![],
                model_blob_sha256: seg_sha.clone(),
                folds: vec![],
                oos_predicted_cells: 1,
                created_at: String::new(),
            }),
            Err(FactorServiceError::StudyBoundaryViolation(_))
        ));
    }
}

#[test]
fn cross_study_segment_write_backs_and_enqueue_reject_foreign_or_closed_study() {
    let f = Fixture::empty();
    let s = &f.store;
    let db = rusqlite::Connection::open(f.dir.join("factors.db")).unwrap();
    let segments = [
        StudySegmentInput {
            name: "s1".into(),
            start_date: "2024-01-02".into(),
            end_date: Some("2024-06-28".into()),
        },
        StudySegmentInput {
            name: "s2".into(),
            start_date: "2024-07-01".into(),
            end_date: Some("2024-12-31".into()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::StrategyBacktest, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mk_study = |name: &str| {
        s.create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            set_default: false,
            ignore_discovery_watermark: true,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            segments: &segments,
            phases: &phases,
        })
        .unwrap()
    };
    let active = mk_study("cross_active");
    let closed = mk_study("cross_closed");

    // Factors owned ONLY by `closed`, NOT attached to `active`.
    let f_closed_1 = s
        .test_create_factor_in_study(
            closed.id,
            CreateFactorInput {
                name: Some("closed_only_f1"),
                ..expr_input("[steps]\noutput = 'close'")
            },
        )
        .unwrap();
    let f_closed_2 = s
        .test_create_factor_in_study(
            closed.id,
            CreateFactorInput {
                name: Some("closed_only_f2"),
                ..expr_input("[steps]\noutput = 'open'")
            },
        )
        .unwrap();
    for fid in [f_closed_1.id, f_closed_2.id] {
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
            rusqlite::params![closed.id, fid],
        )
        .unwrap();
    }
    let fs_closed = s
        .create_study_factor_set(
            Some(&closed.id.to_string()),
            &CreateStudyFactorSetInput {
                name: "closed_rolling_fs".into(),
                description: None,
                source_kind: FactorSetSourceKind::Manual,
                source_model_id: None,
                spec: FactorSetFilterSpec::default(),
                factor_ids: Some(vec![f_closed_1.id, f_closed_2.id]),
                tags: vec![],
            },
        )
        .unwrap()
        .set;
    s.advance_study(&closed.id.to_string()).unwrap();
    s.update_study(
        &closed.id.to_string(),
        UpdateStudyInput {
            status: Some(StudyStatus::Completed),
            ..Default::default()
        },
    )
    .unwrap();

    let fs_updated_before: String = db
        .query_row(
            "SELECT updated_at FROM study_factor_sets WHERE id = ?1",
            [fs_closed.id],
            |r| r.get(0),
        )
        .unwrap();

    // 1. Cross-study append_rolling_factor_set_slices: active study_id + closed study's set_id -> StudyBoundaryViolation, zero mutation.
    let slice = FactorSetSliceRecord {
        set_id: fs_closed.id,
        segment_seq: active.current_segment_seq,
        slice_seq: 0,
        window_start: "2024-01-02".into(),
        window_end: "2024-06-01".into(),
        effective_date: "2024-06-03".into(),
        eval_config_hash: "h_hijack".into(),
        factor_ids: vec![f_closed_1.id],
        field_group_counts: std::collections::BTreeMap::new(),
        quota_shortfalls: Vec::new(),
        replaced_count: 0,
        jaccard_prev: None,
        created_at: String::new(),
    };
    assert!(matches!(
        s.append_rolling_factor_set_slices(
            active.id,
            fs_closed.id,
            active.current_segment_seq,
            std::slice::from_ref(&slice),
        ),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    // Missing factor set returns NotFound.
    assert!(matches!(
        s.append_rolling_factor_set_slices(
            active.id,
            999_999,
            active.current_segment_seq,
            &[slice]
        ),
        Err(FactorServiceError::NotFound(_))
    ));
    let slice_count: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM study_factor_set_slices WHERE set_id = ?1",
            [fs_closed.id],
            |r| r.get(0),
        )
        .unwrap();
    let fs_updated_after: String = db
        .query_row(
            "SELECT updated_at FROM study_factor_sets WHERE id = ?1",
            [fs_closed.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(slice_count, 0);
    assert_eq!(fs_updated_after, fs_updated_before);

    // 2. Cross-study save_segment_combine_model & save_segment_gru_model: active study_id + factor owned only by closed study -> StudyBoundaryViolation, zero rows.
    let seg_sha = "e".repeat(64);
    assert!(matches!(
        s.save_segment_combine_model(&SegmentCombineModelRecord {
            factor_id: f_closed_1.id,
            study_id: active.id,
            segment_seq: active.current_segment_seq,
            input_factors: vec![],
            extra_factors: vec![],
            model_blob_sha256: seg_sha.clone(),
            folds: vec![],
            oos_predicted_cells: 1,
            created_at: String::new(),
        }),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.save_segment_gru_model(&SegmentGruModelRecord {
            factor_id: f_closed_1.id,
            study_id: active.id,
            segment_seq: active.current_segment_seq,
            extra_factors: vec![],
            model_blob_sha256: seg_sha,
            folds: vec![],
            oos_predicted_cells: 1,
            created_at: String::new(),
        }),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    let seg_combine_rows: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM factor_combine_segment_models WHERE factor_id = ?1",
            [f_closed_1.id],
            |r| r.get(0),
        )
        .unwrap();
    let seg_gru_rows: i64 = db
        .query_row(
            "SELECT COUNT(*) FROM factor_gru_segment_models WHERE factor_id = ?1",
            [f_closed_1.id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(seg_combine_rows, 0);
    assert_eq!(seg_gru_rows, 0);

    // 3. enqueue_study_segment_eval rejects closed study & non-current segment inside write_tx.
    assert!(matches!(
        s.enqueue_study_segment_eval(closed.id, 2),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.enqueue_study_segment_eval(active.id, 2),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn save_mined_factor_only_tightens_watermark_when_accepted() {
    let f = Fixture::new();
    let s = &f.store;
    let m = qsuite_core::MarketDomain::CnA;
    let arena_late = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "wm_late_2026",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2026-12-04",
            ..Default::default()
        })
        .unwrap();
    let arena_early = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "wm_early_2024",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();

    let mk_eval = |checked: &qsuite_factor::CheckedFactor, end_date: &str| {
        let mut ev = report(
            &FactorRecord {
                id: 0,
                kind: FactorKind::Expr,
                name: None,
                description: None,
                expr_toml: Some(checked.expr_toml.clone()),
                expr_hash: checked.expr_hash.clone(),
                canonical_hash: Some(checked.canonical_hash.clone()),
                oriented_canonical_hash: Some(checked.oriented_canonical_hash.clone()),
                field_groups: checked.field_groups.clone(),
                discovery_end_date: None,
                status: FactorStatus::Draft,
                status_note: None,
                source: FactorSource::Llm,
                source_model: None,
                parent_ids: vec![],
                created_at: String::new(),
                updated_at: String::new(),
            },
            "000300.SH",
        );
        ev.config.start_date = "2020-01-02".parse().unwrap();
        ev.config.end_date = end_date.parse().unwrap();
        ev.config.data_latest_date = end_date.parse().unwrap();
        ev.config.universe = "all-stock".into();
        ev.config.benchmark = "000300.SH".into();
        ev.config.min_list_days = 0;
        ev.config.neutralize = qsuite_factor_types::eval::NeutralizeMode::None;
        ev.config.exec_price = qsuite_factor_types::eval::ExecPriceMode::Open;
        ev
    };

    // 1. Seed F1 as Accepted in late arena (2026-12-04).
    let c1 = qsuite_factor::compile_expr(m, "[steps]\noutput = 'close'").unwrap();
    let ev1_late = mk_eval(&c1, "2026-12-04");
    let f1 = s
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_late.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: Some("f1_late"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c1,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena_late.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev1_late),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert_eq!(f1.factor.discovery_end_date.as_deref(), Some("2026-12-04"));

    // 2. Rejected reserve reuse in early arena (even if caller passed ReuseOriented)
    //    must persist arena eval & rejected membership WITHOUT lowering discovery_end_date.
    let ev1_early = mk_eval(&c1, "2024-12-31");
    let f1_rej = s
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_early.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c1,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena_early.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev1_early),
            fingerprint: None,
            status: MiningArenaFactorStatus::Rejected,
            status_note: Some("quality_failed reserve"),
        })
        .unwrap();
    assert!(f1_rej.reused_existing);
    assert_eq!(f1_rej.factor.id, f1.factor.id);
    assert_eq!(f1_rej.factor.status, FactorStatus::Rejected);
    assert_eq!(
        s.get_global_factor(&f1.factor.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2026-12-04")
    );

    // 3. Direct create_factor with ReuseOrientedKeepWatermark also preserves 2026-12-04.
    let kept = s
        .create_factor(CreateFactorCmd {
            market: m,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c1,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("m1"),
                arena_id: arena_early.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
        })
        .unwrap();
    match kept {
        CreateFactorOutcome::ReusedExisting { factor, .. } => {
            assert_eq!(factor.discovery_end_date.as_deref(), Some("2026-12-04"));
        }
        other => panic!("expected ReusedExisting, got {other:?}"),
    }

    // 4. Manual status override to Accepted in early arena must NOT tighten watermark.
    s.update_mining_arena_factor_status(
        &arena_early.id.to_string(),
        &f1.factor.id.to_string(),
        MiningArenaFactorStatus::Accepted,
        None,
    )
    .unwrap();
    assert_eq!(
        s.get_global_factor(&f1.factor.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2026-12-04")
    );

    // 5. Genuine Accepted admission via save_mined_factor in early arena tightens to 2024-12-31.
    let f1_acc = s
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_early.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c1,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena_early.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOriented,
            },
            eval: EvalReportPayload::CrossSectional(&ev1_early),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    assert!(f1_acc.reused_existing);
    assert_eq!(
        f1_acc.factor.discovery_end_date.as_deref(),
        Some("2024-12-31")
    );
    assert_eq!(
        s.get_global_factor(&f1.factor.id.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2024-12-31")
    );

    // 6. Manual NULL watermark stays NULL on both Rejected and Accepted reuse.
    let c_null = qsuite_factor::compile_expr(m, "[steps]\noutput = 'open'").unwrap();
    let f_null = match s
        .create_factor(CreateFactorCmd {
            market: m,
            name: Some("manual_prior"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &c_null,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor } => factor,
        other => panic!("expected Created, got {other:?}"),
    };
    let ev_null_early = mk_eval(&c_null, "2024-12-31");
    for status in [
        MiningArenaFactorStatus::Rejected,
        MiningArenaFactorStatus::Accepted,
    ] {
        let out = s
            .save_mined_factor(SaveMinedFactorCmd {
                arena_id: arena_early.id,
                job_id: None,
                factor: CreateFactorCmd {
                    market: m,
                    name: None,
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &c_null,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Mined {
                        source: MinedFactorSource::Llm,
                        source_model: Some("m1"),
                        arena_id: arena_early.id,
                    },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                },
                eval: EvalReportPayload::CrossSectional(&ev_null_early),
                fingerprint: None,
                status,
                status_note: None,
            })
            .unwrap();
        assert!(out.reused_existing);
        assert_eq!(out.factor.id, f_null.id);
        assert_eq!(out.factor.discovery_end_date, None);
    }

    // 7. Brand-new factor persisted as Rejected reserve in early arena gets 2024-12-31.
    let c_new = qsuite_factor::compile_expr(m, "[steps]\noutput = 'high'").unwrap();
    let ev_new_early = mk_eval(&c_new, "2024-12-31");
    let f_new = s
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena_early.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: m,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &c_new,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: Some("m1"),
                    arena_id: arena_early.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
            },
            eval: EvalReportPayload::CrossSectional(&ev_new_early),
            fingerprint: None,
            status: MiningArenaFactorStatus::Rejected,
            status_note: None,
        })
        .unwrap();
    assert!(!f_new.reused_existing);
    assert_eq!(
        f_new.factor.discovery_end_date.as_deref(),
        Some("2024-12-31")
    );
}
