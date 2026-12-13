use super::*;
use qsuite_eval::*;
use qsuite_storage::sqlite::record_baseline;
use rusqlite::Connection;
use std::{
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Fixture {
    dir: PathBuf,
    store: FactorStore,
}
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-factor-store-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        Self {
            store: FactorStore::new(dir.join("factors.db")),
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
    store: &FactorStore,
    name: &str,
    expr: &str,
    parents: &[String],
) -> Result<FactorRecord, FactorStoreError> {
    store.create_factor(CreateFactorInput {
        name: Some(name),
        expr_toml: &formula("signal", expr),
        description: None,
        parents,
        source: FactorSource::Manual,
        source_model: None,
    })
}
fn status(
    store: &FactorStore,
    target: &str,
    new_status: FactorStatus,
) -> Result<FactorRecord, FactorStoreError> {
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
fn lazy_creation_and_version_checks() {
    let fixture = Fixture::new();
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
        Err(FactorStoreError::NotFound(_))
    ));
    assert!(matches!(
        s.get_factor_detail("missing"),
        Err(FactorStoreError::NotFound(_))
    ));
    assert!(matches!(
        status(s, "1", FactorStatus::Rejected),
        Err(FactorStoreError::NotFound(_))
    ));
    assert!(!fixture.dir.exists());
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
        ("table", "factor_lgbm_specs"),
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
        s.get_factor("a").unwrap_err(),
        status(s, "a", FactorStatus::Rejected).unwrap_err(),
    ] {
        assert_eq!(error.exit_code(), 3);
        assert!(matches!(
            error,
            FactorStoreError::MigrationChecksumMismatch { version: 1, found, .. }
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
        s.get_factor("a").unwrap_err(),
        status(s, "a", FactorStatus::Rejected).unwrap_err(),
    ] {
        assert_eq!(error.exit_code(), 3);
        assert_eq!(
            error,
            FactorStoreError::UnsupportedVersion {
                found,
                supported: i64::from(CURRENT_DB_VERSION)
            }
        );
    }
}

fn fingerprint(hash: &str) -> FactorFingerprint {
    FactorFingerprint {
        fp_config_hash: hash.into(),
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
    let fixture = Fixture::new();
    let s = &fixture.store;
    std::fs::create_dir_all(&fixture.dir).unwrap();
    let mut conn = Connection::open(s.path()).unwrap();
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
        s.list_factors(&ListFactorsQuery::default()),
        Err(FactorStoreError::Storage(message)) if message.contains("Record a migration baseline")
    ));

    record_baseline(&mut conn, "factor", FACTOR_MIGRATIONS, 1).unwrap();
    assert_eq!(factor_version(&conn), 1);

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
        assert_eq!(preserved.expr_toml, "legacy definition");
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

fn create_accepted(store: &FactorStore, name: &str, expr: &str) -> FactorRecord {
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
    Connection::open(s.path())
        .unwrap()
        .execute(
            "UPDATE factor_fingerprints SET fingerprint_blob=x'00' WHERE factor_id=?1",
            [a.id],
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
        Err(FactorStoreError::InvalidInput(_))
    ));

    let conn = Connection::open(s.path()).unwrap();
    for days in [1, 3, i64::MAX] {
        conn.execute("UPDATE factor_fingerprints SET sample_days = ?1", [days])
            .unwrap();
        assert!(matches!(
            s.list_accepted_fingerprints("config"),
            Err(FactorStoreError::Storage(_))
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
        .create_factor(CreateFactorInput {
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
        FactorStoreError::DuplicateExprHash {
            existing_id: a.id,
            expr_hash: a.expr_hash.clone()
        }
    );
    let dup = create(s, "a", "open", &[]).unwrap_err();
    assert_eq!(dup.exit_code(), 2);
    assert_eq!(
        dup,
        FactorStoreError::DuplicateName {
            existing_id: a.id,
            name: "a".into()
        }
    );
    let b = create(s, "b", "open", &["a".into()]).unwrap();
    assert_eq!(b.parent_ids, [a.id]);
    assert!(matches!(
        create(s, "c", "high", &["missing".into()]),
        Err(FactorStoreError::NotFound(_))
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
        assert!(matches!(err, FactorStoreError::InvalidStatusTransition(_)));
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
        Err(FactorStoreError::Storage(_))
    ));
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
            .create_factor(CreateFactorInput {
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
    let fixture = Fixture::new();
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
    assert!(!store.path().exists());
    std::fs::create_dir_all(&fixture.dir).unwrap();
    let mut conn = Connection::open(store.path()).unwrap();
    check_empty();
    qsuite_storage::sqlite::migrate(&mut conn, "factor", FACTOR_MIGRATIONS).unwrap();
    check_empty();
}

#[test]
fn llm_source_model_is_stored_and_searchable() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    for (name, expr, model) in [("signal_a", "open", "glm-5.4"), ("signal_b", "high", "   ")] {
        let factor = store
            .create_factor(CreateFactorInput {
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
         (1,'later','endpoint','hash','config','completed','start','end'),
         (2,'glm-5.4','endpoint','hash','config','completed','start','end');
         INSERT INTO mining_attempts (id,run_id,round_no,candidate_index,factor_id,raw_expr_toml,outcome,diagnostic_json,created_at) VALUES
         (1,2,1,0,1,'a','accepted','{}','start'),
         (2,1,1,0,1,'a','hash_dup','{}','end'),
         (3,1,1,1,2,'b','hash_dup','{}','end');"
    ).unwrap();
    migrate(&mut db, "factor", FACTOR_MIGRATIONS).unwrap();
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
    let fixture = Fixture::new();
    let store = &fixture.store;
    let alpha = store
        .create_factor(CreateFactorInput {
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
        .save_factor_eval("alpha_beta", &report(&alpha, "etfs"))
        .unwrap();
    store
        .save_factor_eval("alphaxbeta", &report(&other, "stocks"))
        .unwrap();
    status(store, "alpha_beta", FactorStatus::Accepted).unwrap();
    status(store, "rejected", FactorStatus::Rejected).unwrap();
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
        monotonicity_corr: Some(0.5),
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
            Err(FactorStoreError::InvalidStatusTransition(_))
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
        Err(FactorStoreError::DuplicateName { existing_id, .. }) if existing_id == other.id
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
    let fixture = Fixture::new();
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
            matches!(result, Err(FactorStoreError::InvalidInput(_))),
            "{since:?}: {result:?}"
        );
    }
    assert!(!fixture.dir.exists());
}

#[test]
fn v2_migrates_and_persists_mining_audit() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let legacy = create_accepted(store, "legacy", "close");
    let fp = fingerprint("config");
    store.upsert_fingerprint(legacy.id, &fp).unwrap();
    let conn = Connection::open(store.path()).unwrap();
    conn.execute_batch(
        "DROP TABLE mining_messages;
         DROP TABLE mining_attempts;
         DROP TABLE mining_runs;
         DROP TABLE factor_lgbm_specs;
         DROP INDEX idx_factors_canonical_hash;
         ALTER TABLE factors DROP COLUMN canonical_hash;
         ALTER TABLE factors DROP COLUMN source_model;
         ALTER TABLE factors DROP COLUMN kind;
         DELETE FROM schema_migrations WHERE namespace = 'factor' AND version > 2;",
    )
    .unwrap();

    let check_fingerprint = || {
        let rows = store.list_accepted_fingerprints("config").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, legacy.id);
        assert_fingerprint_eq(&rows[0].1, &fp);
    };
    check_fingerprint();
    assert!(store.list_mining_attempts(1).unwrap().is_empty());
    assert!(store.list_recent_mining_attempts(1).unwrap().is_empty());
    assert!(store.list_frequent_rejected_factors(1).unwrap().is_empty());
    assert!(matches!(
        store.get_mining_run(1),
        Err(FactorStoreError::NotFound(_))
    ));
    let run = store
        .create_mining_run(CreateMiningRunInput {
            model: "mock",
            endpoint: "http://localhost",
            config_hash: "hash",
            config_toml: "config",
        })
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
    use qsuite_combine::{
        CombineConfig, CombineFactorMeta, CombineReport, FeatureImportanceRow, FoldSummary,
        StoredModelArtifact,
    };

    let fixture = Fixture::new();
    let store = &fixture.store;
    let query = ListFactorsQuery {
        kind: Some(FactorKind::Lgbm),
        ..Default::default()
    };
    assert!(store.list_factors(&query).unwrap().is_empty());
    assert!(!fixture.dir.exists());

    std::fs::create_dir_all(&fixture.dir).unwrap();
    let mut conn = Connection::open(store.path()).unwrap();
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
        combine_config: CombineConfig {
            train_window: 20,
            ..Default::default()
        },
        eval,
        folds: vec![FoldSummary {
            fold_index: 0,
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
        }],
        feature_importance: vec![FeatureImportanceRow {
            factor_id: Some(legacy.id),
            name: "legacy".into(),
            expr_hash: legacy.expr_hash.clone(),
            gain: 10.0,
            gain_share: 1.0,
            split: 5.0,
            split_share: 1.0,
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
            expr_toml: legacy.expr_toml,
        },
        LgbmInputFactorSnapshot {
            id: Some(momentum.id),
            name: "momentum".into(),
            expr_hash: momentum.expr_hash,
            warmup_days: 5,
            expr_toml: momentum.expr_toml,
        },
    ];
    let artifacts = [StoredModelArtifact {
        fold_index: 0,
        pred_start: date,
        pred_end: date,
        best_iteration: 4,
        model_path: "archive/fold_0.txt".into(),
        sha256: "checksum".into(),
    }];
    let input = |name, parent_ids, report| CreateLgbmFactorInput {
        name,
        description: Some("walk forward"),
        parent_ids,
        train_min_list_days: 30,
        input_factors: &snapshots,
        model_artifacts: &artifacts,
        report,
    };

    assert!(matches!(
        store.create_lgbm_factor(input(Some("Invalid"), &parents, &combo)),
        Err(FactorStoreError::InvalidInput(_))
    ));
    assert!(matches!(
        store.create_lgbm_factor(input(Some("missing_parent"), &[999], &combo)),
        Err(FactorStoreError::InvalidInput(_))
    ));
    let (factor, eval_id) = store
        .create_lgbm_factor(input(Some("lgbm_v1"), &parents, &combo))
        .unwrap();
    assert_eq!(factor.kind, FactorKind::Lgbm);
    assert_eq!(factor.status, FactorStatus::Evaluated);
    assert_eq!(factor.source, FactorSource::Manual);
    assert_eq!(factor.parent_ids, parents);
    assert!(factor.expr_toml.is_empty());
    let listed = store.list_factors(&query).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].factor.id, factor.id);
    assert_eq!(listed[0].eval.as_ref().unwrap().id, eval_id);
    let page = store.list_factors_page(&query).unwrap();
    assert_eq!(page.total, 1);
    assert_eq!(page.items[0].factor.id, factor.id);
    assert_eq!(page.status_counts.total, 3);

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
    assert_eq!(spec.model_artifacts, artifacts);
    assert_eq!(spec.folds, combo.folds);
    assert_eq!(spec.feature_importance, combo.feature_importance);
    let full = store.get_factor_full_detail("lgbm_v1").unwrap();
    assert_eq!(full.evals[0].summary.id, eval_id);
    assert_eq!(full.evals[0].detail.yearly_breakdown[0].year, 2025);
    assert_eq!(full.lgbm_spec.unwrap().model_artifacts, artifacts);

    assert!(matches!(
        store.create_lgbm_factor(input(Some("lgbm_v1"), &parents, &combo)),
        Err(FactorStoreError::DuplicateName { existing_id, .. }) if existing_id == factor.id
    ));
    assert!(matches!(
        store.create_lgbm_factor(input(None, &parents, &combo)),
        Err(FactorStoreError::DuplicateExprHash { existing_id, .. }) if existing_id == factor.id
    ));
    let lgbm_parent = [factor.id];
    assert!(matches!(
        store.create_lgbm_factor(input(None, &lgbm_parent, &combo)),
        Err(FactorStoreError::InvalidInput(_))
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
        Err(FactorStoreError::NotFound(_))
    ));
    assert_eq!(store.list_factors(&query).unwrap().len(), 1);
}

fn mining_run(store: &FactorStore) -> i64 {
    store
        .create_mining_run(CreateMiningRunInput {
            model: "mock",
            endpoint: "http://localhost",
            config_hash: "hash",
            config_toml: "",
        })
        .unwrap()
        .id
}

#[test]
fn v3_migration_preserves_runs_with_empty_conversations() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    let run_id = mining_run(store);
    let run = store.get_mining_run(run_id).unwrap();
    let conn = Connection::open(store.path()).unwrap();
    conn.execute_batch(
        "DROP TABLE mining_messages;
         DROP INDEX idx_mining_attempts_canonical;
         DROP INDEX idx_mining_attempts_canon_global;
         ALTER TABLE mining_attempts DROP COLUMN canonical_hash;
         DROP TABLE factor_lgbm_specs;
         DROP INDEX idx_factors_canonical_hash;
         ALTER TABLE factors DROP COLUMN canonical_hash;
         ALTER TABLE factors DROP COLUMN source_model;
         ALTER TABLE factors DROP COLUMN kind;
         DELETE FROM schema_migrations WHERE namespace = 'factor' AND version > 3;",
    )
    .unwrap();
    assert_eq!(factor_version(&conn), 3);
    assert!(store.list_mining_messages(run_id).unwrap().is_empty());
    assert_eq!(factor_version(&conn), CURRENT_DB_VERSION);
    assert_eq!(store.get_mining_run(run_id).unwrap(), run);
}

#[test]
fn mining_messages_round_trip_by_sequence_then_id() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    assert!(store.list_mining_messages(1).unwrap().is_empty());
    assert!(!store.path().exists());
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
    let fixture = Fixture::new();
    let store = &fixture.store;
    assert!(store.list_recent_mining_attempts(2).unwrap().is_empty());
    assert!(!store.path().exists());
    let first_run = mining_run(store);
    let second_run = mining_run(store);
    assert!(store.list_recent_mining_attempts(2).unwrap().is_empty());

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
        store.list_recent_mining_attempts(1).unwrap(),
        [early_candidate.clone(), late_candidate.clone()]
    );
    assert_eq!(
        store.list_recent_mining_attempts(2).unwrap(),
        [
            other_run.clone(),
            early_candidate.clone(),
            late_candidate.clone()
        ]
    );
    assert_eq!(
        store.list_recent_mining_attempts(usize::MAX).unwrap(),
        [older, other_run, early_candidate, late_candidate]
    );
    assert!(store.list_recent_mining_attempts(0).unwrap().is_empty());
}

#[test]
fn frequent_rejected_factors_ranks_llm_rejections_by_hash_duplicates() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    assert!(store.list_frequent_rejected_factors(2).unwrap().is_empty());
    assert!(!store.path().exists());
    let run_id = mining_run(store);
    let create = |expr, source, new_status| {
        let record = store
            .create_factor(CreateFactorInput {
                name: None,
                expr_toml: &formula("signal", expr),
                description: None,
                parents: &[],
                source,
                source_model: None,
            })
            .unwrap();
        if new_status == FactorStatus::Accepted {
            store
                .save_factor_eval(&record.id.to_string(), &report(&record, "000300.SH"))
                .unwrap();
        }
        status(store, &record.id.to_string(), new_status).unwrap()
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
                raw_expr_toml: &factor.expr_toml,
                repair_count: 0,
                outcome,
                diagnostic_json: "{}",
            })
            .unwrap();
    }
    let entry = |factor: FactorRecord, dup_count, reason: &str| RejectedAvoidEntry {
        factor_id: factor.id,
        expr_toml: factor.expr_toml,
        dup_count,
        reason: reason.into(),
    };
    let expected = [
        entry(repeated, 2, "quality_failed"),
        entry(no_attempts, 0, "rejected"),
        entry(correlated, 0, "too_correlated"),
    ];
    assert_eq!(store.list_frequent_rejected_factors(3).unwrap(), expected);
    assert_eq!(
        store.list_frequent_rejected_factors(1).unwrap(),
        expected[..1]
    );
    assert!(store.list_frequent_rejected_factors(0).unwrap().is_empty());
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

fn mining_factor(store: &FactorStore, expr: &str, state: FactorStatus) -> FactorRecord {
    let factor = store
        .create_factor(CreateFactorInput {
            name: None,
            expr_toml: &format!("[steps]\noutput = '{expr}'"),
            description: None,
            parents: &[],
            source: FactorSource::Llm,
            source_model: None,
        })
        .unwrap();
    let target = factor.id.to_string();
    if state == FactorStatus::Accepted {
        store
            .save_factor_eval(&target, &report(&factor, "000300.SH"))
            .unwrap();
    }
    status(store, &target, state).unwrap()
}

fn mining_attempt(
    store: &FactorStore,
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
            raw_expr_toml: &factor.expr_toml,
            repair_count: 0,
            outcome,
            diagnostic_json,
        })
        .unwrap();
}

#[test]
fn rejected_factors_rotate_across_dataset_families() {
    let fixture = Fixture::new();
    let store = &fixture.store;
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
    .map(|expr| mining_factor(store, expr, FactorStatus::Rejected));
    for (i, index) in [5, 5, 6, 6, 7, 2].into_iter().enumerate() {
        mining_attempt(store, run, i, &factors[index], MiningOutcome::HashDup, "{}");
    }
    let ids = store
        .list_frequent_rejected_factors(7)
        .unwrap()
        .into_iter()
        .map(|e| e.factor_id)
        .collect::<Vec<_>>();
    assert_eq!(ids, [6, 2, 4, 3, 1, 0, 5].map(|i| factors[i].id));
}

#[test]
fn crowded_factors_count_only_correlated_conflicts_with_accepted_factors() {
    let fixture = Fixture::new();
    let store = &fixture.store;
    assert!(store.list_crowded_accepted_factors(1).unwrap().is_empty());
    let run = mining_run(store);
    let [a, b, c] =
        ["open", "high", "low"].map(|expr| mining_factor(store, expr, FactorStatus::Accepted));
    let rejected = mining_factor(store, "close", FactorStatus::Rejected);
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
        expr_toml: factor.expr_toml,
        blocked_count,
    });
    assert_eq!(store.list_crowded_accepted_factors(10).unwrap(), expected);
    assert_eq!(
        store.list_crowded_accepted_factors(1).unwrap(),
        expected[..1]
    );
    assert!(store.list_crowded_accepted_factors(0).unwrap().is_empty());
}

#[test]
fn v8_backfills_non_unique_canonical_history_and_repairs_raw_migrations() {
    use qsuite_factor::{FactorSpec, check_factor};
    use qsuite_storage::sqlite::migrate;
    for raw in [false, true] {
        let fixture = Fixture::new();
        std::fs::create_dir_all(&fixture.dir).unwrap();
        let store = &fixture.store;
        let mut db = Connection::open(store.path()).unwrap();
        migrate(&mut db, "factor", &FACTOR_MIGRATIONS[..7]).unwrap();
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
            VALUES (1,'model','endpoint','hash','config','completed','a','b');").unwrap();
        db.execute("INSERT INTO mining_attempts (run_id,round_no,candidate_index,expr_hash,raw_expr_toml,outcome,diagnostic_json,created_at) VALUES
            (1,1,0,?1,?2,'quality_failed','{}','a'),
            (1,1,1,'fallback','[','complexity_exceeded','{}','a'),
            (1,1,2,NULL,'[','parse_error','{}','a')", [&ca.expr_hash, a]).unwrap();
        if raw {
            migrate(&mut db, "factor", FACTOR_MIGRATIONS).unwrap();
        } else {
            migrate_factor_schema(&mut db).unwrap();
        }
        let history = store
            .lookup_canonical_history(&[&ca.canonical_hash])
            .unwrap();
        assert_eq!(factor_version(&db), 8);
        assert_eq!(
            history[&ca.canonical_hash]
                .iter()
                .map(|e| e.factor_id)
                .collect::<Vec<_>>(),
            [Some(2), Some(1)]
        );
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
        assert!(store.list_frequent_rejected_factors(10).unwrap().is_empty());
    }
}
