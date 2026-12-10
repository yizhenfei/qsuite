use super::*;
use qsuite_eval::*;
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

#[test]
fn lazy_creation_and_version_checks() {
    let fixture = Fixture::new();
    let s = &fixture.store;
    assert!(s.list_factors(&Default::default()).unwrap().is_empty());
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
    assert_eq!(
        conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i32>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );
    conn.execute_batch("PRAGMA user_version=2").unwrap();
    assert_eq!(s.get_factor("a").unwrap().name.as_deref(), Some("a"));
    status(s, "a", FactorStatus::Rejected).unwrap();
    for found in [-1, 3] {
        conn.pragma_update(None, "user_version", found).unwrap();
        for error in [
            s.get_factor("a").unwrap_err(),
            status(s, "a", FactorStatus::Rejected).unwrap_err(),
        ] {
            assert_eq!(error.exit_code(), 3);
            assert_eq!(
                error,
                FactorStoreError::UnsupportedVersion {
                    found,
                    supported: 2,
                }
            );
        }
    }
    conn.execute_batch("PRAGMA user_version=0").unwrap();
    assert!(s.list_factors(&Default::default()).unwrap().is_empty());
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
