use qsuite_core::{MarketDomain, TradeDate};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateMiningArenaInput, CreateStudyInput,
    DuplicatePolicy, FactorCreateOrigin, FactorDefinition, FactorKind, FactorPage, FactorRecord,
    FactorService, FactorServiceError, FactorSortField, FactorStatus, FactorStatusCounts,
    HoldoutCombinePolicy, ListFactorsQuery, PhaseKind, StudyFactorOrigin, StudyPhaseBinding,
    StudyRecord, StudySegmentInput, StudySignalRole, UpdateFactorInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary, NeutralizeMode,
    PortfolioMetrics, ResearchMetrics, YearlyMetrics,
};
use rusqlite::{Connection, params};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Fixture {
    dir: PathBuf,
    store: FactorService,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(1);
        let seq = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "qsuite-status-filter-{tag}-{}-{seq}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let store = FactorService::open_pool_default(dir.join("factors.db")).unwrap();
        Self { dir, store }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

const ALL_STATUSES: [Option<FactorStatus>; 5] = [
    None,
    Some(FactorStatus::Draft),
    Some(FactorStatus::Evaluated),
    Some(FactorStatus::Accepted),
    Some(FactorStatus::Rejected),
];

fn count_for_status(counts: &FactorStatusCounts, status: Option<FactorStatus>) -> usize {
    match status {
        None => counts.total,
        Some(FactorStatus::Draft) => counts.draft,
        Some(FactorStatus::Evaluated) => counts.evaluated,
        Some(FactorStatus::Accepted) => counts.accepted,
        Some(FactorStatus::Rejected) => counts.rejected,
    }
}

fn assert_status_counts_consistent(page: &FactorPage, status: Option<FactorStatus>, ctx: &str) {
    let sc = &page.status_counts;
    assert_eq!(
        sc.draft + sc.evaluated + sc.accepted + sc.rejected,
        sc.total,
        "{ctx}: status_counts partition must sum to total ({sc:?})"
    );
    let expected = count_for_status(sc, status);
    assert_eq!(
        page.total, expected,
        "{ctx}: page.total ({}) != status_counts.{status:?} ({expected}), counts={sc:?}",
        page.total
    );
    assert_eq!(
        page.items.len(),
        page.total,
        "{ctx}: items.len() ({}) != page.total ({})",
        page.items.len(),
        page.total
    );
    if let Some(expected_status) = status {
        for item in &page.items {
            assert_eq!(
                item.factor.status, expected_status,
                "{ctx}: factor #{} has status {:?}, expected {:?}",
                item.factor.id, item.factor.status, expected_status
            );
        }
    }
}

fn create_study(store: &FactorService, name: &str) -> StudyRecord {
    store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name,
            description: "status filter consistency study",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2020-01-02".into(),
                    end_date: Some("2023-12-31".into()),
                },
                StudySegmentInput {
                    name: "Val".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-12-31".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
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
        .unwrap()
}

fn create_expr_factor(
    store: &FactorService,
    market: MarketDomain,
    name: &str,
    output: &str,
) -> FactorRecord {
    let toml = format!("[steps]\noutput = \"{output}\"\n");
    let checked = qsuite_factor::compile_expr(market, &toml).unwrap();
    match store
        .create_factor(CreateFactorCmd {
            market,
            name: Some(name),
            description: Some("test factor"),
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
        CreateFactorOutcome::ReusedExisting { .. } => panic!("unexpected duplicate for {name}"),
    }
}

fn make_eval_report(
    factor: &FactorRecord,
    hash: &str,
    universe: &str,
    fee_bps: f64,
    margin_bps: f64,
    start: &str,
    end: &str,
) -> FactorEvalReport {
    FactorEvalReport {
        scope_coverage: None,
        expr_hash: factor.expr_hash.clone(),
        eval_config_hash: hash.to_owned(),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            data_latest_date: "2024-12-31".parse::<TradeDate>().unwrap(),
            start_date: start.parse::<TradeDate>().unwrap(),
            end_date: end.parse::<TradeDate>().unwrap(),
            trading_days: 240,
            warmup_days: 5,
            universe: universe.to_owned(),
            benchmark: "000300.SH".to_owned(),
            min_list_days: 60,
            neutralize: NeutralizeMode::Industry,
            exec_price: ExecPriceMode::Open,
            fee_bps,
            truncation: 0.08,
            decay: 0,
            booksize: 1.0,
            ic_horizon: 1,
            quantiles: false,
        },
        ic: IcSummary {
            periods: 100,
            mean: Some(0.03),
            std: Some(0.05),
            ir: Some(0.6),
            annualized_ir: Some(9.0),
            t_stat: Some(6.0),
            win_rate: Some(0.6),
        },
        rank_ic: IcSummary {
            periods: 100,
            mean: Some(0.04),
            std: Some(0.05),
            ir: Some(0.8),
            annualized_ir: Some(12.0),
            t_stat: Some(8.0),
            win_rate: Some(0.65),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 0.1,
            total_excess_return: 0.12,
            ann_excess_return: 0.11,
            ann_raw_return: 0.14,
            ann_excess_vol: Some(0.06),
            ir: Some(1.8),
            max_drawdown: -0.04,
            max_dd_days: 10,
            calmar: Some(2.7),
            win_days_ratio: 0.55,
            fitness: Some(2.1),
            avg_long_count: 50.0,
            avg_pool_count: 1000.0,
            one_sided_turnover: Some(0.15),
            two_sided_turnover: Some(0.30),
            margin_bps: Some(margin_bps),
        },
        constraints: ConstraintStats::default(),
        research: Some(ResearchMetrics {
            rank_ic_5d: Some(0.045),
            top5_ann_excess_5d: Some(0.12),
            top5_one_sided_turnover_5d: Some(0.18),
            ..Default::default()
        }),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::<YearlyMetrics>::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

fn insert_non_expr_factor(
    db: &Connection,
    market: &str,
    kind: &str,
    source: &str,
    name: &str,
) -> i64 {
    db.execute(
        "INSERT INTO factors(market,kind,name,expr_hash,source,created_at,updated_at)
         VALUES(?1,?2,?3,?4,?5,'2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
        params![market, kind, name, format!("hash_{market}_{name}"), source],
    )
    .unwrap();
    db.last_insert_rowid()
}

struct RawEvalSpec<'a> {
    factor_id: i64,
    market: &'a str,
    hash: &'a str,
    universe: &'a str,
    fee_bps: f64,
    margin_bps: f64,
    evaluated_at: &'a str,
}

fn insert_raw_eval(db: &Connection, spec: RawEvalSpec<'_>) -> i64 {
    db.execute(
        "INSERT INTO factor_evals(
            factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,
            trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,
            ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,
            ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,
            margin_bps,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,
            suspended_blocked_count,detail_json,evaluated_at)
         VALUES(?1,?2,?3,'1d',?4,'2024-12-31','2020-01-02','2023-12-31',200,?5,'000300.SH',60,'industry','open',
                0.08,0,1.0,1,'{}',100,0.1,0.1,0.1,0.1,1.5,2.0,-0.05,10,0.55,50,1000,?6,0,0,0,0,'{}',?7)",
        params![
            spec.factor_id,
            spec.hash,
            spec.market,
            spec.fee_bps,
            spec.universe,
            spec.margin_bps,
            spec.evaluated_at
        ],
    )
    .unwrap();
    db.last_insert_rowid()
}

fn insert_arena_membership(
    db: &Connection,
    arena_id: i64,
    factor_id: i64,
    eval_id: i64,
    status: &str,
    origin: &str,
) {
    db.execute(
        "INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
         VALUES(?1,?2,?3,?4,?5,'2024-06-01T00:00:00Z','2024-06-01T00:00:00Z')",
        params![arena_id, factor_id, eval_id, status, origin],
    )
    .unwrap();
}

#[test]
fn global_and_arena_status_filters_match_status_counts_across_all_axes() {
    let f = Fixture::new("global_arena");
    let s = &f.store;
    let db = Connection::open(f.dir.join("factors.db")).unwrap();

    // cn_a factors:
    // 1) expr_no_eval: 0 evals, no arena membership
    // 2) expr_multi_eval: 3 evals with different fee_bps (0.0 & 15.0) + universes, in arena_a(accepted) & arena_b(rejected)
    // 3) expr_rejected_in_a: 1 eval, in arena_a(rejected)
    // 4) gru_in_a: 2 evals with different fee_bps, in arena_a(accepted) & arena_b(accepted)
    // 5) lgbm_global: 1 eval, not in any arena
    let f_no_eval = create_expr_factor(s, MarketDomain::CnA, "expr_no_eval", "close");
    let f_multi = create_expr_factor(s, MarketDomain::CnA, "expr_multi_eval", "open");
    let f_rej = create_expr_factor(s, MarketDomain::CnA, "expr_rej_a", "high");
    let f_gru = insert_non_expr_factor(&db, "cn_a", "gru", "gru", "gru_in_a");
    let f_lgbm = insert_non_expr_factor(&db, "cn_a", "lgbm", "combine", "lgbm_global");

    // crypto factors:
    // 6) crypto_no_eval: 0 evals
    // 7) crypto_in_arena: 1 eval, in arena_crypto(accepted)
    let f_crypto_no_eval = create_expr_factor(s, MarketDomain::Crypto, "crypto_no_eval", "close");
    let f_crypto_acc = create_expr_factor(s, MarketDomain::Crypto, "crypto_acc", "volume");

    let arena_a = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "arena_a",
            description: "cn_a primary",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-12-31",
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();
    let arena_b = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 15.0,
            name: "arena_b",
            description: "cn_a net-15",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2023-12-31",
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();
    let arena_crypto = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 6.0,
            name: "arena_crypto",
            description: "crypto perp",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2024-12-31",
            max_two_sided_turnover: None,
            min_margin_bps: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();

    // Save multiple evals with different fee_bps & universes.
    let (_, eval_multi_0) = s
        .save_factor_eval_in_arena(
            arena_a.id,
            &f_multi.id.to_string(),
            &make_eval_report(
                &f_multi,
                "m_fee0",
                "all-stock",
                0.0,
                12.0,
                "2020-01-02",
                "2023-12-31",
            ),
        )
        .unwrap();
    let (_, eval_multi_15) = s
        .save_factor_eval_in_arena(
            arena_b.id,
            &f_multi.id.to_string(),
            &make_eval_report(
                &f_multi,
                "m_fee15",
                "all-stock",
                15.0,
                4.0,
                "2020-01-02",
                "2023-12-31",
            ),
        )
        .unwrap();
    // Extra hs300 eval for f_multi (latest evaluated_at, tests multiple evals per factor without duplication).
    insert_raw_eval(
        &db,
        RawEvalSpec {
            factor_id: f_multi.id,
            market: "cn_a",
            hash: "m_hs300",
            universe: "hs300",
            fee_bps: 0.0,
            margin_bps: 9.0,
            evaluated_at: "2099-06-01T00:00:00Z",
        },
    );
    let (_, eval_rej) = s
        .save_factor_eval_in_arena(
            arena_a.id,
            &f_rej.id.to_string(),
            &make_eval_report(
                &f_rej,
                "rej_fee0",
                "all-stock",
                0.0,
                2.0,
                "2020-01-02",
                "2023-12-31",
            ),
        )
        .unwrap();
    let eval_gru_0 = insert_raw_eval(
        &db,
        RawEvalSpec {
            factor_id: f_gru,
            market: "cn_a",
            hash: "gru_fee0",
            universe: "all-stock",
            fee_bps: 0.0,
            margin_bps: 15.0,
            evaluated_at: "2024-05-01T00:00:00Z",
        },
    );
    let eval_gru_15 = insert_raw_eval(
        &db,
        RawEvalSpec {
            factor_id: f_gru,
            market: "cn_a",
            hash: "gru_fee15",
            universe: "all-stock",
            fee_bps: 15.0,
            margin_bps: 7.0,
            evaluated_at: "2099-06-02T00:00:00Z",
        },
    );
    insert_raw_eval(
        &db,
        RawEvalSpec {
            factor_id: f_lgbm,
            market: "cn_a",
            hash: "lgbm_fee15",
            universe: "all-stock",
            fee_bps: 15.0,
            margin_bps: 10.0,
            evaluated_at: "2099-06-03T00:00:00Z",
        },
    );
    let eval_crypto = insert_raw_eval(
        &db,
        RawEvalSpec {
            factor_id: f_crypto_acc.id,
            market: "crypto",
            hash: "crypto_fee6",
            universe: "BTCUSDT-PERP.BINANCE",
            fee_bps: 6.0,
            margin_bps: 8.0,
            evaluated_at: "2099-06-04T00:00:00Z",
        },
    );

    // Attach factors to arenas with mixed accepted/rejected statuses & cross-arena overlap.
    insert_arena_membership(&db, arena_a.id, f_multi.id, eval_multi_0, "accepted", "llm");
    insert_arena_membership(&db, arena_a.id, f_rej.id, eval_rej, "rejected", "llm");
    insert_arena_membership(&db, arena_a.id, f_gru, eval_gru_0, "accepted", "gru");
    // Same factor f_multi is Rejected in arena_b while Accepted in arena_a.
    insert_arena_membership(
        &db,
        arena_b.id,
        f_multi.id,
        eval_multi_15,
        "rejected",
        "llm",
    );
    insert_arena_membership(&db, arena_b.id, f_gru, eval_gru_15, "accepted", "gru");
    insert_arena_membership(
        &db,
        arena_crypto.id,
        f_crypto_acc.id,
        eval_crypto,
        "accepted",
        "llm",
    );

    // 1. Exhaustive pure-global matrix (arena_id = None):
    //    market x kind/kinds x status.
    let kind_filters: [(&str, Option<FactorKind>, Vec<FactorKind>); 5] = [
        ("all", None, vec![]),
        ("kind=expr", Some(FactorKind::Expr), vec![]),
        ("kind=gru", Some(FactorKind::Gru), vec![]),
        (
            "kinds=expr,gru,expr",
            None,
            vec![FactorKind::Expr, FactorKind::Gru, FactorKind::Expr],
        ),
        ("kinds=expr", None, vec![FactorKind::Expr]),
    ];
    for market in [None, Some("cn_a"), Some("crypto")] {
        for (kind_tag, kind, kinds) in &kind_filters {
            for status in ALL_STATUSES {
                let page = s
                    .list_global_factors_page(&ListFactorsQuery {
                        market: market.map(str::to_owned),
                        kind: *kind,
                        kinds: kinds.clone(),
                        status,
                        limit: 200,
                        ..Default::default()
                    })
                    .unwrap();
                let ctx = format!("global market={market:?} {kind_tag} status={status:?}");
                assert_status_counts_consistent(&page, status, &ctx);
                assert_eq!(page.status_counts.draft, page.status_counts.total, "{ctx}");
                assert_eq!(page.status_counts.evaluated, 0, "{ctx}");
                assert_eq!(page.status_counts.accepted, 0, "{ctx}");
                assert_eq!(page.status_counts.rejected, 0, "{ctx}");
            }
        }
    }

    // Spot-check exact Item 67 regression (cn_a + status=draft + 0-eval factor included).
    let cn_draft = s
        .list_global_factors_page(&ListFactorsQuery {
            market: Some("cn_a".into()),
            status: Some(FactorStatus::Draft),
            limit: 200,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(cn_draft.total, 5);
    assert_eq!(cn_draft.status_counts.draft, 5);
    assert!(
        cn_draft
            .items
            .iter()
            .any(|i| i.factor.id == f_no_eval.id && i.eval.is_none())
    );
    assert!(
        !cn_draft
            .items
            .iter()
            .any(|i| i.factor.id == f_crypto_no_eval.id)
    );

    // Spot-check kinds=expr,gru excludes lgbm in both total and status_counts.
    let cn_expr_gru_draft = s
        .list_global_factors_page(&ListFactorsQuery {
            market: Some("cn_a".into()),
            kinds: vec![FactorKind::Expr, FactorKind::Gru],
            status: Some(FactorStatus::Draft),
            limit: 200,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(cn_expr_gru_draft.total, 4);
    assert_eq!(cn_expr_gru_draft.status_counts.draft, 4);
    assert!(
        !cn_expr_gru_draft
            .items
            .iter()
            .any(|i| i.factor.id == f_lgbm)
    );

    // 2. Verify PR #265 rank_once path (has_bounds && arena_id.is_none() && sort != Id) works with status filter.
    let mut ranked_q = ListFactorsQuery {
        market: Some("cn_a".into()),
        status: Some(FactorStatus::Draft),
        sort: FactorSortField::Fitness,
        limit: 1,
        ..Default::default()
    };
    ranked_q.research.min_margin_bps = Some(8.0);
    let ranked_draft = s.list_global_factors_page(&ranked_q).unwrap();
    // Matching latest evals with margin_bps >= 8: f_multi (hs300, 9.0) and f_lgbm (10.0) => total=2.
    assert_eq!(ranked_draft.total, 2);
    assert_eq!(ranked_draft.items.len(), 1);
    assert_eq!(ranked_draft.status_counts.draft, 5);

    // Out-of-range page on rank_once preserves unpaginated total and full status_counts.
    ranked_q.offset = 50;
    let ranked_draft_empty = s.list_global_factors_page(&ranked_q).unwrap();
    assert_eq!(ranked_draft_empty.total, 2);
    assert!(ranked_draft_empty.items.is_empty());
    assert_eq!(ranked_draft_empty.status_counts, ranked_draft.status_counts);

    // rank_once with non-draft status without arena short-circuits cleanly to total=0.
    ranked_q.offset = 0;
    ranked_q.status = Some(FactorStatus::Accepted);
    let ranked_acc = s.list_global_factors_page(&ranked_q).unwrap();
    assert_eq!(ranked_acc.total, 0);
    assert!(ranked_acc.items.is_empty());
    assert_eq!(ranked_acc.status_counts.accepted, 0);
    assert_eq!(ranked_acc.status_counts.draft, 5);

    // 3. Reject conflicting kind + kinds on global path (parity with study path).
    let conflict = s
        .list_global_factors_page(&ListFactorsQuery {
            kind: Some(FactorKind::Expr),
            kinds: vec![FactorKind::Gru],
            ..Default::default()
        })
        .unwrap_err();
    assert!(matches!(conflict, FactorServiceError::InvalidInput(_)));

    // 4. Exhaustive arena-scoped matrix:
    //    arena_id (arena_a, arena_b, arena_crypto, missing 999999) x market (None, matching, mismatched) x kind/kinds x status.
    for arena_id in [arena_a.id, arena_b.id, arena_crypto.id, 999_999] {
        for market in [None, Some("cn_a"), Some("crypto")] {
            for (kind_tag, kind, kinds) in &kind_filters {
                for status in ALL_STATUSES {
                    let page = s
                        .list_global_factors_page(&ListFactorsQuery {
                            arena_id: Some(arena_id),
                            market: market.map(str::to_owned),
                            kind: *kind,
                            kinds: kinds.clone(),
                            status,
                            limit: 200,
                            ..Default::default()
                        })
                        .unwrap();
                    let ctx =
                        format!("arena={arena_id} market={market:?} {kind_tag} status={status:?}");
                    assert_status_counts_consistent(&page, status, &ctx);
                }
            }
        }
    }

    // Spot-check mismatched market + arena_a yields 0 in BOTH total and status_counts.
    let mismatched = s
        .list_global_factors_page(&ListFactorsQuery {
            arena_id: Some(arena_a.id),
            market: Some("crypto".into()),
            status: Some(FactorStatus::Accepted),
            limit: 200,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(mismatched.total, 0);
    assert_eq!(mismatched.status_counts, FactorStatusCounts::default());

    // Spot-check arena_a filtered by kind=expr: 1 accepted (f_multi), 1 rejected (f_rej).
    let arena_a_expr_acc = s
        .list_global_factors_page(&ListFactorsQuery {
            arena_id: Some(arena_a.id),
            market: Some("cn_a".into()),
            kind: Some(FactorKind::Expr),
            status: Some(FactorStatus::Accepted),
            limit: 200,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(arena_a_expr_acc.total, 1);
    assert_eq!(arena_a_expr_acc.items[0].factor.id, f_multi.id);
    assert_eq!(
        arena_a_expr_acc.items[0].eval.as_ref().unwrap().id,
        eval_multi_0
    );
    assert_eq!(arena_a_expr_acc.status_counts.total, 2);
    assert_eq!(arena_a_expr_acc.status_counts.accepted, 1);
    assert_eq!(arena_a_expr_acc.status_counts.rejected, 1);
}

#[test]
fn study_status_filters_match_status_counts_across_all_statuses_roles_and_multi_evals() {
    let f = Fixture::new("study");
    let s = &f.store;
    let db = Connection::open(f.dir.join("factors.db")).unwrap();
    let study = create_study(s, "study_status_consistency");

    // Create factors covering all 4 statuses, 0-eval draft/rejected, multi-eval / multi-fee_bps, and 3 kinds.
    let f_draft_no_eval = create_expr_factor(s, MarketDomain::CnA, "s_draft_no_eval", "close");
    let f_eval = create_expr_factor(s, MarketDomain::CnA, "s_evaluated", "open");
    let f_acc_multi = create_expr_factor(s, MarketDomain::CnA, "s_acc_multi_fee", "high");
    let f_rej_no_eval = create_expr_factor(s, MarketDomain::CnA, "s_rej_no_eval", "low");
    let f_gru_acc = insert_non_expr_factor(&db, "cn_a", "gru", "gru", "s_gru_acc");
    let f_lgbm_draft = insert_non_expr_factor(&db, "cn_a", "lgbm", "combine", "s_lgbm_draft");

    // Attach all to study.
    for factor_id in [
        f_draft_no_eval.id,
        f_eval.id,
        f_acc_multi.id,
        f_rej_no_eval.id,
    ] {
        s.attach_factor_to_study(study.id, factor_id, StudyFactorOrigin::Manual)
            .unwrap();
    }
    db.execute(
        "INSERT INTO study_factors(study_id,factor_id,origin,status,added_at,updated_at)
         VALUES(?1,?2,'mined','accepted','2024-01-01T00:00:00Z','2024-01-01T00:00:00Z'),
               (?1,?3,'combined','draft','2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
        params![study.id, f_gru_acc, f_lgbm_draft],
    )
    .unwrap();

    // f_eval: save eval in segment 1 -> automatically transitions Draft -> Evaluated.
    s.save_factor_eval_in_study(
        study.id,
        Some(1),
        &f_eval.id.to_string(),
        &make_eval_report(
            &f_eval,
            "s_eval_1",
            "all-stock",
            15.0,
            5.0,
            "2020-01-02",
            "2023-12-31",
        ),
    )
    .unwrap();

    // f_acc_multi: save 2 evals with different fee_bps (0.0 & 15.0) + mark Accepted.
    s.save_factor_eval_in_study(
        study.id,
        Some(1),
        &f_acc_multi.id.to_string(),
        &make_eval_report(
            &f_acc_multi,
            "s_acc_fee0",
            "all-stock",
            0.0,
            10.0,
            "2020-01-02",
            "2023-12-31",
        ),
    )
    .unwrap();
    s.save_factor_eval_in_study(
        study.id,
        Some(1),
        &f_acc_multi.id.to_string(),
        &make_eval_report(
            &f_acc_multi,
            "s_acc_fee15",
            "all-stock",
            15.0,
            6.0,
            "2020-01-02",
            "2023-12-31",
        ),
    )
    .unwrap();
    s.update_factor_in_study(
        study.id,
        UpdateFactorInput {
            target: &f_acc_multi.id.to_string(),
            status: Some(FactorStatus::Accepted),
            name: None,
            description: None,
            status_note: Some(Some("accepted multi fee")),
        },
    )
    .unwrap();

    // f_rej_no_eval: mark Rejected with 0 evals.
    s.update_factor_in_study(
        study.id,
        UpdateFactorInput {
            target: &f_rej_no_eval.id.to_string(),
            status: Some(FactorStatus::Rejected),
            name: None,
            description: None,
            status_note: Some(Some("rejected without eval")),
        },
    )
    .unwrap();

    // Verify all combinations of segment_seq x kind/kinds x signal_role x status.
    let kind_filters: [(&str, Option<FactorKind>, Vec<FactorKind>); 4] = [
        ("all", None, vec![]),
        ("kind=expr", Some(FactorKind::Expr), vec![]),
        (
            "kinds=expr,gru",
            None,
            vec![FactorKind::Expr, FactorKind::Gru],
        ),
        ("kind=lgbm", Some(FactorKind::Lgbm), vec![]),
    ];
    for segment_seq in [None, Some(1)] {
        for (kind_tag, kind, kinds) in &kind_filters {
            for signal_role in [
                None,
                Some(StudySignalRole::Factors),
                Some(StudySignalRole::Models),
            ] {
                for status in ALL_STATUSES {
                    let page = s
                        .list_factors_page(&ListFactorsQuery {
                            study_id: Some(study.id),
                            segment_seq,
                            kind: *kind,
                            kinds: kinds.clone(),
                            signal_role,
                            status,
                            limit: 200,
                            ..Default::default()
                        })
                        .unwrap();
                    let ctx = format!(
                        "study seg={segment_seq:?} {kind_tag} role={signal_role:?} status={status:?}"
                    );
                    assert_status_counts_consistent(&page, status, &ctx);
                }
            }
        }
    }

    // Spot-check exact study status counts across all kinds:
    // draft=2 (f_draft_no_eval, f_lgbm_draft), evaluated=1 (f_eval), accepted=2 (f_acc_multi, f_gru_acc), rejected=1 (f_rej_no_eval).
    let all_study = s
        .list_factors_page(&ListFactorsQuery {
            study_id: Some(study.id),
            limit: 200,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        all_study.status_counts,
        FactorStatusCounts {
            total: 6,
            draft: 2,
            evaluated: 1,
            accepted: 2,
            rejected: 1,
        }
    );
}
