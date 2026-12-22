use qsuite_factor_service::{
    CURRENT_DB_VERSION, CreateFactorCmd, CreateFactorOutcome, CreateStudyInput, DuplicatePolicy,
    FactorCreateOrigin, FactorDefinition, FactorEvalSummary, FactorService, ListFactorsQuery,
    PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use rusqlite::Connection;
use std::path::PathBuf;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn evaluations_keep_their_benchmark_across_idempotent_opens() {
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "qsuite-factor-service-benchmark-{}",
        std::process::id()
    )));
    std::fs::create_dir(&fixture.0).unwrap();
    let store = FactorService::open_pool_default(fixture.0.join("factors.db")).unwrap();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "benchmark",
            description: "",
            universe: "000905.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "train".into(),
                start_date: "2020-01-01".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap();
    let create_factor = |name: &str, expr_toml: &str| {
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, expr_toml).unwrap();
        let outcome = store
            .create_factor(CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some(name),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: DuplicatePolicy::RejectExisting,
            })
            .unwrap();
        match outcome {
            CreateFactorOutcome::Created { factor }
            | CreateFactorOutcome::ReusedExisting { factor, .. } => store
                .attach_factor_to_study(
                    study.id,
                    factor.id,
                    qsuite_factor_service::StudyFactorOrigin::Manual,
                )
                .unwrap(),
        }
    };
    let factor = create_factor("stored", "[steps]\noutput = 'close'");
    let conn = Connection::open(store.path()).unwrap();
    conn.execute(
        "INSERT INTO factor_evals (
           factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
           universe,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
           param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,
           ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,
           limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,
           suspended_blocked_count,detail_json,evaluated_at
         ) VALUES (
           ?1,'stored_hash','2025-01-02','2025-01-02','2025-01-02',1,
           '000905.SH',60,'market','open',0.08,0,10000,1,
           '{}',0,0,0,0,0,0,0,0,0,0,0,0,0,0,'{}','2025-01-02'
         )",
        [factor.id],
    )
    .unwrap();

    conn.execute(
        "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?,?,1,?)",
        [study.id, factor.id, conn.last_insert_rowid()],
    )
    .unwrap();
    let check_eval = |expected| {
        let detail = store.get_factor_detail("stored").unwrap();
        let rows = store.list_factors(&ListFactorsQuery::default()).unwrap();
        for eval in [&detail.evals[0], rows[0].eval.as_ref().unwrap()] {
            assert_eq!(eval.benchmark, expected);
            assert_eq!(eval.universe, "000905.SH");
            assert_eq!(eval.eval_config_hash, "stored_hash");
        }
        let mut legacy = serde_json::to_value(&detail.evals[0]).unwrap();
        legacy.as_object_mut().unwrap().remove("benchmark");
        let legacy: FactorEvalSummary = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy.benchmark, "000300.SH");
    };
    check_eval("000300.SH");
    let migration_version = || {
        conn.query_row(
            "SELECT max(version) FROM schema_migrations WHERE namespace = 'factor'",
            [],
            |row| row.get::<_, i32>(0),
        )
        .unwrap()
    };
    assert_eq!(migration_version(), CURRENT_DB_VERSION);

    conn.execute("UPDATE factor_evals SET benchmark='000852.SH'", [])
        .unwrap();
    create_factor("second", "[steps]\noutput = 'open'");
    check_eval("000852.SH");
    assert_eq!(migration_version(), CURRENT_DB_VERSION);
}
