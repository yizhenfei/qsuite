#![cfg(unix)]

#[path = "common/market.rs"]
mod market;
#[path = "common/worker.rs"]
mod worker;

use qsuite_core::MarketDomain;
use qsuite_eval::NeutralizeMode;
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    CreateFactorCmd, CreateMiningArenaInput, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin,
    FactorDefinition, HoldoutCombinePolicy, PhaseKind, StudyFactorOrigin, StudyPhaseBinding,
    StudySegmentInput,
};
use qsuite_factor_types::eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, IcSummary,
    PortfolioMetrics,
};
use qsuite_jobs::{
    FactorEvalOverrides, JobManager, JobsConfig, JobsError, RawIcHorizon, SubmitFactorEval,
};
use std::{collections::BTreeMap, time::Duration};
use tokio::time::{sleep, timeout};
use worker::binary;

fn sample_study_report(expr_hash: &str) -> FactorEvalReport {
    FactorEvalReport {
        scope_coverage: None,
        research: None,
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: "study-lock-eval".to_owned(),
        param_overrides_json: "{}".to_owned(),
        config: EvalSummaryConfig {
            start_date: "2024-01-05".parse().unwrap(),
            end_date: "2024-01-15".parse().unwrap(),
            data_latest_date: "2024-01-15".parse().unwrap(),
            trading_days: 10,
            warmup_days: 1,
            universe: "all-stock".to_owned(),
            benchmark: "000300.SH".to_owned(),
            min_list_days: 0,
            neutralize: NeutralizeMode::None,
            exec_price: ExecPriceMode::Open,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        },
        ic: IcSummary {
            periods: 8,
            mean: Some(0.03),
            std: Some(0.05),
            ir: Some(0.6),
            annualized_ir: Some(2.0),
            t_stat: Some(2.5),
            win_rate: Some(0.6),
        },
        rank_ic: IcSummary {
            periods: 8,
            mean: Some(0.03),
            std: Some(0.05),
            ir: Some(0.6),
            annualized_ir: Some(2.0),
            t_stat: Some(2.5),
            win_rate: Some(0.6),
        },
        portfolio: PortfolioMetrics {
            excess_pnl: 100_000.0,
            total_excess_return: 0.05,
            ann_excess_return: 0.1,
            ann_raw_return: 0.12,
            ann_excess_vol: Some(0.05),
            ir: Some(1.1),
            max_drawdown: 0.05,
            max_dd_days: 3,
            calmar: Some(2.0),
            win_days_ratio: 0.6,
            avg_long_count: 5.0,
            avg_pool_count: 10.0,
            one_sided_turnover: Some(0.05),
            two_sided_turnover: Some(0.1),
            margin_bps: Some(15.0),
            fitness: Some(1.3),
        },
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

#[tokio::test]
async fn arena_contract_conflict_study_holdout_ic_horizon_and_legacy_5d_eval_execution() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    qsuite_storage::fs::atomic_write_str(
        &cfg_path,
        "[paths]\nhome_dir='home'\nmarket_dir='market'\n[worker]\ncompute_threads=2\nidle_timeout_secs=0\n",
    )
    .unwrap();
    market::fixture(&dir.path().join("market"), 10);
    let mut cfg = JobsConfig::new(qsuite_storage::config::resolve(Some(cfg_path)).unwrap());
    cfg.qworker_bin = binary();
    let manager = JobManager::new(cfg).unwrap();
    let fstore = manager.factor_service();

    let arena = fstore
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "eval_cov_1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ic_horizon: Some(1),
            ..Default::default()
        })
        .unwrap();

    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    let factor_id = match fstore
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("eval_cov_vol"),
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
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };

    // 1. Arena eval overriding neutralize / exec_price / min_list_days returns Conflict (factor_evals.rs:568).
    let conflict = manager
        .submit_range_factor_eval(
            &arena.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides {
                    neutralize: Some(NeutralizeMode::Market),
                    ..FactorEvalOverrides::default()
                },
            },
        )
        .unwrap_err();
    assert!(
        matches!(conflict, JobsError::Conflict(ref m) if m.contains("forbids overriding neutralize")),
        "expected Conflict for arena neutralize override, got {conflict:?}"
    );

    // 2. Study scope with holdout_audit locked segment: covers RawIcHorizon::as_positive_usize
    //    error (0 / non-int) and holdout ic_horizon override Conflict (factor_evals.rs:1002-1004, 1032).
    let study = fstore
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "eval_cov_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: "2024-01-05".into(),
                    end_date: Some("2024-01-15".into()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: "2024-01-16".into(),
                    end_date: Some("2024-01-24".into()),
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
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();
    fstore
        .attach_factor_to_study(study.id, factor_id, StudyFactorOrigin::Manual)
        .unwrap();
    let rep = sample_study_report(&checked.expr_hash);
    fstore
        .save_factor_eval_in_study(study.id, Some(1), &factor_id.to_string(), &rep)
        .unwrap();
    fstore.advance_study(&study.id.to_string()).unwrap();

    // 2a. Non-positive ic_horizon = 0 returns Invalid.
    let bad_zero = manager
        .submit_factor_eval(
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: Some(2),
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides {
                    ic_horizon: Some(
                        serde_json::from_value::<RawIcHorizon>(serde_json::json!(0)).unwrap(),
                    ),
                    ..FactorEvalOverrides::default()
                },
            },
        )
        .unwrap_err();
    assert!(matches!(bad_zero, JobsError::Invalid(ref m) if m.contains("must be positive")));

    // 2b. Non-integer ic_horizon = "5d" returns Invalid.
    let bad_str = manager
        .submit_factor_eval(
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: Some(2),
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides {
                    ic_horizon: Some(
                        serde_json::from_value::<RawIcHorizon>(serde_json::json!("5d")).unwrap(),
                    ),
                    ..FactorEvalOverrides::default()
                },
            },
        )
        .unwrap_err();
    assert!(matches!(bad_str, JobsError::Invalid(_)));

    // 2c. Holdout locked to ic_horizon=1 rejects ic_horizon=5 with Conflict.
    let holdout_conflict = manager
        .submit_factor_eval(
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: Some(2),
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides {
                    ic_horizon: Some(RawIcHorizon::from_usize(5)),
                    ..FactorEvalOverrides::default()
                },
            },
        )
        .unwrap_err();
    assert!(
        matches!(holdout_conflict, JobsError::Conflict(ref m) if m.contains("forbids evaluation config overrides")),
        "expected Conflict for holdout ic_horizon override, got {holdout_conflict:?}"
    );

    // 3. Submit two arena eval tasks, mutate the second task's queued request_json to legacy
    //    ic_horizon = 5 (simulating pre-v39 in-flight task), and execute both via local qworker
    //    to exercise both `save_factor_eval_in_arena_in` and `save_legacy_factor_eval_in_arena_in`.
    let task_1d = manager
        .submit_range_factor_eval(
            &arena.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap();
    let task_legacy_5d = manager
        .submit_range_factor_eval(
            &arena.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor_id.to_string(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap();
    manager
        .db_pool()
        .write_tx(|tx| -> qsuite_jobs::Result<()> {
            let raw: String = tx.query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [task_legacy_5d.task_id],
                |r| r.get(0),
            )?;
            let mut v: serde_json::Value = serde_json::from_str(&raw)?;
            v["eval_config"]["ic_horizon"] = serde_json::json!(5);
            tx.execute(
                "UPDATE factor_eval_tasks SET request_json = ?2 WHERE task_id = ?1",
                rusqlite::params![task_legacy_5d.task_id, serde_json::to_string(&v)?],
            )?;
            Ok(())
        })
        .unwrap();

    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(stop_rx).await }
    });

    timeout(Duration::from_secs(45), async {
        loop {
            let s1 = manager.task(task_1d.task_id).unwrap();
            let s5 = manager.task(task_legacy_5d.task_id).unwrap();
            if s1.status == qsuite_storage::tasks::TaskStatus::Completed
                && s5.status == qsuite_storage::tasks::TaskStatus::Completed
            {
                break;
            }
            assert_ne!(
                s1.status,
                qsuite_storage::tasks::TaskStatus::Failed,
                "1d eval failed: {:?}",
                s1.error_message
            );
            assert_ne!(
                s5.status,
                qsuite_storage::tasks::TaskStatus::Failed,
                "legacy 5d eval failed: {:?}",
                s5.error_message
            );
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();

    let _ = stop_tx.send(true);
    let _ = scheduler.await.unwrap();

    let evals = fstore
        .get_global_factor_detail(&factor_id.to_string())
        .unwrap()
        .evals;
    assert!(
        evals.iter().any(|e| e.ic_horizon == 1) && evals.iter().any(|e| e.ic_horizon == 5),
        "both normal 1d and legacy 5d arena evals must be archived cleanly"
    );
}
