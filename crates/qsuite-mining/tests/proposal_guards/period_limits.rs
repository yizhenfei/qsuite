use super::*;

fn run_momentum(
    data: &DataStore,
    store: &FactorService,
    arena_id: i64,
    task_cap: Option<f64>,
) -> MiningAttemptRecord {
    let mut cfg = MineConfig::parse_toml(BASE_TOML).unwrap();
    cfg.quality_gate.min_ic_periods = None;
    cfg.quality_gate.min_positive_year_ratio = None;
    cfg.quality_gate.max_single_year_pnl_share = None;
    cfg.quality_gate.max_single_month_pnl_share = task_cap;
    let raw = toml::to_string(&cfg).unwrap();
    let provider = MockProvider::new(vec![
        json!({"candidates": [{
            "name": "momentum",
            "hypothesis": "price momentum",
            "expr_toml": "[steps]\noutput = 'cs_rank(ts_ret(close, 1))'"
        }]})
        .to_string(),
    ]);
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data.clone()),
        store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena_id);
    let run = miner.run(&provider, None, None).unwrap();
    let mut attempts = store.list_mining_attempts(run.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    attempts.pop().unwrap()
}

#[test]
fn task_only_monthly_cap_allows_the_next_job_to_accept_the_expression() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);
    let first = run_momentum(&data, &store, arena_id, Some(0.0));
    assert_eq!(first.outcome, MiningOutcome::QualityFailed);
    let diagnostic: Value = serde_json::from_str(&first.diagnostic_json).unwrap();
    let detail = &diagnostic["detail"];
    assert_eq!(detail["failures"], json!(["single_month_concentration"]));
    assert_eq!(detail["positive_month_ratio"], 1.0);
    assert_eq!(detail["max_single_month_pnl_share"], 1.0);
    assert!(first.factor_id.is_none());
    assert!(
        store
            .list_arena_rejection_hashes(arena_id, None, 10)
            .unwrap()
            .is_empty()
    );

    let second = run_momentum(&data, &store, arena_id, None);
    assert_eq!(second.outcome, MiningOutcome::Accepted);
    assert_eq!(second.expr_hash, first.expr_hash);
    assert!(second.factor_id.is_some());
}

#[test]
fn arena_monthly_cap_keeps_the_rejection_shared_across_jobs() {
    let tmp = Temp::new();
    let data = fixture(&tmp.0.join("data"));
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);
    store
        .update_mining_arena(
            "guards_arena",
            UpdateMiningArenaInput {
                max_single_month_pnl_share: ArenaGatePatch::Set(Some(0.8)),
                ..Default::default()
            },
        )
        .unwrap();
    let first = run_momentum(&data, &store, arena_id, Some(0.0));
    assert_eq!(first.outcome, MiningOutcome::QualityFailed);
    let diagnostic: Value = serde_json::from_str(&first.diagnostic_json).unwrap();
    assert_eq!(
        diagnostic["detail"]["failures"],
        json!(["single_month_concentration"])
    );
    let second = run_momentum(&data, &store, arena_id, None);
    assert_eq!(second.outcome, MiningOutcome::HashDup);
    assert_eq!(second.expr_hash, first.expr_hash);
}
