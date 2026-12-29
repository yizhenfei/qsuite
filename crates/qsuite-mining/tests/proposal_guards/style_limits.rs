use super::*;

#[test]
fn dry_run_and_live_mining_use_the_same_arena_and_task_limits() {
    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);
    store
        .update_mining_arena(
            "guards_arena",
            UpdateMiningArenaInput {
                max_corr_vol: Some(Some(-0.01)),
                max_abs_corr_size: Some(Some(0.20888)),
                ..Default::default()
            },
        )
        .unwrap();
    let mut cfg = MineConfig::parse_toml(BASE_TOML).unwrap();
    cfg.style_gate = StyleGateConfig {
        max_corr_vol: Some(0.4),
        max_abs_corr_vol: Some(0.21),
        max_corr_size: Some(0.09),
        ..Default::default()
    };
    cfg.llm.extra_prompt = Some("Price and volume.".into());
    let raw = toml::to_string(&cfg).unwrap();
    let dry = MineOrchestrator::for_dry_run(&store, cfg.clone(), raw.clone())
        .with_mining_arena_id(arena_id);
    let (_, opening) = dry.build_dry_run_prompt().unwrap();
    for expected in [
        "Price and volume.",
        "corr_vol <= -0.01",
        "|corr_vol| <= 0.21",
        "corr_size <= 0.09",
        "|corr_size| <= 0.20888",
    ] {
        assert!(opening.contains(expected), "{opening}");
    }
    assert!(!opening.contains("corr_vol <= 0.4"));
    let mut invalid = cfg.clone();
    invalid.style_gate.min_corr_size = Some(0.21);
    invalid.style_gate.max_corr_size = None;
    let error = MineOrchestrator::for_dry_run(&store, invalid, raw.clone())
        .with_mining_arena_id(arena_id)
        .build_dry_run_prompt()
        .unwrap_err();
    assert!(error.to_string().contains("max_abs_corr_size"), "{error}");
    let provider = MockProvider::new(vec![
        json!({"candidates": [{
            "name": "limited",
            "hypothesis": "price momentum",
            "expr_toml": "[steps]\noutput = 'cs_rank(ts_ret(close, 1))'"
        }]})
        .to_string(),
    ]);
    let data = fixture(&tmp.0.join("data"));
    let mut live = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(data),
        &store,
        cfg,
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena_id);
    let summary = live.run(&provider, None, None).unwrap();
    assert_eq!(provider.prompts.borrow()[0][1].content, opening);
    assert_eq!(summary.total_accepted, 0);
    assert_eq!(
        store
            .list_arena_rejection_hashes(arena_id, None, 10)
            .unwrap()
            .len(),
        1
    );
    let recorded = store.get_mining_run(summary.run_id).unwrap();
    let audited = MineConfig::deserialize_toml(&recorded.config_toml).unwrap();
    assert_eq!(audited.style_gate.max_corr_vol, Some(-0.01));
    assert_eq!(audited.style_gate.max_abs_corr_size, Some(0.20888));
    let attempts = store.list_mining_attempts(summary.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    assert!(attempts[0].factor_id.is_none());
    let diagnostic: Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
    // The fixture is too small to estimate the style correlations.
    let failures = diagnostic["feedback"]["outcome"]["details"]["style_failures"]
        .as_array()
        .unwrap();
    for reason in [
        "high_corr_vol",
        "high_abs_corr_vol",
        "high_corr_size",
        "high_abs_corr_size",
    ] {
        assert!(failures.contains(&json!(reason)), "{diagnostic}");
    }
}

#[test]
fn task_only_style_limit_allows_the_next_job_to_reevaluate_the_expression() {
    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);
    let response = json!({"candidates": [{
        "name": "momentum",
        "hypothesis": "price momentum",
        "expr_toml": "[steps]\noutput = 'cs_rank(ts_ret(close, 1))'"
    }]})
    .to_string();
    for (index, (key, reason)) in [
        ("max_abs_corr_size", "high_abs_corr_size"),
        ("max_corr_vol", "high_corr_vol"),
    ]
    .into_iter()
    .enumerate()
    {
        let raw = format!("{BASE_TOML}\n[style_gate]\n{key} = 0.2");
        let cfg = MineConfig::parse_toml(&raw).unwrap();
        let provider = MockProvider::new(vec![response.clone()]);
        let data = fixture(&tmp.0.join(format!("data-{index}")));
        let mut live = MineOrchestrator::with_local_engine(
            qsuite_data_engine::DataEngine::new(data),
            &store,
            cfg,
            raw,
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(arena_id);
        let run = live.run(&provider, None, None).unwrap();
        let attempts = store.list_mining_attempts(run.run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].outcome, MiningOutcome::QualityFailed);
        let diagnostic: Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
        assert_eq!(diagnostic["detail"]["style_failures"], json!([reason]));
        assert!(
            store
                .list_arena_rejection_hashes(arena_id, None, 10)
                .unwrap()
                .is_empty()
        );
    }
}

#[test]
fn task_style_failure_does_not_hide_an_arena_quality_rejection() {
    let tmp = Temp::new();
    let store = FactorService::open_pool_default(tmp.0.join("factors.db")).unwrap();
    let arena_id = seed_arena(&store);
    store
        .update_mining_arena(
            "guards_arena",
            UpdateMiningArenaInput {
                min_rank_ic_ann_ir: Some(Some(1_000_000.0)),
                ..Default::default()
            },
        )
        .unwrap();
    let raw = format!("{BASE_TOML}\n[style_gate]\nmax_abs_corr_size = 0.2");
    let mut miner = MineOrchestrator::with_local_engine(
        qsuite_data_engine::DataEngine::new(fixture(&tmp.0.join("data"))),
        &store,
        MineConfig::parse_toml(&raw).unwrap(),
        raw,
        Arc::new(AtomicBool::new(false)),
    )
    .with_mining_arena_id(arena_id);
    let provider = MockProvider::new(vec![
        json!({"candidates": [{
            "name": "momentum",
            "hypothesis": "price momentum",
            "expr_toml": "[steps]\noutput = 'cs_rank(ts_ret(close, 1))'"
        }]})
        .to_string(),
    ]);
    let run = miner.run(&provider, None, None).unwrap();
    let attempts = store.list_mining_attempts(run.run_id).unwrap();
    assert_eq!(attempts.len(), 1);
    let diag: Value = serde_json::from_str(&attempts[0].diagnostic_json).unwrap();
    assert_eq!(
        diag["detail"]["style_failures"],
        json!(["high_abs_corr_size"])
    );
    assert!(
        diag["detail"]["failures"]
            .as_array()
            .unwrap()
            .contains(&json!("low_rank_ic_ir"))
    );
    assert_eq!(
        store
            .list_arena_rejection_hashes(arena_id, None, 10)
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn new_limits_preserve_empty_config_and_fail_for_unsupported_markets() {
    let base = MineConfig::parse_toml(BASE_TOML).unwrap();
    let empty = MineConfig::parse_toml(&format!("{BASE_TOML}\n[style_gate]\n")).unwrap();
    assert_eq!(base.config_hash(), empty.config_hash());
    for field in [
        "max_corr_vol",
        "max_abs_corr_vol",
        "max_corr_size",
        "max_abs_corr_size",
    ] {
        let mut cfg =
            MineConfig::parse_toml(&format!("{BASE_TOML}\n[style_gate]\n{field} = 0.2")).unwrap();
        assert_ne!(base.config_hash(), cfg.config_hash());
        cfg.eval.universe = "all-etf".into();
        assert_eq!(cfg.validate().is_err(), field.ends_with("_size"));
        cfg.eval.universe = "BTCUSDT.BINANCE".into();
        cfg.eval.min_list_days = 0;
        let err = cfg.validate_for_market(MarketDomain::Crypto).unwrap_err();
        assert!(err.to_string().contains(field), "{err}");
    }
}
