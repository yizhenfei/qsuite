#[allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
mod inner {
    use crate::{
        EvalScoreInput, GpCheckpointState, GpEngine, GpError, GpExpr, GpGrammar, SeedInput,
        check_evo_val_gate, compute_evo_fitness, crossover, merge_ancestors, simplify,
    };
    use qsuite_core::MarketDomain;
    use qsuite_factor::{FactorSpec, Op, check_factor_for_market};
    use qsuite_factor_types::gp::{
        GpFastMetrics, GpFieldGroup, GpFitnessConfig, GpMineConfig, GpSeedMode, GpSeedSource,
        GpSplitConfig,
    };
    use std::collections::BTreeSet;

    fn sample_seeds() -> Vec<SeedInput> {
        vec![
            SeedInput {
                factor_id: 10,
                expr_toml: r#"
[params]
w = 20

[steps]
vr = "volume / ts_mean(volume, w)"
output = "cs_rank(ts_corr(close, vr, w))"
"#
                .into(),
            },
            SeedInput {
                factor_id: 22,
                expr_toml: r#"
[steps]
ratio = "close / vwap"
output = "cs_rank(ts_decay_linear(ratio, 10))"
"#
                .into(),
            },
            SeedInput {
                factor_id: 35,
                expr_toml: r#"
[steps]
amp = "high / low"
output = "cs_zscore(ts_mean(amp, 5))"
"#
                .into(),
            },
        ]
    }

    fn mock_scores(pop_len: usize, generation: usize) -> Vec<EvalScoreInput> {
        (0..pop_len)
            .map(|i| {
                let base_ir = 0.6 + ((i * 37 + generation * 13) % 200) as f64 / 100.0;
                EvalScoreInput {
                    index: i,
                    metrics: Some(GpFastMetrics {
                        coverage_ratio: 0.92,
                        max_tie_ratio: 0.05,
                        ic_periods: 300,
                        rank_ic_mean: Some(0.025 + (i % 5) as f64 * 0.002),
                        rank_ic_std: Some(0.08),
                        rank_ic_ann_ir: Some(base_ir),
                        pos_subperiod_ratio: 0.72,
                        rank_autocorr_1d: Some(0.80),
                        viable: true,
                    }),
                    max_range_corr: (i % 10) as f64 * 0.07,
                }
            })
            .collect()
    }

    fn assert_individual_valid(
        ind: &crate::Individual,
        cfg: &GpMineConfig,
        allowed_windows: &BTreeSet<i64>,
    ) {
        assert!(!ind.expr.contains_op(Op::ToRawNumber));
        assert!(!GpGrammar::is_banned_bare_root(&ind.expr));
        assert!(ind.ast_depth <= cfg.space.max_ast_depth);
        assert!(ind.ast_nodes <= cfg.space.max_ast_nodes);

        let mut windows = Vec::new();
        ind.expr.collect_windows(&mut windows).unwrap();
        for w in windows {
            assert!(
                allowed_windows.contains(&w),
                "unexpected window {w} in {}",
                ind.expr_toml
            );
        }

        let spec = FactorSpec::parse_toml(&ind.expr_toml).unwrap();
        let checked = check_factor_for_market(&spec, MarketDomain::CnA).unwrap();
        assert_eq!(checked.canonical_hash, ind.canonical_hash);
        assert_eq!(checked.rank_equiv_hash, ind.rank_equiv_hash);
        assert_eq!(checked.skeleton_hash, ind.skeleton_hash);
    }

    #[test]
    fn stress_test_10000_asts_across_all_seed_modes() {
        let seeds = sample_seeds();
        let mut total_checked = 0usize;

        for mode in [GpSeedMode::Random, GpSeedMode::Hybrid, GpSeedMode::SeedOnly] {
            let mut cfg = GpMineConfig::default();
            cfg.seed.mode = mode;
            cfg.seed.source = if mode == GpSeedMode::Random {
                GpSeedSource::ArenaAccepted
            } else {
                GpSeedSource::Explicit
            };
            cfg.seed.seed_factor_ids = seeds.iter().map(|s| s.factor_id).collect();
            cfg.space.field_groups = vec![GpFieldGroup::PriceVolume, GpFieldGroup::DailyBasic];
            cfg.evolution.population_size = 200;
            cfg.evolution.generations = 18; // 18 * 200 = 3600 per mode => 10,800 total
            cfg.evolution.rng_seed = 777 + mode as u64;
            let allowed_windows: BTreeSet<i64> = cfg.space.window_grid.iter().copied().collect();

            let (mut engine, mut batch) =
                GpEngine::new(MarketDomain::CnA, cfg.clone(), &seeds, Vec::new()).unwrap();
            for generation in 0..cfg.evolution.generations {
                for ind in &batch {
                    assert_individual_valid(ind, &cfg, &allowed_windows);
                    total_checked += 1;
                }
                let scores = mock_scores(batch.len(), generation);
                let out = engine.apply_generation_scores(&scores, 10).unwrap();
                if let Some(next) = out.next_population {
                    batch = next;
                } else {
                    assert!(out.finished);
                    break;
                }
            }
        }
        assert!(
            total_checked >= 10_000,
            "expected >= 10,000 valid ASTs checked, got {total_checked}"
        );
    }

    #[test]
    fn deterministic_reproducibility() {
        let seeds = sample_seeds();
        let run = || {
            let mut cfg = GpMineConfig::default();
            cfg.evolution.population_size = 40;
            cfg.evolution.generations = 5;
            cfg.evolution.rng_seed = 12345;
            let (mut engine, mut batch) =
                GpEngine::new(MarketDomain::CnA, cfg.clone(), &seeds, Vec::new()).unwrap();
            let mut summaries = Vec::new();
            let mut batches = vec![
                batch
                    .iter()
                    .map(|i| i.expr_toml.clone())
                    .collect::<Vec<_>>(),
            ];
            for generation in 0..cfg.evolution.generations {
                let scores = mock_scores(batch.len(), generation);
                let out = engine.apply_generation_scores(&scores, 1).unwrap();
                summaries.push(out.summary);
                if let Some(next) = out.next_population {
                    batches.push(next.iter().map(|i| i.expr_toml.clone()).collect());
                    batch = next;
                }
            }
            let hof: Vec<String> = engine
                .hall_of_fame()
                .entries
                .iter()
                .map(|e| e.individual.canonical_hash.clone())
                .collect();
            (summaries, batches, hof)
        };

        let a = run();
        let b = run();
        assert_eq!(a.0, b.0);
        assert_eq!(a.1, b.1);
        assert_eq!(a.2, b.2);
    }

    #[test]
    fn checkpoint_round_trip_is_bit_exact() {
        let seeds = sample_seeds();
        let mut cfg = GpMineConfig::default();
        cfg.evolution.population_size = 36;
        cfg.evolution.generations = 6;
        cfg.evolution.rng_seed = 999;

        // Continuous run
        let (mut eng_full, mut batch_full) =
            GpEngine::new(MarketDomain::CnA, cfg.clone(), &seeds, Vec::new()).unwrap();
        let mut full_summaries = Vec::new();
        for generation in 0..6 {
            let out = eng_full
                .apply_generation_scores(&mock_scores(batch_full.len(), generation), 1)
                .unwrap();
            full_summaries.push(out.summary);
            if let Some(next) = out.next_population {
                batch_full = next;
            }
        }

        // Split run with JSON checkpoint after generation 2 (3 completed generations)
        let (mut eng_a, mut batch_a) =
            GpEngine::new(MarketDomain::CnA, cfg.clone(), &seeds, Vec::new()).unwrap();
        let mut split_summaries = Vec::new();
        for generation in 0..3 {
            let out = eng_a
                .apply_generation_scores(&mock_scores(batch_a.len(), generation), 1)
                .unwrap();
            split_summaries.push(out.summary);
            if let Some(next) = out.next_population {
                batch_a = next;
            }
        }
        let ckpt_json = serde_json::to_string(&eng_a.snapshot_checkpoint()).unwrap();
        let restored_state: GpCheckpointState = serde_json::from_str(&ckpt_json).unwrap();
        let mut eng_b =
            GpEngine::from_checkpoint(MarketDomain::CnA, cfg.clone(), restored_state).unwrap();
        let mut batch_b = eng_b.pending_population().to_vec();
        for generation in 3..6 {
            let out = eng_b
                .apply_generation_scores(&mock_scores(batch_b.len(), generation), 1)
                .unwrap();
            split_summaries.push(out.summary);
            if let Some(next) = out.next_population {
                batch_b = next;
            }
        }

        assert_eq!(full_summaries, split_summaries);
        assert_eq!(
            eng_full
                .hall_of_fame()
                .entries
                .iter()
                .map(|e| &e.individual.canonical_hash)
                .collect::<Vec<_>>(),
            eng_b
                .hall_of_fame()
                .entries
                .iter()
                .map(|e| &e.individual.canonical_hash)
                .collect::<Vec<_>>()
        );
        assert_eq!(eng_full.total_evaluated(), eng_b.total_evaluated());
        assert_eq!(eng_full.total_dedup_skipped(), eng_b.total_dedup_skipped());
    }

    #[test]
    fn seed_only_without_valid_seeds_errors() {
        let mut cfg = GpMineConfig::default();
        cfg.seed.mode = GpSeedMode::SeedOnly;
        let err = GpEngine::new(MarketDomain::CnA, cfg, &[], Vec::new()).unwrap_err();
        assert!(matches!(err, GpError::NoValidSeeds));
    }

    #[test]
    fn hybrid_without_valid_seeds_falls_back_to_random() {
        let mut cfg = GpMineConfig::default();
        cfg.seed.mode = GpSeedMode::Hybrid;
        cfg.evolution.population_size = 20;
        let (engine, batch) = GpEngine::new(MarketDomain::CnA, cfg, &[], Vec::new()).unwrap();
        assert!(!batch.is_empty());
        assert!(!engine.warnings.is_empty());
    }

    #[test]
    fn ancestor_merge_dedups_and_caps_at_four() {
        let merged = merge_ancestors(&[5, 2, 9], &[2, 1, 8, 12]);
        assert_eq!(merged, vec![1, 2, 5, 8]);
    }

    #[test]
    fn deep_seed_extracts_building_blocks_without_failing() {
        let cfg = GpMineConfig::default();
        let grammar = GpGrammar::new(MarketDomain::CnA, &cfg.space).unwrap();
        let deep_seed = vec![SeedInput {
            factor_id: 99,
            expr_toml: r#"
[steps]
spread = "(close - vwap) / close"
output = "-cs_rank(ts_decay_linear(spread, 10))"
"#
            .into(),
        }];
        let parsed = crate::parse_seeds(&grammar, &deep_seed, GpSeedMode::Hybrid).unwrap();
        assert!(parsed.full_trees.is_empty());
        assert!(!parsed.bank.is_empty());
        assert!(!parsed.warnings.is_empty());
    }

    #[test]
    fn intraday_field_group_produces_panel_number_fields() {
        let mut cfg = GpMineConfig::default();
        cfg.space.field_groups = vec![GpFieldGroup::Intraday];
        let grammar = GpGrammar::new(MarketDomain::CnA, &cfg.space).unwrap();
        assert_eq!(grammar.all_fields.len(), 16);
        assert!(
            grammar
                .all_fields
                .iter()
                .all(|f| f.as_str().starts_with("id_"))
        );
    }

    #[test]
    fn seed_crossover_preserves_ancestors() {
        let mut cfg = GpMineConfig::default();
        cfg.space.field_groups = vec![GpFieldGroup::PriceVolume];
        cfg.space.max_ast_nodes = 24;
        let grammar = GpGrammar::new(MarketDomain::CnA, &cfg.space).unwrap();
        let seeds = sample_seeds();
        let parsed = crate::parse_seeds(&grammar, &seeds, GpSeedMode::Hybrid).unwrap();
        assert!(
            parsed.full_trees.len() >= 2,
            "got {} full trees, warnings={:?}",
            parsed.full_trees.len(),
            parsed.warnings
        );
        let a = crate::Individual::build(
            &grammar,
            parsed.full_trees[0].0.clone(),
            vec![parsed.full_trees[0].1],
            0,
            false,
        )
        .unwrap();
        let b = crate::Individual::build(
            &grammar,
            parsed.full_trees[1].0.clone(),
            vec![parsed.full_trees[1].1],
            0,
            false,
        )
        .unwrap();
        let mut rng = <rand_chacha::ChaCha8Rng as rand::SeedableRng>::seed_from_u64(1);
        let child = (0..20)
            .find_map(|_| crossover(&grammar, &a, &b, 1, &mut rng))
            .expect("expected at least one valid crossover");
        assert_eq!(
            child.ancestors,
            vec![parsed.full_trees[0].1, parsed.full_trees[1].1]
        );
    }

    #[test]
    fn simplify_rewrites_and_rejects_degenerate_and_microcap_traps() {
        let bare_cap = GpExpr::call(
            Op::Neg,
            vec![GpExpr::call(Op::CsRank, vec![GpExpr::Field("cap".into())])],
        );
        assert!(simplify(bare_cap).is_none());

        let bare_amt = GpExpr::call(Op::CsRank, vec![GpExpr::Field("amount".into())]);
        assert!(simplify(bare_amt).is_none());

        let dbl_neg = GpExpr::call(
            Op::Neg,
            vec![GpExpr::call(Op::Neg, vec![GpExpr::Field("close".into())])],
        );
        assert_eq!(simplify(dbl_neg), Some(GpExpr::Field("close".into())));

        let sub_self = GpExpr::call(
            Op::Sub,
            vec![GpExpr::Field("close".into()), GpExpr::Field("close".into())],
        );
        assert!(simplify(sub_self).is_none());

        let div_self = GpExpr::call(
            Op::SafeDiv,
            vec![GpExpr::Field("close".into()), GpExpr::Field("close".into())],
        );
        assert!(simplify(div_self).is_none());

        let dbl_rank = GpExpr::call(
            Op::CsRank,
            vec![GpExpr::call(
                Op::CsRank,
                vec![GpExpr::Field("turnover_rate".into())],
            )],
        );
        assert_eq!(
            simplify(dbl_rank),
            Some(GpExpr::call(
                Op::CsRank,
                vec![GpExpr::Field("turnover_rate".into())]
            ))
        );
    }

    #[test]
    fn fitness_and_evo_val_gate_enforce_thresholds() {
        let cfg = GpFitnessConfig::default();
        let good = GpFastMetrics {
            coverage_ratio: 0.90,
            max_tie_ratio: 0.05,
            ic_periods: 200,
            rank_ic_mean: Some(0.03),
            rank_ic_std: Some(0.08),
            rank_ic_ann_ir: Some(2.0),
            pos_subperiod_ratio: 0.70,
            rank_autocorr_1d: Some(0.85),
            viable: true,
        };
        let f_clean = compute_evo_fitness(&good, 10, 0.20, &cfg).unwrap();
        let f_corr = compute_evo_fitness(&good, 10, 0.90, &cfg).unwrap();
        let f_big = compute_evo_fitness(&good, 20, 0.20, &cfg).unwrap();
        assert!((f_clean - 2.0).abs() < 1e-9);
        assert!(f_corr < f_clean);
        assert!((f_clean - f_big - 0.30).abs() < 1e-9);

        let mut low_cov = good.clone();
        low_cov.coverage_ratio = 0.50;
        assert!(compute_evo_fitness(&low_cov, 10, 0.20, &cfg).is_none());

        let mut missing_ac = good.clone();
        missing_ac.rank_autocorr_1d = None;
        assert!(compute_evo_fitness(&missing_ac, 10, 0.20, &cfg).is_none());

        let mut missing_std = good.clone();
        missing_std.rank_ic_std = Some(f64::NAN);
        assert!(compute_evo_fitness(&missing_std, 10, 0.20, &cfg).is_none());

        let split = GpSplitConfig::default();
        let val_ok = GpFastMetrics {
            rank_ic_mean: Some(0.02),
            rank_ic_ann_ir: Some(1.0),
            ..good.clone()
        };
        assert!(check_evo_val_gate(&good, &val_ok, &split).is_ok());

        let val_missing = GpFastMetrics {
            rank_ic_mean: None,
            rank_ic_ann_ir: None,
            ..good.clone()
        };
        assert!(check_evo_val_gate(&good, &val_missing, &split).is_err());

        let val_flip = GpFastMetrics {
            rank_ic_mean: Some(-0.02),
            rank_ic_ann_ir: Some(-1.0),
            ..good.clone()
        };
        assert!(check_evo_val_gate(&good, &val_flip, &split).is_err());

        let val_decay = GpFastMetrics {
            rank_ic_mean: Some(0.005),
            rank_ic_ann_ir: Some(0.4),
            ..good
        };
        assert!(check_evo_val_gate(&good, &val_decay, &split).is_err());
    }

    #[test]
    fn skeleton_quota_is_enforced_per_generation() {
        let mut cfg = GpMineConfig::default();
        cfg.evolution.population_size = 30;
        cfg.evolution.max_per_skeleton = 2;
        let (_engine, batch) =
            GpEngine::new(MarketDomain::CnA, cfg, &sample_seeds(), Vec::new()).unwrap();
        let mut counts = std::collections::BTreeMap::<String, usize>::new();
        for ind in &batch {
            *counts.entry(ind.skeleton_hash.clone()).or_default() += 1;
        }
        assert!(counts.values().all(|&c| c <= 2));
    }

    #[test]
    fn from_factor_spec_handles_shadowed_legacy_step_names() {
        let cases = [
            (
                "[steps]\nid_vol = 'abs(ts_ret(close, 1))'\noutput = 'cs_rank(id_vol)'",
                "[steps]\n__tmp__ = 'abs(ts_ret(close, 1))'\noutput = 'cs_rank(__tmp__)'",
            ),
            (
                "[steps]\nfunding_rate = 'close - open'\noutput = 'cs_rank(funding_rate)'",
                "[steps]\n__tmp__ = 'close - open'\noutput = 'cs_rank(__tmp__)'",
            ),
            (
                "[steps]\nps = 'ts_decay_linear(vwap, 5)'\noutput = 'cs_rank(ps)'",
                "[steps]\n__tmp__ = 'ts_decay_linear(vwap, 5)'\noutput = 'cs_rank(__tmp__)'",
            ),
        ];
        for (shadowed, renamed) in cases {
            let s1 = FactorSpec::parse_toml(shadowed).unwrap();
            let s2 = FactorSpec::parse_toml(renamed).unwrap();
            let g1 = GpExpr::from_factor_spec(&s1, MarketDomain::CnA).unwrap();
            let g2 = GpExpr::from_factor_spec(&s2, MarketDomain::CnA).unwrap();
            assert_eq!(g1, g2, "{shadowed}");
        }
    }

    #[test]
    fn simplify_and_banned_root_block_microcap_volume_clones_and_normalize_ops() {
        let parse = |expr: &str| {
            let spec = FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();
            GpExpr::from_factor_spec(&spec, MarketDomain::CnA).unwrap()
        };

        // Banned bare roots including volume, const scale, and E12/E18/E19 clones.
        for banned in [
            "volume",
            "mul(3.0, volume)",
            "mul(amount, -2.0)",
            "safe_div(free_cap, 2.0)",
            "neg(cs_scale(add(amount, amount)))",
            "neg(cs_ind_neutralize_industry(cs_rank(volume)))",
            "neg(cs_ind_neutralize_industry(abs(cs_rank(add(volume, volume)))))",
        ] {
            let g = parse(banned);
            assert!(simplify(g).is_none(), "expected banned/pruned: {banned}");
        }
        // Unit-agnostic wrapper peeling (log1p / sqrt / sign) in is_banned_bare_root.
        for op in [Op::Log1p, Op::Sqrt, Op::Sign] {
            let g = GpExpr::call(op, vec![GpExpr::Field("volume".into())]);
            assert!(
                simplify(g).is_none(),
                "expected banned wrapper: {}",
                op.func_name()
            );
        }

        // Canonicalization of non-banned expressions.
        assert_eq!(
            simplify(parse("abs(ts_std(close, 5))")).unwrap(),
            parse("ts_std(close, 5)")
        );
        assert_eq!(
            simplify(parse("abs(log1p(abs(safe_div(sub(close, open), close))))")).unwrap(),
            parse("log1p(abs(safe_div(sub(close, open), close)))")
        );
        assert_eq!(
            simplify(parse("ts_std(neg(close), 5)")).unwrap(),
            parse("ts_std(close, 5)")
        );
        assert_eq!(
            simplify(parse("abs(neg(sub(close, open)))")).unwrap(),
            parse("abs(sub(close, open))")
        );
        assert_eq!(
            simplify(parse("abs(abs(sub(close, open)))")).unwrap(),
            parse("abs(sub(close, open))")
        );
        assert_eq!(
            simplify(parse("cs_ind_neutralize_industry(neg(sub(close, open)))")).unwrap(),
            simplify(parse("neg(cs_ind_neutralize_industry(sub(close, open)))")).unwrap()
        );
        assert_eq!(
            simplify(parse("cs_scale(mul(3.0, sub(close, open)))")).unwrap(),
            parse("cs_scale(sub(close, open))")
        );
        assert_eq!(
            simplify(parse("cs_scale(mul(sub(close, open), -2.0))")).unwrap(),
            parse("neg(cs_scale(sub(close, open)))")
        );
        assert_eq!(
            simplify(parse("cs_zscore(safe_div(sub(close, open), -4.0))")).unwrap(),
            parse("neg(cs_zscore(sub(close, open)))")
        );
        assert_eq!(
            simplify(parse("cs_rank(safe_div(sub(close, open), 2.0))")).unwrap(),
            parse("cs_rank(sub(close, open))")
        );
        // Negative scale inside cs_rank must NOT drop the negative sign.
        assert_ne!(
            simplify(parse("cs_rank(mul(-2.0, sub(close, open)))")).unwrap(),
            parse("cs_rank(sub(close, open))")
        );
        assert_eq!(
            simplify(parse("ts_mean(neg(sub(close, open)), 5)")).unwrap(),
            parse("neg(ts_mean(sub(close, open), 5))")
        );
        assert_eq!(
            simplify(parse("neg(neg(sub(close, open)))")).unwrap(),
            parse("sub(close, open)")
        );
        assert_eq!(
            simplify(parse("add(sub(close, open), sub(close, open))")).unwrap(),
            parse("mul(2, sub(close, open))")
        );

        // Literal sign edge cases (float non-finite & zero).
        assert_eq!(GpExpr::IntLit(0).literal_sign(), Some(0));
        assert_eq!(
            GpExpr::FloatLit((-5.0_f64).to_bits()).literal_sign(),
            Some(-1)
        );
        assert_eq!(GpExpr::FloatLit(f64::NAN.to_bits()).literal_sign(), None);
        assert_eq!(GpExpr::FloatLit(0.0_f64.to_bits()).literal_sign(), Some(0));
        assert_eq!(
            GpExpr::call(Op::Neg, vec![GpExpr::IntLit(3)]).literal_sign(),
            Some(-1)
        );
    }

    #[test]
    fn gp_window_probe_detects_rewrites_triggers_and_selects_supported_window() {
        use crate::{
            GpProbeSample, find_single_window_in_expr, rewrite_window_in_expr,
            select_best_gp_probe_window, should_trigger_gp_window_probe,
        };
        use qsuite_factor_types::gate::{QualityGateConfig, WindowProbeConfig};

        let parse = |expr: &str| {
            let spec = FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();
            GpExpr::from_factor_spec(&spec, MarketDomain::CnA).unwrap()
        };

        // Single distinct window detected & rewritten (including repeated use and ts_sma).
        let single = parse("cs_rank(ts_mean(close, 10) / ts_std(close, 10))");
        assert_eq!(find_single_window_in_expr(&single), Some(10));
        let rewritten = rewrite_window_in_expr(&single, 20);
        assert_eq!(find_single_window_in_expr(&rewritten), Some(20));

        let sma = parse("cs_rank(ts_sma(close, 5, 1))");
        assert_eq!(find_single_window_in_expr(&sma), Some(5));
        assert_eq!(
            find_single_window_in_expr(&rewrite_window_in_expr(&sma, 15)),
            Some(15)
        );

        // Multi-window or no-window expressions return None.
        assert_eq!(
            find_single_window_in_expr(&parse("ts_mean(close, 5) - ts_mean(close, 20)")),
            None
        );
        assert_eq!(
            find_single_window_in_expr(&parse("cs_rank(close - open)")),
            None
        );

        let quality = QualityGateConfig::default();
        let probe = WindowProbeConfig::default_gp();
        assert!(should_trigger_gp_window_probe(
            false,
            false,
            Some(quality.min_rank_ic_mean * 0.6),
            &quality,
            &probe,
        ));
        assert!(!should_trigger_gp_window_probe(
            false,
            false,
            Some(quality.min_rank_ic_mean * 0.4),
            &quality,
            &probe,
        ));
        assert!(!should_trigger_gp_window_probe(
            false,
            true,
            Some(quality.min_rank_ic_mean * 0.8),
            &quality,
            &probe,
        ));
        assert!(!should_trigger_gp_window_probe(
            true,
            false,
            Some(quality.min_rank_ic_mean * 0.8),
            &quality,
            &probe,
        ));

        let samples = vec![
            GpProbeSample {
                window: 5,
                raw_rank_ic_mean: 0.01,
                passed: false,
                fitness: f64::NEG_INFINITY,
                two_sided_turnover: f64::INFINITY,
            },
            GpProbeSample {
                window: 20,
                raw_rank_ic_mean: 0.03,
                passed: true,
                fitness: 1.5,
                two_sided_turnover: 0.4,
            },
            GpProbeSample {
                window: 60,
                raw_rank_ic_mean: 0.03,
                passed: true,
                fitness: 1.2,
                two_sided_turnover: 0.2,
            },
            GpProbeSample {
                window: 120,
                raw_rank_ic_mean: -0.02,
                passed: true,
                fitness: 2.5,
                two_sided_turnover: 0.1,
            },
        ];
        // Window 120 has highest fitness but lacks neighbor support -> selects 20.
        assert_eq!(
            select_best_gp_probe_window(&samples, 5, &quality, &probe),
            Some(20)
        );
        // Without neighbor support, picks highest fitness (120).
        let mut no_support = probe;
        no_support.require_neighbor_support = false;
        assert_eq!(
            select_best_gp_probe_window(&samples, 5, &quality, &no_support),
            Some(120)
        );
    }
}
