use super::*;
use qsuite_factor_types::eval::ResearchMetrics;

struct StyleBackend {
    inner: GpMockBackend,
    size: f64,
    trained: bool,
    validated: bool,
    probed: bool,
}

impl KernelBackend for StyleBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        let (probe, min_rank_autocorr_1d) = match &req {
            ComputeRequest::EvalCandidates(b) => (b.probe, b.quality_gate.min_rank_autocorr_1d),
            _ => (false, None),
        };
        if let ComputeRequest::EvalGpBatch(batch) = &req {
            if batch.subperiod_count == 4 {
                assert_eq!(batch.style_gate.max_abs_corr_size, Some(0.2));
                assert_eq!(batch.style_gate.min_corr_vol, Some(-0.15));
                assert!(batch.auto_flip_sign);
                self.trained = true;
            } else {
                assert!(batch.style_gate.is_empty());
                self.validated = true;
            }
        }
        let mut response = self.inner.execute_request(req, stop)?;
        if let ComputeResponse::CandidatesEvaluated(out) = &mut response {
            self.probed |= probe;
            for item in &mut out.items {
                let ev = item.evaluation.as_mut().unwrap().as_mut().unwrap();
                ev.report.research = Some(ResearchMetrics {
                    corr_size: Some(self.size),
                    corr_vol: Some(0.1),
                    ..Default::default()
                });
                // Both the original and every probe lack the required autocorrelation.
                ev.verdict = evaluate_arena_admission_gate(
                    &ev.report,
                    ev.universe_avg,
                    &ArenaAdmissionGate {
                        min_rank_autocorr_1d,
                        ..Default::default()
                    },
                );
            }
        }
        Ok(response)
    }
}

#[test]
fn gp_training_and_probes_respect_arena_and_job_without_cross_job_rejections() {
    let mut cfg = GpMineConfig {
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            ..Default::default()
        },
        evolution: GpEvolutionConfig {
            population_size: 24,
            generations: 2,
            rng_seed: 7,
            elitism_count: 3,
            tournament_size: 2,
            max_accepted: 5,
            ..Default::default()
        },
        style_gate: StyleGateConfig {
            min_corr_vol: Some(-0.5),
            max_abs_corr_size: Some(0.2),
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.space.window_grid = vec![5];
    cfg.window_probe.grid = vec![5, 10, 20];
    for (name, size, min_rank_autocorr_1d, task_only) in [
        ("extra", 0.25, None, true),
        ("arena", 0.45, None, false),
        ("mixed", 0.25, Some(0.1), false),
    ] {
        let f = Fixture::new();
        let svc = &f.store;
        let arena = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                name: "gp_style",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 60,
                neutralize: "sector",
                exec_price: "open",
                start_date: "2020-01-01",
                end_date: "2024-12-31",
                min_rank_autocorr_1d,
                min_corr_vol: Some(-0.15),
                max_abs_corr_size: Some(0.4),
                ..Default::default()
            })
            .unwrap();
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name,
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let mut backend = StyleBackend {
            inner: GpMockBackend {
                hist_factor_id: 0,
                arena_end: arena.end_date.clone(),
                blobs_dir: svc.blobs_dir(),
                trace: Default::default(),
                eval_seq: Arc::new(AtomicUsize::new(0)),
                fail_screen_on_call: None,
                fail_screen_kind: ScreenFailKind::TooLarge,
            },
            size,
            trained: false,
            validated: false,
            probed: false,
        };
        let result = execute_gp_run(
            svc,
            run.task_id,
            &mut backend,
            &svc.blobs_dir(),
            None,
            &AtomicBool::new(false),
            &AtomicBool::new(false),
            |_| Ok(()),
            None,
        )
        .unwrap();
        assert_eq!(result, GpRunOutcome::Completed);
        assert!(backend.trained && backend.validated && backend.probed);
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena.id))
            .unwrap();
        assert_eq!(detail.run.total_accepted, 0);
        assert!(!detail.elites.is_empty());
        let hashes = svc
            .list_arena_rejection_hashes(arena.id, None, 100)
            .unwrap();
        assert_eq!(hashes.is_empty(), task_only, "{name}");
        for e in &detail.elites {
            let diag: serde_json::Value = serde_json::from_str(&e.diagnostic_json).unwrap();
            if min_rank_autocorr_1d.is_some() {
                let gate = diag.get("gate1").unwrap_or(&diag);
                assert_eq!(gate["failures"][0], "low_rank_autocorr");
                assert!(hashes.iter().any(|h| h.expr_hash == e.expr_hash), "{diag}");
            }
            match e.outcome {
                GpEliteOutcome::Gate1Failed => {
                    assert_eq!(diag["style_failures"][0], "high_abs_corr_size");
                    assert_eq!(diag["passed"], false);
                }
                GpEliteOutcome::WindowProbeFailed => {
                    assert_eq!(diag["gate1"]["style_failures"][0], "high_abs_corr_size");
                    assert!(
                        diag["window_probe"]["style_failures"]
                            .as_object()
                            .unwrap()
                            .values()
                            .all(|v| v[0] == "high_abs_corr_size")
                    );
                }
                other => panic!("unexpected {other:?}: {diag}"),
            }
        }
    }
}

#[test]
fn empty_style_gate_preserves_legacy_gp_json_and_hash() {
    let config = GpMineConfig::default();
    let json = serde_json::to_string(&config).unwrap();
    assert!(!json.contains("style_gate"));
    let mut restored: GpMineConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(restored.config_hash(), config.config_hash());
    restored.style_gate.max_abs_corr_size = Some(0.3);
    assert_ne!(restored.config_hash(), config.config_hash());
    restored.style_gate.min_corr_size = Some(0.4);
    assert!(restored.validate().unwrap_err().contains("style_gate"));
}

#[test]
fn sliced_gp_requests_preserve_style_and_suppress_failed_fingerprints() {
    let f = Fixture::new();
    let mut data = curation_market(&f);
    let mut eval = EvalConfig::new("2024-01-05".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    let request = |gate| {
        let request = ComputeRequest::EvalGpBatch(EvalGpBatchRequest {
            eval: eval.clone(),
            fp: Some(FingerprintConfig::default()),
            warmup_days: 0,
            extra_fields: vec![],
            subperiod_count: 4,
            min_coverage_ratio: 0.,
            max_tie_ratio: 1.,
            min_ic_periods: 1,
            min_rank_autocorr: -1.,
            style_gate: gate,
            auto_flip_sign: false,
            items: (0..2)
                .map(|key_id| EvalGpBatchItem {
                    key_id,
                    expr_toml: "[steps]\noutput='cs_rank(close)'".into(),
                })
                .collect(),
        });
        let sliced = slice_request_range(&request, 1..2);
        let frame = MasterToWorker::Request {
            req_id: 1,
            manifest_id: None,
            estimated_core_secs: None,
            payload: sliced,
        }
        .encode()
        .unwrap();
        let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!("missing GP request")
        };
        let ComputeRequest::EvalGpBatch(batch) = &payload else {
            panic!("unrelated request")
        };
        assert_eq!(batch.style_gate, gate);
        assert!(!batch.auto_flip_sign);
        payload
    };
    KernelSession::with_local_cache(&mut data, &ComputePool::new(1), |kernel| {
        let mut run = |gate| kernel.execute_request(request(gate), &AtomicBool::new(false));
        // This synthetic market has no circulating shares. Even the broadest
        // configured size interval requires a measurable correlation.
        for (gate, pass) in [
            (StyleGateConfig::default(), true),
            (
                StyleGateConfig {
                    max_abs_corr_size: Some(1.),
                    ..Default::default()
                },
                false,
            ),
        ] {
            let ComputeResponse::GpBatchEvaluated(mut result) = run(gate).unwrap() else {
                panic!("expected GP metrics")
            };
            let item = result.items.pop().unwrap();
            assert_eq!(item.key_id, 1);
            assert_eq!(item.metrics.unwrap().viable, pass);
            assert_eq!(item.fingerprint.is_some(), pass);
            assert_eq!(result.blobs.is_empty(), !pass);
        }
        assert!(matches!(
            run(StyleGateConfig {
                max_abs_corr_size: Some(-1.),
                ..Default::default()
            }),
            Err(ProtoError::Config(_))
        ));
    });
}
