use super::*;

#[test]
fn style_limited_probe_keeps_the_original_available_for_another_job() {
    let tmp = Temp::new();
    let store = pooled_store(tmp.0.join("probe.db"));
    seed_study(&store, "default");
    let shared = Arc::new(qsuite_data_engine::SharedDataEngine::new(fixture(
        &tmp.0.join("data"),
    )));
    let original = "[params]\nwin = 1\n[steps]\noutput = '-ts_ret(close, win)'";
    let base = format!("{CONFIG}\n[window_probe]\nenabled = true\ngrid = [1, 2, 3]\n")
        .replace("auto_flip_sign = false", "auto_flip_sign = true")
        .replace("min_fitness = -100.0", "min_fitness = 100.0");
    for limited in [true, false] {
        let mut raw = base.clone();
        if limited {
            raw.push_str("[style_gate]\nmax_abs_corr_size = 0.1\n");
        }
        let mut miner = MineOrchestrator::with_local_engine(
            shared.new_session(),
            &store,
            MineConfig::parse_toml(&raw).unwrap(),
            raw,
            Arc::new(AtomicBool::new(false)),
        )
        .with_mining_arena_id(1);
        let provider = MockProvider::new([
            json!({"candidates":[candidate(original,&[])]}),
            json!({"candidates":[]}),
        ]);
        let run = miner.run(&provider, None, None).unwrap();
        let attempts = store.list_mining_attempts(run.run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        let result = &attempts[0];
        let diagnostic: Value = serde_json::from_str(&result.diagnostic_json).unwrap();
        if limited {
            assert_eq!(result.outcome, MiningOutcome::QualityFailed);
            assert_eq!(result.factor_id, None);
            for window in ["2", "3"] {
                assert_eq!(
                    diagnostic["window_probe"]["style_failures"][window],
                    json!(["high_abs_corr_size"]),
                    "{diagnostic}"
                );
            }
        } else {
            assert_eq!(result.outcome, MiningOutcome::Accepted, "{diagnostic}");
            assert_eq!(diagnostic["window_probe"]["to"], 2);
        }
    }
}
