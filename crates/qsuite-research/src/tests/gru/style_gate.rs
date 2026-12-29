use super::*;

#[test]
fn arena_style_gate_rejects_gru_train_and_mine_before_model_persistence() {
    let f = Fixture::new();
    let blobs = f.dir.join("blobs");
    f.store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "gru_style",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            min_corr_vol: Some(1.),
            max_corr_size: Some(-1.),
            ..Default::default()
        })
        .unwrap();
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut backend = Framed {
            inner: kernel,
            trained: 0,
            forecast: (0, 0),
            pass: true,
            exact: 0,
        };
        let mut mine = mine_config();
        let search = &mut mine.mine.as_mut().unwrap().search;
        search.max_trials = 1;
        search.max_accepted = 1;
        search.seeds_groups = vec![vec![77]];
        for cfg in [config(), mine] {
            let id = queue(&f, &cfg);
            let run = execute(&f.store, id, &mut backend, &blobs, &AtomicBool::new(false)).unwrap();
            assert_eq!(run.total_accepted, 0);
            let attempts = f.store.list_gru_mining_attempts(id).unwrap();
            assert!(!attempts.is_empty());
            for a in attempts {
                assert_eq!(a.outcome, GruMiningOutcome::QualityFailed);
                let diag: serde_json::Value = serde_json::from_str(&a.diagnostic_json).unwrap();
                assert!(
                    diag["style_failures"]
                        .as_array()
                        .is_some_and(|v| !v.is_empty()),
                    "{diag}"
                );
                assert!(
                    diag["quality_gate"]["failures"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|f| f == "style_exposure")
                );
            }
        }
    });
    assert!(!blobs.exists());
}
