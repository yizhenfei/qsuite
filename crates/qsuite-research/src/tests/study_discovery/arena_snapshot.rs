use super::*;
use qsuite_core::TradeDate;
use qsuite_storage::tasks::TaskStatus;

fn admit(
    store: &FactorService,
    data: &mut DataEngine,
    arena: &MiningArenaRecord,
    expr: &str,
) -> i64 {
    let spec =
        qsuite_factor::FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap();
    let checked = qsuite_factor::check_factor(&spec).unwrap();
    let mut cfg = EvalConfig::new(arena.start_date.parse().unwrap());
    cfg.end = Some(arena.end_date.parse().unwrap());
    cfg.universe = UniverseSpec::AllStock;
    cfg.benchmark = Some(arena.benchmark.parse().unwrap());
    cfg.min_list_days = 0;
    cfg.neutralize = Some(NeutralizeMode::None);
    let report = evaluate_factor_report(data, &spec, &cfg).unwrap();
    store
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: None,
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    arena_id: arena.id,
                    source: MinedFactorSource::Gp,
                    source_model: None,
                },
                on_duplicate: DuplicatePolicy::RejectExisting,
            },
            eval: EvalReportPayload::CrossSectional(&report),
            fingerprint: None,
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap()
        .factor
        .id
}

#[test]
fn queued_arena_build_and_holdout_keep_their_original_snapshot_after_refresh() {
    let f = Fixture::empty();
    let store = &f.store;
    let first = TradeDate::from_ymd(2023, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<_> = (0..240)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let mut data = build_style_market(&f.dir, 36, &dates);
    let segments = [
        StudySegmentInput {
            name: "screen".into(),
            start_date: dates[60].to_string(),
            end_date: Some(dates[179].to_string()),
        },
        StudySegmentInput {
            name: "holdout".into(),
            start_date: dates[180].to_string(),
            end_date: Some(dates[239].to_string()),
        },
    ];
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut input = study_input(STUDY, &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    input.holdout_policy = HoldoutCombinePolicy::RollingContinuation;
    let study = store.create_study(input).unwrap();
    let arena = store
        .create_mining_arena(CreateMiningArenaInput {
            name: "pre-screen",
            market: study.market.as_str(),
            bar_interval: "1d",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "none",
            exec_price: "open",
            start_date: &dates[0].to_string(),
            end_date: &dates[59].to_string(),
            ..Default::default()
        })
        .unwrap();
    let original = admit(store, &mut data, &arena, "amount");
    let loser = admit(store, &mut data, &arena, "neg(amount)");
    let parent = store
        .import_arena_snapshot(
            STUDY,
            &ArenaSnapshotRequest {
                name: Some("fixed".into()),
                source_arena_ids: vec![arena.id],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(parent.added_ids, [original, loser]);
    let queued = create(
        store,
        json!({
            "name":"rolling", "spec":{
                "parent_set_id":parent.set_id, "min_corr_liq":0.5,
                "rolling":{"step_bars":30,"window_bars":40,"eval_horizon":1,
                           "head_quantile":0.2,"auto_import_global":false}
            }
        }),
    )
    .unwrap();
    assert_eq!(queued.set.spec.parent_snapshot_version, Some(1));

    // Replace the eventual winner before a worker claims the first build.
    let added = admit(store, &mut data, &arena, "volume");
    store
        .update_mining_arena_factor_status(
            &arena.name,
            &original.to_string(),
            MiningArenaFactorStatus::Rejected,
            None,
        )
        .unwrap();
    let mut refresh = ArenaSnapshotRequest {
        set_id: parent.set_id,
        rebuild_set_ids: vec![queued.set.id],
        dry_run: true,
        ..Default::default()
    };
    let preview = store.import_arena_snapshot(STUDY, &refresh).unwrap();
    assert_eq!(preview.removed_ids, [original]);
    assert_eq!(preview.added_ids, [added]);
    refresh.preview_token = Some(preview.preview_token);
    refresh.dry_run = false;
    let updated = store.import_arena_snapshot(STUDY, &refresh).unwrap();
    let rebuilt = &updated.rebuilds[0];
    assert_eq!(rebuilt.set.spec.parent_snapshot_version, Some(2));

    let db = Connection::open(store.path()).unwrap();
    let attached = || -> Vec<(i64, String, String)> {
        db.prepare(
            "SELECT factor_id, origin, status FROM study_factors
             WHERE study_id=? ORDER BY factor_id",
        )
        .unwrap()
        .query_map([study.id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
    };
    assert!(attached().is_empty());
    let pool = ComputePool::new(2);
    let mut expected = Vec::new();
    for (set, winner) in [(&queued, original), (rebuilt, added)] {
        let task = claim(store, &data, set);
        let result = store
            .execute_study_factor_set_build(task, &mut data, Some(&pool), None)
            .unwrap()
            .unwrap();
        assert!(result.slices.len() >= 2);
        for slice in result.slices {
            assert_eq!(slice.factor_ids, [winner]);
            let evals = store
                .load_window_evals_by_hash(&slice.eval_config_hash, &[original, loser, added])
                .unwrap();
            assert!(evals.contains_key(&loser));
            assert!(evals.contains_key(&winner));
            if winner == original {
                assert!(!evals.contains_key(&added));
            }
        }
        store
            .write_tx(|tx| {
                let version = TaskStore::get_task_in(tx, task)?.unwrap().state_version;
                TaskStore::transition_task_state_in(tx, task, version, TaskStatus::Completed, NOW)?;
                Ok(())
            })
            .unwrap();
        expected.push((winner, "seeded".to_owned(), "evaluated".to_owned()));
        assert_eq!(attached(), expected);
    }

    store.advance_study(STUDY).unwrap();
    for (set, winner) in [(&queued, original), (rebuilt, added)] {
        let extended = KernelSession::with_local_cache(&mut data, &pool, |backend| {
            crate::factor_sets::extend_rolling_factor_set_slices(
                store, study.id, set.set.id, 2, backend, None,
            )
        })
        .unwrap();
        assert!(extended.iter().any(|s| s.segment_seq == 2));
        assert!(extended.iter().all(|s| s.factor_ids == [winner]));
    }
    assert_fk(&db);
}
