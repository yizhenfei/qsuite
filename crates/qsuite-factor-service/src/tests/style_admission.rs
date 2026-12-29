use super::*;
use qsuite_factor_types::{eval::ResearchMetrics, gate::StyleGateConfig, gp::GpMineConfig};

#[test]
fn arena_style_migration_preserves_legacy_contract_and_accepts_new_thresholds() {
    let dir = DirGuard(Fixture::empty_dir());
    std::fs::create_dir_all(&dir.0).unwrap();
    let path = dir.0.join("factors.db");
    let db = FactorService::open_at_version(&path, 41).unwrap();
    db.execute_batch("INSERT INTO mining_arenas (
        id, market, bar_interval, fee_bps, name, description, universe, benchmark, min_list_days,
        neutralize, exec_price, start_date, end_date, ic_horizon, min_rank_ic, status, created_at, updated_at
    ) VALUES(17,'cn_a','1d',10,'old','legacy','all-stock','000300.SH',60,'sector','open',
        '2019-01-02','2022-12-30',5,0.01,'active','old','old');").unwrap();
    drop(db);
    let store = FactorService::open_pool_default(&path).unwrap();
    let old = store.get_mining_arena("17").unwrap().arena;
    assert_eq!(old.name, "old");
    assert_eq!(old.ic_horizon, 5);
    assert_eq!(old.min_rank_ic, Some(0.01));
    assert!(old.style_gate().is_empty());
    let updated = store
        .update_mining_arena(
            "old",
            UpdateMiningArenaInput {
                max_abs_corr_size: Some(Some(0.2)),
                ..Default::default()
            },
        )
        .unwrap()
        .arena;
    assert_eq!(updated.max_abs_corr_size, Some(0.2));
    assert_eq!(updated.min_rank_ic, old.min_rank_ic);
    drop(store);
    let db = Connection::open(&path).unwrap();
    for (key, invalid) in [
        ("min_corr_vol", -1.1),
        ("max_corr_size", 1.1),
        ("max_abs_corr_vol", -0.1),
    ] {
        assert!(
            db.execute(
                &format!("UPDATE mining_arenas SET {key} = ?1 WHERE id=17"),
                [invalid]
            )
            .is_err()
        );
    }
    assert_fk(&db);
}

#[test]
fn arena_style_checks_the_bound_report_only_when_admitting() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let arena = test_range(store, "style");
    store
        .update_mining_arena(
            "style",
            UpdateMiningArenaInput {
                max_abs_corr_size: Some(Some(0.2)),
                ..Default::default()
            },
        )
        .unwrap();
    let factor =
        mining_factor_in_range(store, arena.id, "ts_mean(close, 5)", FactorStatus::Rejected);
    let target = factor.id.to_string();
    let promote = || {
        store.update_mining_arena_factor_status(
            "style",
            &target,
            MiningArenaFactorStatus::Accepted,
            None,
        )
    };
    assert!(
        promote()
            .unwrap_err()
            .to_string()
            .contains("high_abs_corr_size")
    );
    store
        .update_mining_arena_factor_status(
            "style",
            &target,
            MiningArenaFactorStatus::Rejected,
            Some("archived"),
        )
        .unwrap();
    for (corr, allowed) in [(0.3, false), (-0.2, true)] {
        let mut eval = report(&factor, "000300.SH");
        eval.eval_config_hash = format!("size-{corr}");
        eval.research = Some(ResearchMetrics {
            corr_size: Some(corr),
            ..Default::default()
        });
        let (_, id) = store
            .save_factor_eval_in_arena(arena.id, &target, &eval)
            .unwrap();
        let upsert = store.write_tx(|tx| {
            FactorService::upsert_mining_arena_factor_in(
                tx,
                arena.id,
                factor.id,
                id,
                MiningArenaFactorStatus::Accepted,
                None,
                MiningArenaFactorOrigin::Llm,
            )
        });
        if allowed {
            upsert.unwrap();
            promote().unwrap();
        } else {
            assert!(
                upsert
                    .unwrap_err()
                    .to_string()
                    .contains("high_abs_corr_size")
            );
            assert_eq!(
                store.get_factor_in_arena(arena.id, &target).unwrap().status,
                FactorStatus::Rejected
            );
        }
    }
    assert_eq!(
        store.get_factor_in_arena(arena.id, &target).unwrap().status,
        FactorStatus::Accepted
    );
    assert!(matches!(
        store.update_mining_arena(
            "style",
            UpdateMiningArenaInput {
                max_abs_corr_size: Some(None),
                ..Default::default()
            }
        ),
        Err(FactorServiceError::Conflict(_))
    ));
    let error = store
        .update_mining_arena(
            "style",
            UpdateMiningArenaInput {
                universe: Some("all-etf"),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert!(
        matches!(error,FactorServiceError::InvalidInput(ref msg) if msg.contains("max_abs_corr_size"))
    );
}

#[test]
fn gp_style_config_snapshot_intersects_arena_even_for_direct_store_calls() {
    let fixture = Fixture::empty();
    let store = &fixture.store;
    let arena = test_range(store, "gp-style");
    store
        .update_mining_arena(
            "gp-style",
            UpdateMiningArenaInput {
                max_abs_corr_size: Some(Some(0.2)),
                min_corr_vol: Some(Some(-0.4)),
                ..Default::default()
            },
        )
        .unwrap();
    let submit = |floor| {
        store.create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "style",
            submitted_by: None,
            config: &GpMineConfig {
                style_gate: StyleGateConfig {
                    min_corr_size: Some(floor),
                    max_abs_corr_size: Some(0.5),
                    ..Default::default()
                },
                ..Default::default()
            },
        })
    };
    assert!(
        submit(0.3)
            .unwrap_err()
            .to_string()
            .contains("empty intersection")
    );
    let run = submit(-0.1).unwrap();
    let config: GpMineConfig = serde_json::from_str(&run.config_json).unwrap();
    assert_eq!(config.style_gate.max_abs_corr_size, Some(0.2));
    assert_eq!(config.style_gate.min_corr_vol, Some(-0.4));
    assert_eq!(config.style_gate.min_corr_size, Some(-0.1));
    assert_eq!(run.config_hash, config.config_hash());
}
