use super::*;
use qsuite_factor_service::{ArenaGatePatch, MiningArenaRecord};
use qsuite_factor_types::{
    eval::MonthlyMetrics,
    gate::{QualityGateConfig, QualityGateExplicit},
    gp::GpMineConfig,
};

#[test]
fn legacy_arena_inherits_5d_defaults_and_period_overrides_round_trip() {
    let dir = TempDir::new("v44-period-gates");
    let db_path = dir.0.join("factor.db");
    let mut conn = FactorService::open_at_version(&db_path, 44).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            name, market, bar_interval, universe, benchmark, neutralize, exec_price,
            fee_bps, min_list_days, start_date, end_date, ic_horizon, status, created_at, updated_at
        ) VALUES('legacy', 'cn_a', '1d', 'all-stock', '000300.SH', 'sector', 'open',
                 0.0, 60, '2023-01-01', '2023-12-31', 5, 'active',
                 '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')",
        [],
    )
    .unwrap();
    migrate_factor_schema(&mut conn).unwrap();
    drop(conn);
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let legacy = svc.get_mining_arena("legacy").unwrap().arena;
    let mut defaults = QualityGateConfig::default();
    legacy.tighten_quality_gate(&mut defaults);
    assert_eq!(defaults.min_ic_periods, Some(40));
    assert_eq!(defaults.min_positive_year_ratio, Some(0.6));
    assert_eq!(defaults.max_single_year_pnl_share, Some(0.6));
    assert!(legacy.admission_gate().is_none());
    assert!(
        serde_json::to_value(&legacy)
            .unwrap()
            .get("min_ic_periods")
            .is_none()
    );

    let short = svc
        .update_mining_arena(
            "legacy",
            UpdateMiningArenaInput {
                min_ic_periods: ArenaGatePatch::Set(None),
                min_positive_year_ratio: ArenaGatePatch::Set(None),
                max_single_year_pnl_share: ArenaGatePatch::Set(None),
                min_positive_month_ratio: ArenaGatePatch::Set(Some(0.5)),
                max_single_month_pnl_share: ArenaGatePatch::Set(Some(0.75)),
                ..Default::default()
            },
        )
        .unwrap()
        .arena;
    let value = serde_json::to_value(&short).unwrap();
    assert_eq!(value.get("min_ic_periods"), Some(&serde_json::Value::Null));
    assert_eq!(
        serde_json::from_value::<MiningArenaRecord>(value).unwrap(),
        short
    );
    let mut gp = GpMineConfig::default();
    short.tighten_gp_config(&mut gp);
    assert_eq!(gp.fitness.min_ic_periods, 0);
    assert_eq!(gp.quality_gate.min_ic_periods, None);
    assert_eq!(gp.quality_gate.min_positive_year_ratio, None);
    assert_eq!(gp.quality_gate.max_single_year_pnl_share, None);
    assert_eq!(gp.quality_gate.min_positive_month_ratio, Some(0.5));
    assert_eq!(gp.quality_gate.max_single_month_pnl_share, Some(0.75));
    gp.fitness.min_ic_periods = 23;
    gp.quality_gate.min_ic_periods = Some(15);
    short.tighten_gp_config_with_explicit(
        &mut gp,
        QualityGateExplicit {
            min_ic_periods: true,
            ..Default::default()
        },
        true,
    );
    assert_eq!(gp.quality_gate.min_ic_periods, Some(15));
    assert_eq!(gp.fitness.min_ic_periods, 23);

    let custom = svc
        .update_mining_arena(
            "legacy",
            UpdateMiningArenaInput {
                min_ic_periods: ArenaGatePatch::Set(Some(100)),
                min_positive_year_ratio: ArenaGatePatch::Inherit,
                ..Default::default()
            },
        )
        .unwrap()
        .arena;
    let mut gate = QualityGateConfig::default();
    custom.tighten_quality_gate(&mut gate);
    assert_eq!(gate.min_ic_periods, Some(100));
    assert_eq!(gate.min_positive_year_ratio, Some(0.6));
    assert_eq!(gate.max_single_year_pnl_share, None);
    assert_eq!(gate.min_positive_month_ratio, Some(0.5));
    assert_eq!(gate.max_single_month_pnl_share, Some(0.75));
}

#[test]
fn monthly_gate_cache_preview_and_execution_both_skip_legacy_eval_until_refreshed() {
    let dir = TempDir::new("monthly-cache");
    let path = dir.0.join("factor.db");
    let svc = FactorService::open_pool_default(&path).unwrap();
    let target = create_cn_a_arena(&svc, "short", "2023-01-01", "2023-12-31", 1);
    let legacy = svc.get_mining_arena("short").unwrap().arena;
    let short = svc
        .update_mining_arena(
            "short",
            UpdateMiningArenaInput {
                max_single_month_pnl_share: ArenaGatePatch::Set(Some(0.7)),
                ..Default::default()
            },
        )
        .unwrap()
        .arena;
    let (id, hash) = create_cn_a_factor(&svc, "rank", "cs_rank(open)", Some("2022-03-01"));
    let mut report = cn_a_report(&hash, "ev-month", "2023-01-01", "2023-12-31", 1, 0.03, 1.4);
    report.monthly_breakdown = vec![MonthlyMetrics {
        year: 2023,
        month: 1,
        excess_pnl: 2.0,
    }];
    let archive = || {
        svc.save_factor_eval_in_arena(target, &id.to_string(), &report)
            .unwrap()
    };
    let read = |arena: &MiningArenaRecord| {
        svc.load_cn_a_import_cache(arena, &[id], "ev-month", "fp-missing", (100, 60))
            .unwrap()
    };
    let options = ArenaImportOptions {
        factor_ids: Some(vec![id]),
        ..Default::default()
    };
    let preview = |key| {
        svc.preview_arena_import("short", &options, key)
            .unwrap()
            .eval_cache_hit_count
    };

    archive();
    assert_eq!(
        read(&short)[&id].report.monthly_breakdown,
        report.monthly_breakdown
    );
    assert_eq!(preview(Some("ev-month")), 1);
    assert_eq!(preview(None), 1);
    svc.write_tx(|tx| {
        tx.execute("UPDATE factor_evals SET detail_json=json_remove(detail_json, '$.monthly_breakdown') WHERE factor_id=?1", [id])?;
        Ok(())
    }).unwrap();
    assert!(read(&legacy)[&id].report.monthly_breakdown.is_empty());
    assert!(read(&short).is_empty());
    svc.write_tx(|tx| {
        tx.execute("UPDATE factor_evals SET detail_json=json_set(detail_json, '$.monthly_breakdown', json('[]')) WHERE factor_id=?1", [id])?;
        Ok(())
    }).unwrap();
    assert!(read(&short).is_empty());
    assert_eq!(preview(Some("ev-month")), 0);
    assert_eq!(preview(None), 0);
    archive();
    assert_eq!(
        read(&short)[&id].report.monthly_breakdown,
        report.monthly_breakdown
    );

    svc.create_arena_import_run("short", &options).unwrap();
    let update = |value| {
        svc.update_mining_arena(
            "short",
            UpdateMiningArenaInput {
                max_single_month_pnl_share: ArenaGatePatch::Set(value),
                ..Default::default()
            },
        )
    };
    assert_eq!(
        update(Some(0.7)).unwrap().arena.max_single_month_pnl_share,
        Some(Some(0.7))
    );
    assert!(matches!(update(None), Err(FactorServiceError::Conflict(_))));
}
