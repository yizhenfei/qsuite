use super::*;
use qsuite_factor_types::eval::MonthlyMetrics;

#[test]
fn short_import_recomputes_legacy_cache_and_explains_monthly_rejections() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&path).unwrap();
    let start = "2023-01-03";
    let end = "2023-12-29";
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "short",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: start,
            end_date: end,
            min_ic_periods: Some(None),
            min_positive_year_ratio: Some(None),
            max_single_year_pnl_share: Some(None),
            min_positive_month_ratio: Some(Some(0.75)),
            max_single_month_pnl_share: Some(Some(0.5)),
            ..Default::default()
        })
        .unwrap();
    let (legacy, old_hash) = create_factor(
        &svc,
        MarketDomain::CnA,
        "legacy",
        "cs_rank(open)",
        Some(end),
    );
    let (spike, hash) = create_factor(
        &svc,
        MarketDomain::CnA,
        "spike",
        "cs_rank(close)",
        Some(end),
    );
    let mut backend = MockBackend::new(start, end);
    let report = |hash: &str, pnls: &[f64]| {
        let mut report = cn_a_report(hash, start, end, 1, 0.04, 1.8, 0.3, 12.);
        report.ic.periods = 4;
        report.rank_ic.periods = 4;
        report.yearly_breakdown.truncate(1);
        report.monthly_breakdown = pnls
            .iter()
            .enumerate()
            .map(|(index, &excess_pnl)| MonthlyMetrics {
                year: 2023,
                month: (index + 1) as u8,
                excess_pnl,
            })
            .collect();
        report
    };
    for (id, rep) in [
        (legacy, report(&old_hash, &[])),
        (spike, report(&hash, &[9., 1., -1., 0.])),
    ] {
        svc.save_factor_eval_in_arena(arena.id, &id.to_string(), &rep)
            .unwrap();
        persist_fp(&path, &svc, id, 2, start, end);
    }
    backend
        .reports
        .insert(legacy, report(&old_hash, &[1., 1., 2., -1.]));
    let target = arena.id.to_string();
    let run = svc
        .create_arena_import_run(
            &target,
            &ArenaImportOptions {
                factor_ids: Some(vec![legacy, spike]),
                record_rejections: true,
                ..Default::default()
            },
        )
        .unwrap();
    let outcome = svc
        .execute_arena_import_run_with_backend(run.run_id, &mut backend, None)
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done) = outcome else {
        panic!("interrupted")
    };
    assert_eq!(
        (
            done.eval_cache_hit_count,
            done.evaluated_count,
            done.accepted_count,
            done.quality_failed_count
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(backend.seen_need_eval, vec![(legacy, true, true)]);
    let detail = svc
        .get_arena_import_detail(&target, run.run_id, None, 10, 0)
        .unwrap();
    let cached = detail
        .items
        .iter()
        .find(|it| it.factor_id == spike)
        .unwrap();
    let diag: serde_json::Value =
        serde_json::from_str(cached.detail_json.as_ref().unwrap()).unwrap();
    assert_eq!(
        diag["failures"],
        serde_json::json!(["unstable_months", "single_month_concentration"])
    );
    assert_eq!(diag["positive_month_ratio"], 0.5);
    assert_eq!(diag["max_single_month_pnl_share"], 0.9);
    let hash = &report(&old_hash, &[]).eval_config_hash;
    let refreshed = svc
        .load_cn_a_import_cache(&arena, &[legacy], hash, TEST_FP_HASH, TEST_DIMS)
        .unwrap();
    assert_eq!(refreshed[&legacy].report.monthly_breakdown.len(), 4);
}
