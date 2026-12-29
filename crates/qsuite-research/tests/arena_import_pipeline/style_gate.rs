use super::*;

#[test]
fn cached_and_fresh_reports_share_the_arena_style_gate() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let start = "2020-01-02";
    let end = "2023-12-31";
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "styles",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: start,
            end_date: end,
            max_abs_corr_size: Some(0.2),
            max_corr_vol: Some(0.3),
            ..Default::default()
        })
        .unwrap();
    let (cached, ch) = create_factor(
        &svc,
        MarketDomain::CnA,
        "cached",
        "cs_rank(open)",
        Some("2022-06-30"),
    );
    let (fresh, fh) = create_factor(
        &svc,
        MarketDomain::CnA,
        "fresh",
        "cs_rank(close)",
        Some("2022-06-30"),
    );
    let (good, gh) = create_factor(
        &svc,
        MarketDomain::CnA,
        "good",
        "cs_rank(high)",
        Some("2022-06-30"),
    );
    let report = |hash: &str| cn_a_report(hash, start, end, 1, 0.04, 1.8, 0.3, 12.);
    let mut cr = report(&ch);
    cr.research.as_mut().unwrap().corr_size = Some(-0.21);
    svc.save_factor_eval_in_arena(arena.id, &cached.to_string(), &cr)
        .unwrap();
    persist_fp(&db_path, &svc, cached, 2, start, end);
    let mut fr = report(&fh);
    fr.research.as_mut().unwrap().corr_vol = Some(0.31);
    let mut backend = MockBackend::new(start, end);
    backend.reports.insert(fresh, fr);
    backend.reports.insert(good, report(&gh));
    let target = arena.id.to_string();
    let run = svc
        .create_arena_import_run(
            &target,
            &ArenaImportOptions {
                factor_ids: Some(vec![cached, fresh, good]),
                record_rejections: true,
                ..Default::default()
            },
        )
        .unwrap();
    let out = svc
        .execute_arena_import_run_with_backend(run.run_id, &mut backend, None)
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done) = out else {
        panic!("interrupted")
    };
    assert_eq!(
        (
            done.eval_cache_hit_count,
            done.evaluated_count,
            done.accepted_count,
            done.quality_failed_count
        ),
        (1, 2, 1, 2)
    );
    let detail = svc
        .get_arena_import_detail(&target, run.run_id, None, 10, 0)
        .unwrap();
    for (id, failure) in [(cached, "high_abs_corr_size"), (fresh, "high_corr_vol")] {
        let item = detail.items.iter().find(|it| it.factor_id == id).unwrap();
        assert_eq!(item.outcome, ArenaImportOutcome::QualityFailed);
        assert!(item.eval_id.is_some());
        assert_eq!(item.eval_cache_hit, id == cached);
        let diag: serde_json::Value =
            serde_json::from_str(item.detail_json.as_ref().unwrap()).unwrap();
        assert_eq!(diag["style_failures"], serde_json::json!([failure]));
    }
    assert_eq!(
        svc.accepted_factor_ids_in_arena_for_horizon(arena.id, Some(1))
            .unwrap(),
        vec![good]
    );
}
