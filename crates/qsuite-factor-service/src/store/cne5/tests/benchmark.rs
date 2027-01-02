//! Check the full ranking and first page in every build. Measure warm queries in release.
use super::*;
use qsuite_factor::{FactorSpec, check_factor};
use std::time::{Duration, Instant};

#[test]
fn cached_expression_screen_5000() {
    let (warmups, rounds) = if cfg!(debug_assertions) {
        (0, 1)
    } else {
        (5, 101)
    };
    let (_dir, service, mut archive) = fixture();
    let ids: Vec<i64> = (100..5100).collect();
    let mut expected = Vec::new();
    service.write_tx(|tx| {
        let mut factor = tx.prepare(
            "INSERT INTO factors(id,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
             VALUES(?1,'manual',?2,?3,?4,?5,'now','now')",
        )?;
        let mut member = tx.prepare(
            "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
             VALUES(1,?1,'accepted','manual','now','now')",
        )?;
        for (i, &id) in ids.iter().enumerate() {
            let expr = format!(
                "[steps]\noutput='cs_rank(ts_delta(close,{})) + cs_rank(ts_delta(open,{}))'",
                i % 100 + 1,
                i / 100 + 1
            );
            let checked = check_factor(&FactorSpec::parse_toml(&expr).unwrap()).unwrap();
            factor.execute(params![id, checked.expr_toml, checked.expr_hash, checked.canonical_hash, checked.oriented_canonical_hash])?;
            member.execute([id])?;
            let r2 = (i * 17 % 100) as i32;
            let ir = (i * 37 % 101) as i32 - 50;
            archive.summary.r2_total_mean = Some(f64::from(r2) / 100.);
            archive.summary.r2_style_mean = Some(f64::from(r2) / 200.);
            archive.summary.pure_rank_ic_ann_ir_5d = Some(f64::from(ir) / 10.);
            FactorService::archive_factor_cne5_in(tx, id, &archive)?;
            if r2 <= 70 && ir >= -20 && ir.abs() >= 15 {
                expected.push((-ir, id));
            }
        }
        tx.execute("DELETE FROM study_factors WHERE factor_id=7 AND study_id=1", [])?;
        Ok(())
    }).unwrap();
    expected.sort_unstable();
    let expected: Vec<_> = expected.into_iter().map(|(_, id)| id).collect();
    let db = service.initialized_reader().unwrap();
    let study = load_study(&db, Some(archive.study_id)).unwrap();
    let window = Cne5Window {
        study_id: study.id,
        segment: archive.segment_seq,
        ret_kind: archive.ret_kind,
        spec_hash: archive.cne5_spec_hash,
        end: archive.end_date,
    };
    let filter = Cne5Filter {
        max_r2_total: Some(0.75),
        max_r2_style: Some(0.35),
        min_pure_rank_ic_ann_ir_5d: Some(-2.),
        min_abs_pure_rank_ic_ann_ir_5d: Some(1.5),
        cne5_ret_kind: Some(window.ret_kind),
    };
    let measure = || {
        let start = Instant::now();
        let metrics = screening::load(
            &db,
            &study,
            window.segment,
            window.ret_kind,
            Some(&window),
            &ids,
        )
        .unwrap();
        let loaded = start.elapsed();
        let mut ranked: Vec<_> = metrics
            .iter()
            .filter_map(|(&id, m)| {
                filter
                    .matches(Some(m), false)
                    .then_some((id, m.pure_rank_ic_ann_ir_5d?))
            })
            .collect();
        ranked.sort_unstable_by(|(a, x), (b, y)| y.total_cmp(x).then(a.cmp(b)));
        let total = start.elapsed();
        assert_eq!(metrics.len(), ids.len());
        assert!(
            ranked
                .iter()
                .map(|&(id, _)| id)
                .eq(expected.iter().copied())
        );
        (loaded, total - loaded, total)
    };
    for _ in 0..warmups {
        measure();
    }
    let samples: Vec<_> = (0..rounds).map(|_| measure()).collect();
    let report = |label, mut timings: Vec<Duration>| {
        if timings.len() == 1 {
            return;
        }
        timings.sort_unstable();
        let last = timings.len() - 1;
        println!(
            "{label} p50={:.3?} p95={:.3?}",
            timings[last / 2],
            timings[last * 95 / 100]
        );
    };
    println!(
        "expressions={} selected={} samples={}",
        ids.len(),
        expected.len(),
        samples.len()
    );
    report("load", samples.iter().map(|s| s.0).collect());
    report("filter_sort", samples.iter().map(|s| s.1).collect());
    report("total", samples.iter().map(|s| s.2).collect());
    drop(db);

    // Also time the actual service path, including the SQL candidate scan,
    // first-page hydration, status counts and segment history.
    let service = service.with_cne5_window(window);
    let query = ListFactorsQuery {
        study_id: Some(study.id),
        cne5: filter,
        sort: FactorSortField::PureRankIcAnnIr5d,
        limit: 50,
        ..Default::default()
    };
    let page = || {
        let start = Instant::now();
        let page = service.list_factors_page(&query).unwrap();
        let elapsed = start.elapsed();
        assert_eq!(page.total, expected.len());
        assert_eq!(page.cne5_coverage.unwrap().candidate_count, ids.len());
        assert!(
            page.items
                .iter()
                .map(|i| i.factor.id)
                .eq(expected[..50].iter().copied())
        );
        elapsed
    };
    for _ in 0..warmups {
        page();
    }
    report("list_page_50", (0..rounds).map(|_| page()).collect());
}
