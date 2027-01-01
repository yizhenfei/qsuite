use super::*;

fn capped() -> FactorSetFilterSpec {
    let mut filter = spec();
    filter.research.min_top5_ir_5d = Some(1.);
    filter.min_net_top5_excess_5d = None;
    filter.sort_by = FactorSetPriority::Top5Ir5d;
    filter.max_factors = Some(3);
    filter.include_ids = vec![70];
    filter
}

#[test]
fn prefetch_only_populates_one_prefix_and_foreground_rechecks_newly_committed_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
    let (compiled, prepared, mut prefetch) = fixture(&store, 75);
    let spec = capped();
    let w = WindowEvaluation {
        store: &store,
        prepared: &prepared,
        spec: &spec,
        compiled: &compiled,
        input_digest: "one",
        ann: 242.,
        stop: None,
    };
    w.prefetch(&mut prefetch).unwrap();
    assert_eq!(prefetch.screened.len(), 74);
    assert_eq!(prefetch.full.evaluated_ids.len(), 33);
    assert_eq!(&prefetch.full.evaluated_ids[..5], &[70, 1, 4, 2, 3]);
    assert_eq!(prefetch.full.evaluated_ids.last(), Some(&33));
    let mut idle = Worker::new(&prepared);
    w.prefetch(&mut idle).unwrap();
    assert!(idle.forecasts.is_empty());
    let required = HashSet::from([70]);
    let probe = w
        .probe(&required, &[], |_, _, _| panic!("warm probe"))
        .unwrap();
    let mut ranking = w
        .finish(&mut idle, probe, |_, _, _| panic!("no fill yet"))
        .unwrap();
    assert_eq!(ranking.partial_end, Some(4));
    assert_eq!(ranking.deferred(), 41);
    let mut other = Worker::new(&prepared);
    let mut owner = Some(
        w.probe(&HashSet::from([70, 34, 35, 36]), &[], |_, _, _| Ok(()))
            .unwrap(),
    );
    w.extend(&mut idle, &mut ranking, |stage, done, total| {
        if stage == "等待同窗评测" {
            assert_eq!((done, total), (0, 0));
            w.finish(&mut other, owner.take().unwrap(), |_, _, _| Ok(()))?;
        }
        Ok(())
    })
    .unwrap();
    assert!(owner.is_none());
    assert_eq!(other.full.evaluated_ids, [34, 35, 36]);
    assert_eq!(idle.full.evaluated_ids, (37..=65).collect::<Vec<_>>());
    assert_eq!(
        ranking.partial_end,
        Some(4),
        "equal IRs are still undecided"
    );
    assert_eq!(ranking.deferred(), 9);
    w.extend(&mut idle, &mut ranking, |_, _, _| Ok(())).unwrap();
    assert_eq!(ranking.partial_end, None);
    assert_eq!(ranking.items.len(), 74);
    assert_eq!(ranking.stats.evaluated, 38);
    assert_eq!(
        idle.forecasts,
        [
            (ComputeKind::EvalSeeds, 29, 29),
            (ComputeKind::EvalSeeds, 0, 0),
            (ComputeKind::EvalSeeds, 9, 9),
            (ComputeKind::EvalSeeds, 0, 0),
        ]
    );
}

#[test]
fn incompatible_sort_and_unbounded_sets_do_not_defer_reports() {
    for (index, sort, cap) in [
        (1, FactorSetPriority::NetTop5Excess10d, Some(3)),
        (2, FactorSetPriority::Top5Ir5d, None),
        (3, FactorSetPriority::Fitness, Some(3)),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
        let (compiled, prepared, mut worker) = fixture(&store, 70);
        let mut filter = capped();
        filter.sort_by = sort;
        filter.max_factors = cap;
        let w = WindowEvaluation {
            store: &store,
            prepared: &prepared,
            spec: &filter,
            compiled: &compiled,
            input_digest: "one",
            ann: 242.,
            stop: None,
        };
        let probe = w
            .probe(&HashSet::from([70]), &[], |_, _, _| Ok(()))
            .unwrap();
        let r = w.finish(&mut worker, probe, |_, _, _| Ok(())).unwrap();
        assert_eq!(r.partial_end, None, "case {index}");
        assert_eq!(r.stats.evaluated, 69);
        assert_eq!(r.items.len(), 69);
    }
}

#[test]
fn a_missing_report_or_a_score_above_the_bound_cannot_extend_a_committed_prefix() {
    for missing in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
        let (compiled, prepared, mut worker) = fixture(&store, 70);
        let spec = capped();
        let w = WindowEvaluation {
            store: &store,
            prepared: &prepared,
            spec: &spec,
            compiled: &compiled,
            input_digest: "bound",
            ann: 242.,
            stop: None,
        };
        let probe = w
            .probe(&HashSet::from([70]), &[], |_, _, _| Ok(()))
            .unwrap();
        let mut ranking = w.finish(&mut worker, probe, |_, _, _| Ok(())).unwrap();
        let original = ranking.items.clone();
        if !missing {
            worker.corrupt = Some(|out| {
                let ComputeResponse::SeedsEvaluated(out) = out else {
                    panic!()
                };
                let report = out.items[0].report.as_mut().unwrap();
                report.research.as_mut().unwrap().top5_ir_5d = Some(8.);
            });
        }
        let outcome = w.extend(&mut worker, &mut ranking, |_, done, total| {
            if missing && done == total {
                store.write_tx(|tx| {
                    assert_eq!(
                        tx.execute("DELETE FROM factor_evals WHERE factor_id=34", [])?,
                        1
                    );
                    Ok(())
                })?;
            }
            Ok(())
        });
        let expected = if missing {
            "incomplete rolling evaluation cache"
        } else {
            "full rolling score exceeds initial screen bound"
        };
        assert!(matches!(outcome, Err(FactorServiceError::InvalidInput(msg)) if msg == expected));
        assert_eq!(ranking.items, original);
        assert_eq!(ranking.partial_end, Some(4));
        assert_eq!(
            worker.forecasts.last(),
            Some(&(ComputeKind::EvalSeeds, 0, 0))
        );
    }
}
