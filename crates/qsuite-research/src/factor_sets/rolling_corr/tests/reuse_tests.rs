use super::*;

fn candidates(n: i64) -> Vec<Candidate> {
    (1..=n)
        .map(|id| Candidate {
            id,
            expr: id.to_string(),
            hash: String::new(),
            warmup: 0,
            field_groups: vec![],
        })
        .collect()
}

fn window() -> PrepareSeedEvalOutput {
    PrepareSeedEvalOutput {
        panel_scope: "snapshot-a".into(),
        eval_config_hash: "eval-1".into(),
        ..prepared()
    }
}

#[test]
fn an_unbound_snapshot_or_window_never_reads_or_seeds_the_cache() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("corr.db")).unwrap();
    let compiled = candidates(2);
    let mut backend = Mock::default();
    for cfg in [
        PrepareSeedEvalOutput {
            panel_scope: String::new(),
            ..window()
        },
        PrepareSeedEvalOutput {
            eval_config_hash: String::new(),
            ..window()
        },
    ] {
        let mut cache = WindowCorrelations::new(&store, &cfg, &compiled);
        assert!(matches!(
            cache.compare(&mut backend, &[1, 2], &[], 0.8, None),
            Err(FactorServiceError::InvalidInput(_))
        ));
        assert_eq!((cache.hits, cache.computed, cache.blocks), (0, 0, 0));
    }
    let prepared = window();
    let mut cache = WindowCorrelations::new(&store, &prepared, &compiled);
    assert!(matches!(
        cache.compare(&mut backend, &[1, 3], &[], 0.8, None),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert_eq!(backend.streams, 0);
}

#[test]
fn later_kept_pages_only_compare_survivors_and_remain_reusable_after_relaxation() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("corr.db")).unwrap();
    let compiled = candidates(610);
    let prep = window();
    let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
    let kept: Vec<_> = (101..=610).collect();
    let mut first = Mock::default();
    let result = cache
        .compare(&mut first, &[1, 2, 3], &kept, 0.8, None)
        .unwrap();
    assert_eq!(result.against_kept, HashSet::from([1]));
    assert_eq!(first.supply, [3 * 256, 0, 2 * 254, 0]);
    assert!(!first.pairs.contains(&(1, 357)));
    assert!(first.pairs.contains(&(3, 610)));
    let mut hot = Mock::default();
    let conflict = cache.compare(&mut hot, &[1], &kept, 0.8, None).unwrap();
    assert!(conflict.conflicts(1, &[]));
    assert_eq!(hot.streams, 0);
    let relaxed = cache
        .compare(&mut hot, &[1, 2, 3], &kept, 0.95, None)
        .unwrap();
    assert!(relaxed.against_kept.is_empty());
    assert_eq!(hot.supply, [254, 0]);
    assert_eq!(hot.pairs, (357..=610).map(|id| (1, id)).collect());
    assert_eq!(cache.computed, 3 * kept.len());
}

#[test]
fn restart_threshold_reversal_and_zero_overlap_need_no_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("corr.db");
    let compiled = candidates(101);
    let prep = window();
    {
        let store = FactorService::open_pool_default(&path).unwrap();
        let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
        let mut backend = Mock::default();
        let actual = cache
            .compare(&mut backend, &[1, 2, 3, 4], &[101], 0.8, None)
            .unwrap();
        assert_eq!(actual.against_kept, HashSet::from([1]));
        assert_eq!(backend.supply, [4, 0]);
        assert_eq!((cache.hits, cache.computed, cache.blocks), (0, 4, 1));
    }
    let store = FactorService::open_pool_default(&path).unwrap();
    let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
    let mut backend = Mock::default();
    for (limit, expected) in [(0.9, vec![]), (0.8, vec![1]), (0.7, vec![1, 2, 4])] {
        let again = cache
            .compare(&mut backend, &[4, 3, 2, 1], &[101], limit, None)
            .unwrap();
        assert_eq!(again.against_kept, expected.into_iter().collect());
    }
    let reversed = cache
        .compare(&mut backend, &[101], &[1], 0.8, None)
        .unwrap();
    assert!(reversed.conflicts(101, &[]));
    let peer = cache
        .compare(&mut backend, &[101, 1], &[], 0.8, None)
        .unwrap();
    assert!(peer.conflicts(1, &[101]));
    assert_eq!((cache.hits, cache.computed, cache.blocks), (14, 0, 0));
    assert!(backend.pairs.is_empty() && backend.supply.is_empty());
    assert_eq!(backend.streams, 0);
}

#[test]
fn only_missing_rectangles_are_dispatched_and_known_conflicts_prune_rows() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("corr.db")).unwrap();
    let compiled = candidates(106);
    let prep = window();
    let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
    let mut backend = Mock::default();
    cache
        .compare(&mut backend, &[1, 2, 3, 4], &[101], 0.8, None)
        .unwrap();
    let mut extra = Mock::default();
    let result = cache
        .compare(&mut extra, &[1, 2, 3, 4, 5], &[101, 102, 103], 0.8, None)
        .unwrap();
    assert_eq!(result.against_kept, HashSet::from([1]));
    assert_eq!((cache.hits, cache.computed, cache.blocks), (4, 13, 3));
    assert_eq!(extra.supply, [9, 0]);
    assert_eq!(
        extra.pairs,
        HashSet::from([
            (2, 102),
            (2, 103),
            (3, 102),
            (3, 103),
            (4, 102),
            (4, 103),
            (5, 101),
            (5, 102),
            (5, 103)
        ])
    );
    let mut peers = Mock::default();
    let result = cache
        .compare(&mut peers, &[1, 2, 3, 101], &[], 0.8, None)
        .unwrap();
    assert_eq!(result.within_wave, HashSet::from([(1, 101), (2, 3)]));
    assert_eq!(peers.pairs, HashSet::from([(1, 2), (1, 3), (2, 3)]));
    let mut relaxed = Mock::default();
    assert!(
        cache
            .compare(&mut relaxed, &[1, 2, 3, 4, 5], &[101, 102, 103], 1., None)
            .unwrap()
            .against_kept
            .is_empty()
    );
    assert_eq!(relaxed.pairs, HashSet::from([(1, 102), (1, 103)]));
}

#[test]
fn snapshot_window_and_source_identity_control_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("corr.db")).unwrap();
    let mut compiled = candidates(101);
    let prep = window();
    for cfg in [
        prep.clone(),
        PrepareSeedEvalOutput {
            panel_scope: "snapshot-b".into(),
            ..prep.clone()
        },
        PrepareSeedEvalOutput {
            eval_config_hash: "eval-2".into(),
            ..prep.clone()
        },
    ] {
        let mut cache = WindowCorrelations::new(&store, &cfg, &compiled);
        let mut backend = Mock::default();
        cache
            .compare(&mut backend, &[1, 2], &[101], 0.8, None)
            .unwrap();
        assert_eq!(backend.supply, [2, 0]);
    }
    compiled[1].expr.push_str(" + 0");
    let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
    // Abort just before the mock consumes the changed expression. Only
    // the pair touching that source may reach the dispatch forecast.
    let mut backend = Mock {
        fault: Fault::Truncate,
        ..Mock::default()
    };
    assert!(
        cache
            .compare(&mut backend, &[1, 2], &[101], 0.8, None)
            .is_err()
    );
    assert_eq!(backend.supply, [1, 0]);
    assert_eq!((cache.hits, cache.blocks), (1, 1));
}

#[test]
fn failed_streams_never_publish_a_partial_cache_and_cancelled_hits_stay_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("corr.db")).unwrap();
    let compiled = candidates(24);
    let wave: Vec<_> = (1..=24).collect();
    let prep = window();
    for fault in [
        Fault::Truncate,
        Fault::CancelAfterDelivery,
        Fault::BadPairs(|p| p[0].overlap_days = 0),
    ] {
        let mut backend = Mock {
            fault,
            ..Mock::default()
        };
        let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
        assert!(cache.compare(&mut backend, &wave, &[], 0.8, None).is_err());
        assert_eq!(cache.hits, 0);
    }
    let mut cache = WindowCorrelations::new(&store, &prep, &compiled);
    let mut backend = Mock::default();
    cache.compare(&mut backend, &wave, &[], 0.8, None).unwrap();
    assert_eq!((cache.hits, cache.computed, cache.blocks), (0, 276, 5));
    assert_eq!(backend.supply, [300, 0]);
    let stop = AtomicBool::new(true);
    assert!(matches!(
        cache.compare(&mut backend, &wave, &[], 0.8, Some(&stop)),
        Err(FactorServiceError::Interrupted(_))
    ));
    assert_eq!(backend.streams, 1);
}

#[test]
fn signed_rank_panel_direction_is_bit_exact_for_dense_sparse_and_tied_inputs() {
    let make = |step: usize, modulo: usize| {
        let dates: Vec<_> = (1..=4)
            .map(|i| TradeDate::from_ymd(2024, 1, i).unwrap())
            .collect();
        let rows = (0..4)
            .map(|d| {
                (d..257)
                    .step_by(step)
                    .map(|i| (i, ((i * 17 + d) % modulo) as f64))
                    .collect()
            })
            .collect();
        DedupRankPanel::new(std::sync::Arc::new(NeutralizedPanel::from_rows(
            dates, 257, rows, 0.9,
        )))
    };
    let panels = [
        make(1, 17),
        make(1, 19),
        make(19, 5),
        make(23, 11),
        make(1, 1),
    ];
    let mut compare = DedupRankPanel::signed_strict_correlator();
    for left in &panels {
        for right in &panels {
            let a = compare(left, 1, right).unwrap();
            let b = compare(right, 2, left).unwrap();
            assert_eq!(a.overlap_days, b.overlap_days);
            assert_eq!(a.mean_rank_corr.to_bits(), b.mean_rank_corr.to_bits());
        }
    }
}
