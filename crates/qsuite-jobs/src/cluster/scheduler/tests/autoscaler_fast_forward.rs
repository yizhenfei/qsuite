use super::autoscaler_demand::{
    build_ordered_rank_corr_batch, make_backtest_with_lookback, make_corr_matrix_req,
    prod_reconcile_fixture, set_unit, start_loopback_ecs,
};
use super::*;
use crate::autoscaler::{
    Capacity, DemandSlice, HostRelease, OrderedItemRun, SimMetrics, simulate_work_step_by_step,
    simulate_work_with_fast_forward_stats,
};
use crate::cluster::backend::retry_resource_busy_for_test;

fn make_demand_slice(kind: ComputeKind, core_secs: f64, parallelism: usize) -> DemandSlice {
    DemandSlice {
        task_id: None,
        kind,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 0,
        core_secs,
        parallelism,
        source: crate::DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: None,
        single_host: false,
        host_mem_mb: Vec::new(),
        chunked: None,
        ordered_runs: Vec::new(),
    }
}

fn make_host_cap(
    wid: u64,
    threads: usize,
    ready_secs: f64,
    safe_mb: u64,
    kinds: Vec<ComputeKind>,
) -> Capacity {
    let mut caps = WorkerCapabilities::new(true);
    caps.compute_kinds = kinds;
    let mut cap = Capacity::host(threads, ready_secs, safe_mb, caps);
    cap.worker_id = Some(wid);
    cap
}

fn assert_sim_bit_equal(label: &str, fast: SimMetrics, step: SimMetrics) {
    let eq = |a: f64, b: f64| {
        (a.is_infinite() && b.is_infinite() && a.is_sign_positive() == b.is_sign_positive())
            || (a - b).abs() < 1e-6
    };
    assert!(
        eq(fast.eta_secs, step.eta_secs),
        "{label}: eta mismatch fast={} step={}",
        fast.eta_secs,
        step.eta_secs
    );
    assert!(
        eq(fast.queued_eta_secs, step.queued_eta_secs),
        "{label}: queued_eta mismatch fast={} step={}",
        fast.queued_eta_secs,
        step.queued_eta_secs
    );
    assert!(
        eq(fast.gap_core_secs, step.gap_core_secs),
        "{label}: gap mismatch fast={} step={}",
        fast.gap_core_secs,
        step.gap_core_secs
    );
    assert!(
        eq(fast.forward_gap_core_secs, step.forward_gap_core_secs),
        "{label}: forward_gap mismatch fast={} step={}",
        fast.forward_gap_core_secs,
        step.forward_gap_core_secs
    );
    assert!(
        eq(
            fast.queued_forward_gap_core_secs,
            step.queued_forward_gap_core_secs
        ),
        "{label}: queued_forward_gap mismatch fast={} step={}",
        fast.queued_forward_gap_core_secs,
        step.queued_forward_gap_core_secs
    );
    assert!(
        eq(fast.total_tardiness_secs, step.total_tardiness_secs),
        "{label}: tardiness mismatch fast={} step={}",
        fast.total_tardiness_secs,
        step.total_tardiness_secs
    );
    assert_eq!(
        fast.any_overdue, step.any_overdue,
        "{label}: any_overdue mismatch"
    );
}

fn capacity_from_cluster(cluster: &WorkerCluster, snap: &SchedulerDemandSnapshot) -> Vec<Capacity> {
    let nodes = cluster.nodes.lock().unwrap();
    nodes
        .iter()
        .map(|(&wid, n)| {
            let hb = snap.host_budgets.get(&wid);
            Capacity {
                worker_id: Some(wid),
                threads: n.effective_threads(),
                ready_secs: 0.,
                memory_mb: n.hello.memory_limit_mb,
                safe_memory_mb: hb.map_or(n.hello.memory_limit_mb, |b| b.effective_safe_mb),
                resident_mem_mb: hb.map_or(0, |b| b.resident_mem_mb),
                reclaimable_cache_mb: hb.map_or(0, |b| b.reclaimable_cache_mb),
                memory_pressure: hb.is_some_and(|b| b.memory_pressure),
                accepts_new_queued: true,
                releases: hb.map_or_else(Vec::new, |b| b.releases.clone()),
                capabilities: n.hello.capabilities.clone(),
            }
        })
        .collect()
}

fn verify_snapshot_fast_forward_equiv(
    label: &str,
    cluster: &WorkerCluster,
    snap: &SchedulerDemandSnapshot,
    target_horizon: f64,
    expect_fast_forward: Option<bool>,
) -> (SimMetrics, usize) {
    let pool = capacity_from_cluster(cluster, snap);
    let starv = snap.effective_starvation_threshold_secs();
    let (fast, ff_rounds) =
        simulate_work_with_fast_forward_stats(&snap.work, &pool, pool.len(), target_horizon, starv);
    let step = simulate_work_step_by_step(&snap.work, &pool, pool.len(), target_horizon, starv);
    assert_sim_bit_equal(label, fast, step);
    if let Some(expected_ff) = expect_fast_forward {
        if expected_ff {
            assert!(
                ff_rounds > 0,
                "{label}: expected fast-forward rounds > 0, got 0"
            );
        } else {
            assert_eq!(ff_rounds, 0, "{label}: expected step-by-step fallback");
        }
    }
    (fast, ff_rounds)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_forward_heterogeneous_tail_reserves_final_round_and_matches_step_by_step() {
    // R10 Requirement 1:
    // A) Exact Tinglan R9 bug: 17C / 22,214 MB, used=22,024 (avail=190 MB), 164 MB in-flight
    //    until t=130s (70s left at t=60s), ordered 17x123 MB + 1x67 MB (10s/item).
    //    Real allocate() admits item 17 (123 MB) and item 18 (67 MB) concurrently at t=290s,
    //    finishing at t=300s (t=60s ETA=240s, within_target, 0 Spot).
    // B) 18 & 31..=34 items head/tail swap, 190 vs 189 MB 1 MB decision flip.
    // C) Exact-multiple vs remainder across R=1/2/3 + large homogeneous queue fast-forward proof.
    for (
        label,
        total_items,
        swap_head_tail,
        used_mb,
        expected_reason,
        expected_eta,
        expected_buys,
    ) in [
        (
            "18_17x123_plus_67_190mb",
            18usize,
            false,
            22_024u64,
            "within_target",
            240.,
            0usize,
        ),
        (
            "18_67_plus_17x123_190mb",
            18,
            true,
            22_024,
            "within_target",
            240.,
            0,
        ),
        (
            "18_17x123_plus_67_189mb_flip",
            18,
            false,
            22_025,
            "scale_up",
            250.,
            1,
        ),
        (
            "31_30x123_plus_67_190mb",
            31,
            false,
            22_024,
            "scale_up",
            370.,
            1,
        ),
        (
            "31_67_plus_30x123_190mb",
            31,
            true,
            22_024,
            "scale_up",
            370.,
            1,
        ),
        (
            "32_31x123_plus_67_190mb",
            32,
            false,
            22_024,
            "scale_up",
            380.,
            1,
        ),
        (
            "32_67_plus_31x123_190mb",
            32,
            true,
            22_024,
            "scale_up",
            380.,
            1,
        ),
        (
            "33_32x123_plus_67_190mb",
            33,
            false,
            22_024,
            "scale_up",
            390.,
            1,
        ),
        (
            "33_67_plus_32x123_190mb",
            33,
            true,
            22_024,
            "scale_up",
            390.,
            1,
        ),
        (
            "34_33x123_plus_67_190mb",
            34,
            false,
            22_024,
            "scale_up",
            400.,
            1,
        ),
        (
            "34_67_plus_33x123_190mb",
            34,
            true,
            22_024,
            "scale_up",
            400.,
            1,
        ),
    ] {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            local.hello.compute_threads = 17;
            local.telemetry.effective_threads = 17;
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.report_seq = 1;
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }

        // Running 164 MB RunBacktest until t=130s (70s left at t=60s).
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 130. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 10.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164, "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = used_mb;
            t.memory_reserved_mb = 164;
        }

        // Ordered RankCorrelation batch: (total_items - 1) x 123 MB + 1 x 67 MB (or swapped).
        let items: Vec<_> = (0..total_items)
            .map(|idx| {
                let is_small = if swap_head_tail {
                    idx == 0
                } else {
                    idx + 1 == total_items
                };
                let req = if is_small {
                    make_corr_matrix_req(vec![(idx + 1) as i64], vec![])
                } else {
                    make_corr_matrix_req(vec![(idx + 1) as i64], vec![(idx + 1001) as i64])
                };
                (req, 1usize, 1usize)
            })
            .collect();
        let b_corr = build_ordered_rank_corr_batch(12, items);
        assert!(b_corr.explicit_demand.is_none());
        assert!(b_corr.wait_started_at.is_none());
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);

        // Real allocate() at t=0 populates shortage & wait_started_at.
        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 0);
        }
        let snap_t0 = cluster.demand_snapshot();
        verify_snapshot_fast_forward_equiv(
            &format!("{label}_t0"),
            &cluster,
            &snap_t0,
            300.,
            Some(true),
        );
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d0 = autoscaler.snapshot(&cluster).decision;
        if expected_buys > 0 {
            assert_eq!(d0.reason, "debouncing", "{label}");
        } else {
            assert_eq!(d0.reason, "within_target", "{label}");
        }

        // Advance to t=60s (70s remaining on in-flight RunBacktest).
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
        }
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.batches.get_mut(&12).unwrap().wait_started_at =
                Some(Instant::now() - Duration::from_millis(59_950));
        }
        let snap_t60 = cluster.demand_snapshot();
        let (sim_t60, ff_rounds) = verify_snapshot_fast_forward_equiv(
            &format!("{label}_t60"),
            &cluster,
            &snap_t60,
            300.,
            Some(true),
        );
        if label == "18_17x123_plus_67_190mb" {
            // Rounds 1..=15 fast-forward; Round 16 (item 17 + item 18) runs step-by-step!
            assert_eq!(ff_rounds, 15, "{label}: expected 15 fast-forward rounds");
        }
        assert!(
            (sim_t60.eta_secs - expected_eta).abs() < 1e-2,
            "{label}: sim_t60 eta={} expected={expected_eta}",
            sim_t60.eta_secs
        );
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d60 = autoscaler.snapshot(&cluster).decision;
        assert_eq!(d60.reason, expected_reason, "{label}: d60={d60:?}");
        assert!(
            (d60.eta_secs.unwrap() - expected_eta).abs() < 1e-2,
            "{label}: d60.eta={:?} expected={expected_eta}",
            d60.eta_secs
        );
        assert_eq!(
            ecs.lock().unwrap().run_instances_calls,
            expected_buys,
            "{label}"
        );

        // Verify real allocate/settle completion at t=290s -> t=300s on the exact 17x123+67 case!
        if label == "18_17x123_plus_67_190mb" {
            {
                let mut s = cluster.scheduler.lock().unwrap();
                assert!(s.settle(&a_bt, ChunkExecStats::default(), true, true));
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a_bt.req_id);
                n.telemetry.report_seq += 1;
                n.telemetry.request_running_ms.clear();
                n.telemetry.memory_used_mb = used_mb;
                n.telemetry.memory_reserved_mb = 0;
            }
            let mut sim_t = 130.0_f64;
            for step_idx in 0..16 {
                let (a, _r) = cluster.allocate(12, None).unwrap().unwrap();
                assert_eq!(a.requested_mb, 123, "item {step_idx}");
                // Second 123 MB cannot fit into residual 67 MB.
                assert!(cluster.allocate(12, None).unwrap().is_none());
                let mut s = cluster.scheduler.lock().unwrap();
                assert!(s.settle(&a, ChunkExecStats::default(), true, true));
                let mut nodes = cluster.nodes.lock().unwrap();
                let n = nodes.get_mut(&1).unwrap();
                n.pending.remove(&a.req_id);
                n.telemetry.report_seq += 1;
                sim_t += 10.0;
            }
            assert!((sim_t - 290.0).abs() < 1e-6);
            // At t=290s: item 17 (123 MB) AND item 18 (67 MB) co-admit and finish at t=300s!
            let (a17, _r17) = cluster.allocate(12, None).unwrap().unwrap();
            assert_eq!(a17.requested_mb, 123);
            let (a18, _r18) = cluster.allocate(12, None).unwrap().unwrap();
            assert_eq!(a18.requested_mb, 67);
            sim_t += 10.0;
            assert!((sim_t - 300.0).abs() < 1e-6);
        }
    }

    // Part C: Direct solver equivalence matrix across R = 1, 2, 3 x {exact multiple, remainder}
    // with heterogeneous trailing 67 MB run, plus large homogeneous (len == 1) fast-forward proof.
    for r in [1usize, 2, 3] {
        // Avail memory fits exact `r` items of 123 MB PLUS 1 residual 67 MB item!
        let safe_mb = r as u64 * 123 + 67;
        let pool = vec![make_host_cap(
            1,
            16,
            0.,
            safe_mb,
            vec![ComputeKind::RankCorrelation],
        )];
        for (kind_label, head_count, expect_ff_rounds) in [
            ("exact_multiple", 4 * r, 2usize),
            ("with_remainder", 4 * r + 1, 3usize),
        ] {
            let mut slice = make_demand_slice(
                ComputeKind::RankCorrelation,
                (head_count + 1) as f64 * 10.,
                head_count + 1,
            );
            slice.ordered_runs = vec![
                OrderedItemRun {
                    count: head_count,
                    core_secs: 10.,
                    parallelism: 1,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
                OrderedItemRun {
                    count: 1,
                    core_secs: 10.,
                    parallelism: 1,
                    min_memory_mb: 67,
                    host_mem_mb: Vec::new(),
                },
            ];
            let (fast, ff_rounds) = simulate_work_with_fast_forward_stats(
                std::slice::from_ref(&slice),
                &pool,
                pool.len(),
                300.,
                30.,
            );
            let step = simulate_work_step_by_step(
                std::slice::from_ref(&slice),
                &pool,
                pool.len(),
                300.,
                30.,
            );
            assert_sim_bit_equal(&format!("R={r}_{kind_label}"), fast, step);
            assert_eq!(
                ff_rounds, expect_ff_rounds,
                "R={r}_{kind_label}: ff_rounds={ff_rounds}"
            );
        }
    }

    // Pure homogeneous large queue (1,000 items, len == 1): full O(1) fast-forward (999 rounds)
    // bit-identical to step-by-step!
    {
        let pool = vec![make_host_cap(
            1,
            16,
            0.,
            190,
            vec![ComputeKind::RankCorrelation],
        )];
        let mut slice = make_demand_slice(ComputeKind::RankCorrelation, 10_000., 1_000);
        slice.ordered_runs = vec![OrderedItemRun {
            count: 1_000,
            core_secs: 10.,
            parallelism: 1,
            min_memory_mb: 123,
            host_mem_mb: Vec::new(),
        }];
        let (fast, ff_rounds) = simulate_work_with_fast_forward_stats(
            std::slice::from_ref(&slice),
            &pool,
            pool.len(),
            300.,
            30.,
        );
        let step =
            simulate_work_step_by_step(std::slice::from_ref(&slice), &pool, pool.len(), 300., 30.);
        assert_sim_bit_equal("homogeneous_1000", fast, step);
        // 29 rounds before target_horizon=300 + 969 rounds after = 998 O(1) fast-forward rounds.
        assert_eq!(ff_rounds, 998);
        assert!((fast.eta_secs - 10_000.).abs() < 1e-6);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_forward_preserves_original_item_parallelism_and_host_shape_bidirectional() {
    // R10 Requirement 2:
    // A) Forward (4C, avail=400 MB, RunBacktest until t=150s, 1x4 [par=4, 100s, 123 MB]
    //    followed by 4 x 1x1 [par=1, 100s, 123 MB]):
    //    t=60s MUST predict ETA 315s -> proj 220s and order 1 Spot!
    //    Real completion: local-only t=375s; with 1 Spot at t=180s -> t=280s.
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        let used_mb = 22_214 - 400; // avail = 400 MB after RunBacktest finishes
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            local.hello.compute_threads = 4;
            local.telemetry.effective_threads = 4;
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.report_seq = 1;
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }
        // Running 164 MB RunBacktest occupying all 4 threads until t=150s (90s left at t=60s).
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 150. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 100.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let a = s
                .batches
                .get_mut(&10)
                .unwrap()
                .active
                .values_mut()
                .next()
                .unwrap();
            a.load.threads = 4;
            a.load.estimate = 600.; // 4 threads x 150s wall = 600 core-secs
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            let p_load = n
                .pending
                .get_mut(&a_bt.req_id)
                .unwrap()
                .load
                .as_mut()
                .unwrap();
            p_load.threads = 4;
            p_load.estimate = 600.;
            n.telemetry.report_seq += 1;
            n.telemetry.memory_used_mb = used_mb;
            n.telemetry.memory_reserved_mb = 300;
        }

        // Ordered batch: item 0 has par=4 (1x4 remaining tile, 123 MB, 100s),
        // items 1..=4 have par=1 (four 1x1, 123 MB, 100s).
        let mut items = Vec::with_capacity(5);
        items.push((make_corr_matrix_req(vec![1], vec![2]), 1usize, 4usize));
        for idx in 1..5 {
            items.push((
                make_corr_matrix_req(vec![(idx + 1) as i64], vec![(idx + 1001) as i64]),
                1,
                1,
            ));
        }
        let b_corr = build_ordered_rank_corr_batch(12, items);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b_corr, TaskPriority::Normal);
        assert!(cluster.allocate(12, None).unwrap().is_none());
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.telemetry.report_seq += 1;
            n.telemetry.memory_used_mb = used_mb;
            n.telemetry.memory_reserved_mb = 164;
            n.telemetry.request_running_ms.insert(a_bt.req_id, 60_000);
            let mut s = cluster.scheduler.lock().unwrap();
            s.batches.get_mut(&12).unwrap().wait_started_at =
                Some(Instant::now() - Duration::from_secs(60));
        }
        let snap_t60 = cluster.demand_snapshot();
        let (sim_t60, _) = verify_snapshot_fast_forward_equiv(
            "par_4_then_4x1_t60",
            &cluster,
            &snap_t60,
            300.,
            Some(false),
        );
        // Local: bt finishes at t=90s (t150); item 0 (par=4, 100s) runs 25s -> t=115s (t175);
        // items 1..3 (par=1, 3x123=369 <= 400 MB) run 100s -> t=215s (t275);
        // item 4 runs 100s -> t=315s (t375)!
        assert!(
            (sim_t60.eta_secs - 315.).abs() < 1e-2,
            "forward par=4->1 ETA={} expected=315",
            sim_t60.eta_secs
        );
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d0 = autoscaler.snapshot(&cluster).decision;
        assert_eq!(d0.reason, "debouncing");
        autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d60 = autoscaler.snapshot(&cluster).decision;
        assert_eq!(d60.reason, "scale_up", "d60={d60:?}");
        assert!((d60.eta_secs.unwrap() - 315.).abs() < 1e-2);
        // Spot joins at t=180s (120s after t=60s) -> item 4 runs on Spot t=180..280s (proj=220s)!
        assert!(
            (d60.projected_eta_secs.unwrap() - 220.).abs() < 1e-2,
            "forward proj={:?} expected=220",
            d60.projected_eta_secs
        );
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);

        // Verify real allocate/settle completion: local-only t=375s, with Spot at t=180s -> t=280s.
        {
            let mut s = cluster.scheduler.lock().unwrap();
            assert!(s.settle(&a_bt, ChunkExecStats::default(), true, true));
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a_bt.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.clear();
            n.telemetry.memory_used_mb = used_mb;
            n.telemetry.memory_reserved_mb = 0;
        }
        // t=150s: item 0 (par=4, 100s) takes 4 threads -> t=175s.
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.load.threads, 4);
        assert_eq!(a0.requested_mb, 123);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            assert!(s.settle(&a0, ChunkExecStats::default(), true, true));
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a0.req_id);
            n.telemetry.report_seq += 1;
        }
        // t=175s: 3 of the 4 par=1 items co-admit (3x123=369 <= 400 MB); 4th blocks (31 < 123)!
        let (a1, _r1) = cluster.allocate(12, None).unwrap().unwrap();
        let (a2, _r2) = cluster.allocate(12, None).unwrap().unwrap();
        let (a3, _r3) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(
            (a1.load.threads, a2.load.threads, a3.load.threads),
            (1, 1, 1)
        );
        assert!(cluster.allocate(12, None).unwrap().is_none());
        // Local-only finishes item 1..3 at t=275s and item 4 at t=375s;
        // attaching 64C Spot at t=180s admits item 4 immediately -> finishes at t=280s!
        let (mut spot, _rx_spot) = node(2, 64);
        spot.hello.total_memory_mb = 256 * 1024;
        spot.hello.memory_limit_mb = 200 * 1024;
        spot.telemetry.report_seq = 1;
        spot.telemetry.memory_safe_limit_mb = 200 * 1024;
        cluster.nodes.lock().unwrap().insert(2, spot);
        let (a4, _r4) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a4.worker, 2);
        assert_eq!(a4.load.threads, 1);
        let spot_done_t = (175.0_f64 + 100.0).max(180.0 + 100.0);
        assert!((spot_done_t - 280.0).abs() < 1e-6);
    }

    // B) Reverse (4C, avail=190 MB, RunBacktest until t=100s, head 1x1 [par=1, 100s, 123 MB]
    //    retried via real Dispatch::retry(ResourceBusy), followed by 2 x 1x2 [par=2, 100s, 123 MB]):
    //    t=60s MUST predict ETA 240s, within_target, 0 Spot; real completion t=300s!
    {
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        cluster.set_retry_backoff_base(Duration::from_millis(0));
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));
        let used_mb = 22_214 - 190;
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let local = nodes.get_mut(&1).unwrap();
            local.hello.compute_threads = 4;
            local.telemetry.effective_threads = 4;
            if !local
                .hello
                .capabilities
                .compute_kinds
                .contains(&ComputeKind::RunBacktest)
            {
                local
                    .hello
                    .capabilities
                    .compute_kinds
                    .push(ComputeKind::RunBacktest);
            }
            local.telemetry.report_seq = 1;
            local.telemetry.memory_used_mb = 0;
            local.telemetry.reclaimable_cache_mb = 0;
            local.telemetry.memory_pressure = false;
        }
        let bt_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt_in = Input::new(bt_req, None).unwrap();
        let bt_units = bt_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 100. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 100.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            s.submit(batch(10, 10, Arc::new(bt_in)), TaskPriority::Normal);
        }
        // Submit ordered batch (item 0: par=1, items 1..=2: par=2, all 123 MB, 100s) and retry
        // item 0 via real Dispatch::retry(ResourceBusy).
        let b_corr = build_ordered_rank_corr_batch(
            12,
            vec![
                (make_corr_matrix_req(vec![1], vec![2]), 1, 1),
                (make_corr_matrix_req(vec![3], vec![4]), 1, 2),
                (make_corr_matrix_req(vec![5], vec![6]), 1, 2),
            ],
        );
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.batches.get_mut(&10).unwrap().backpressure_paused = true;
            s.submit(b_corr, TaskPriority::Normal);
        }
        let (a0, _r0) = cluster.allocate(12, None).unwrap().unwrap();
        assert_eq!(a0.requested_mb, 123);
        assert_eq!(a0.load.threads, 1);
        cluster
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&a0.req_id);
        retry_resource_busy_for_test(&cluster, WorkloadId::SeedRun(12), a0).unwrap();
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b12 = s.batches.get_mut(&12).unwrap();
            for ch in &mut b12.retries {
                ch.retry_at = Instant::now() + Duration::from_secs(60);
            }
            b12.backpressure_paused = true;
            s.batches.get_mut(&10).unwrap().backpressure_paused = false;
        }
        let (a_bt, _r_bt) = cluster.allocate(10, None).unwrap().unwrap();
        assert_eq!(a_bt.requested_mb, 164);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let b12 = s.batches.get_mut(&12).unwrap();
            for ch in &mut b12.retries {
                ch.retry_at = Instant::now();
            }
            b12.backpressure_paused = false;
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = used_mb;
            t.memory_reserved_mb = 164;
        }
        assert!(cluster.allocate(12, None).unwrap().is_none());
        // Advance to t=60s (40s left on bt): bt ends at t=100s -> item 0 (par=1) runs 100s to t=200s
        // -> item 1 (par=2) runs 50s to t=250s -> item 2 (par=2) runs 50s to t=300s!
        // t=60s ETA = 240s <= 240s -> within_target, 0 Spot!
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.request_running_ms.insert(a_bt.req_id, 60_000);
            let mut s = cluster.scheduler.lock().unwrap();
            s.batches.get_mut(&12).unwrap().wait_started_at =
                Some(Instant::now() - Duration::from_millis(59_950));
        }
        let snap_t60 = cluster.demand_snapshot();
        let (sim_t60, ff_rounds) = verify_snapshot_fast_forward_equiv(
            "par_1_busy_then_2x2_t60",
            &cluster,
            &snap_t60,
            300.,
            None,
        );
        // Transition 1x1 -> 1x2 runs step-by-step; homogeneous 2x(1x2) tail safely fast-forwards 1 round!
        assert_eq!(ff_rounds, 1);
        assert!(
            (sim_t60.eta_secs - 240.).abs() < 1e-2,
            "reverse par=1->2 ETA={} expected=240",
            sim_t60.eta_secs
        );
        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d60 = autoscaler.snapshot(&cluster).decision;
        assert_eq!(d60.reason, "within_target", "d60={d60:?}");
        assert!((d60.eta_secs.unwrap() - 240.).abs() < 1e-2);
        assert_eq!(ecs.lock().unwrap().run_instances_calls, 0);

        // Verify real allocate/settle completion at t=300s!
        {
            let mut s = cluster.scheduler.lock().unwrap();
            assert!(s.settle(&a_bt, ChunkExecStats::default(), true, true));
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a_bt.req_id);
            n.telemetry.report_seq += 1;
            n.telemetry.request_running_ms.clear();
            n.telemetry.memory_used_mb = used_mb;
            n.telemetry.memory_reserved_mb = 0;
        }
        let mut t_done = 100.0_f64;
        for expected_threads in [1usize, 2, 2] {
            let (a, _r) = cluster.allocate(12, None).unwrap().unwrap();
            assert_eq!(a.load.threads, expected_threads);
            assert!(cluster.allocate(12, None).unwrap().is_none());
            let mut s = cluster.scheduler.lock().unwrap();
            assert!(s.settle(&a, ChunkExecStats::default(), true, true));
            let mut nodes = cluster.nodes.lock().unwrap();
            let n = nodes.get_mut(&1).unwrap();
            n.pending.remove(&a.req_id);
            n.telemetry.report_seq += 1;
            t_done += 100.0 / expected_threads as f64;
        }
        assert!((t_done - 300.0).abs() < 1e-6);
    }

    // C) 11-item bidirectional originals (1x4 + 10x1x1 and 1x1 + 10x1x2), 2C real-threads vs cap
    //    control, per-host `host_mem_mb` divergence, and homogeneous par=2 fast-forward control!
    let mk_host = |wid: u64, threads: usize, safe_mb: u64| {
        make_host_cap(
            wid,
            threads,
            0.,
            safe_mb,
            vec![ComputeKind::RankCorrelation],
        )
    };
    for (label, pool, runs, expect_eta, expect_ff) in [
        (
            "11_item_1x4_then_10x1x1",
            vec![mk_host(1, 4, 400)],
            vec![
                OrderedItemRun {
                    count: 1,
                    core_secs: 100.,
                    parallelism: 4,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
                OrderedItemRun {
                    count: 10,
                    core_secs: 100.,
                    parallelism: 1,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
            ],
            425., // 25s (1x4) + 4 rounds of 3,3,3,1 x 100s = 425s
            true,
        ),
        (
            "11_item_1x1_then_10x1x2",
            vec![mk_host(1, 4, 190)],
            vec![
                OrderedItemRun {
                    count: 1,
                    core_secs: 100.,
                    parallelism: 1,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
                OrderedItemRun {
                    count: 10,
                    core_secs: 100.,
                    parallelism: 2,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
            ],
            600., // 100s (1x1) + 10 * 50s (1x2) = 600s
            true,
        ),
        (
            "2c_real_threads_vs_cap_par4_then_par2",
            vec![mk_host(1, 2, 190), mk_host(2, 4, 100)],
            vec![
                OrderedItemRun {
                    count: 1,
                    core_secs: 100.,
                    parallelism: 4,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
                OrderedItemRun {
                    count: 5,
                    core_secs: 100.,
                    parallelism: 2,
                    min_memory_mb: 123,
                    host_mem_mb: Vec::new(),
                },
            ],
            300., // 6 items x 50s on 2C host 1 (host 2 cannot fit 123 MB)
            true,
        ),
        (
            "per_host_mem_divergence_same_host1_different_host2",
            vec![mk_host(1, 4, 190), mk_host(2, 4, 150)],
            vec![
                OrderedItemRun {
                    count: 1,
                    core_secs: 100.,
                    parallelism: 1,
                    min_memory_mb: 123,
                    host_mem_mb: vec![(1, 123), (2, 180)], // incompatible with host 2
                },
                OrderedItemRun {
                    count: 6,
                    core_secs: 100.,
                    parallelism: 1,
                    min_memory_mb: 123,
                    host_mem_mb: vec![(1, 123), (2, 123)], // compatible with both hosts
                },
            ],
            400.,
            true,
        ),
        (
            "homogeneous_10x1x2_control",
            vec![mk_host(1, 4, 190)],
            vec![OrderedItemRun {
                count: 10,
                core_secs: 100.,
                parallelism: 2,
                min_memory_mb: 123,
                host_mem_mb: Vec::new(),
            }],
            500., // 10 * 50s, all 9 extra rounds fast-forward!
            true,
        ),
    ] {
        let total_cs: f64 = runs.iter().map(|r| r.count as f64 * r.core_secs).sum();
        let mut slice = make_demand_slice(ComputeKind::RankCorrelation, total_cs, 100);
        slice.ordered_runs = runs;
        let (fast, ff_rounds) = simulate_work_with_fast_forward_stats(
            std::slice::from_ref(&slice),
            &pool,
            pool.len(),
            300.,
            30.,
        );
        let step =
            simulate_work_step_by_step(std::slice::from_ref(&slice), &pool, pool.len(), 300., 30.);
        assert_sim_bit_equal(label, fast, step);
        assert!(
            (fast.eta_secs - expect_eta).abs() < 1e-6,
            "{label}: eta={} expected={expect_eta}",
            fast.eta_secs
        );
        if expect_ff {
            assert!(ff_rounds > 0, "{label}: expected ff_rounds > 0");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fast_forward_contending_partially_running_slice_three_node_and_no_contention_control() {
    // R10 Requirement 3:
    // 3 hosts:
    //   Host 1: 4C / 22,214 MB, avail=232 MB after 164 MB in-flight finishes at t=130s (RunBacktest + RankCorrelation)
    //   Host 2: 4C / 22,214 MB, avail=190 MB after 164 MB in-flight finishes at t=130s (RunBacktest + RankCorrelation + EvalSeeds)
    //   Host 3: 1C / 22,214 MB, avail=100 MB (EvalSeeds ONLY)
    // Queued work:
    //   - Batch 12: RunBacktest 109 MB, 160s
    //   - Batch 13: Ordered RankCorrelation, 14 or 16 items x 123 MB, 20s/item (hosts 1 & 2)
    //   - SupplyForecast EvalSeeds: 400 core-secs, max_parallelism=4, min_memory_mb=98 MB (hosts 2 & 3, NOT materialized)
    // Forecast starts on Host 3 immediately (running_on non-empty, held_threads=1 < 4), and still
    // contends for Host 2 whenever Batch 13 finishes a round!
    for (item_count, include_forecast, expect_order_at_t60) in [
        (14usize, true, true),
        (16, true, true),
        (14, false, false), // no-contention control (only Batch 12 single_host + Batch 13)
    ] {
        let label = format!("items={item_count}_forecast={include_forecast}");
        let (endpoint, ecs) = start_loopback_ecs().await;
        let (_dir, cfg, cluster, autoscaler) = prod_reconcile_fixture(endpoint);
        let (_tx, shutdown) = watch::channel(false);
        *cluster.security_count_hint.lock().unwrap() = Some((Instant::now(), 7_463));

        // Configure Host 1 (4C, avail=232 MB, RankCorrelation + RunBacktest, NO EvalSeeds).
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let h1 = nodes.get_mut(&1).unwrap();
            h1.hello.compute_threads = 4;
            h1.telemetry.effective_threads = 4;
            h1.hello.capabilities.compute_kinds =
                vec![ComputeKind::RunBacktest, ComputeKind::RankCorrelation];
            h1.telemetry.report_seq = 1;
            h1.telemetry.memory_used_mb = 0;
            h1.telemetry.reclaimable_cache_mb = 0;
            h1.telemetry.memory_pressure = false;
        }
        // Host 2 (4C, avail=190 MB, RunBacktest + RankCorrelation + EvalSeeds).
        {
            let (mut h2, _rx2) = node(2, 4);
            h2.hello.total_memory_mb = 32_768;
            h2.hello.memory_limit_mb = 22_214;
            h2.hello.capabilities.compute_kinds = vec![
                ComputeKind::RunBacktest,
                ComputeKind::RankCorrelation,
                ComputeKind::EvalSeeds,
            ];
            h2.telemetry.report_seq = 1;
            h2.telemetry.memory_safe_limit_mb = 22_214;
            h2.telemetry.memory_used_mb = 0;
            h2.telemetry.reclaimable_cache_mb = 0;
            h2.telemetry.memory_pressure = false;
            cluster.nodes.lock().unwrap().insert(2, h2);
        }
        // Host 3 (1C, avail=100 MB, EvalSeeds ONLY).
        {
            let (mut h3, _rx3) = node(3, 1);
            h3.hello.total_memory_mb = 32_768;
            h3.hello.memory_limit_mb = 22_214;
            h3.hello.capabilities.compute_kinds = vec![ComputeKind::EvalSeeds];
            h3.telemetry.report_seq = 1;
            h3.telemetry.memory_safe_limit_mb = 22_214;
            h3.telemetry.memory_used_mb = 22_214 - 100;
            h3.telemetry.reclaimable_cache_mb = 0;
            h3.telemetry.memory_pressure = false;
            cluster.nodes.lock().unwrap().insert(3, h3);
        }

        // In-flight 164 MB RunBacktest on Host 1 and Host 2 until t=130s (70s left at t=60s).
        let bt164_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 58);
        let bt164_in_1 = Input::new(bt164_req.clone(), None).unwrap();
        let bt164_in_2 = Input::new(bt164_req, None).unwrap();
        let bt_units = bt164_in_1.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 130. / bt_units);
        set_unit(&cluster, ComputeKind::RankCorrelation, 20.);
        set_unit(&cluster, ComputeKind::EvalSeeds, 1.);
        {
            let mut s = cluster.scheduler.lock().unwrap();
            s.security_count_hint = 7_463;
            let mut b10 = batch(10, 10, Arc::new(bt164_in_1));
            b10.pinned_worker = Some(1);
            let mut b11 = batch(11, 11, Arc::new(bt164_in_2));
            b11.pinned_worker = Some(2);
            s.submit(b10, TaskPriority::Normal);
            s.submit(b11, TaskPriority::Normal);
        }
        let (a_bt1, _r1) = cluster.allocate(10, None).unwrap().unwrap();
        let (a_bt2, _r2) = cluster.allocate(11, None).unwrap().unwrap();
        assert_eq!(a_bt1.worker, 1);
        assert_eq!(a_bt2.worker, 2);
        assert_eq!((a_bt1.requested_mb, a_bt2.requested_mb), (164, 164));

        // Update Host 1 (used = 22,214 - 232, reserved = 164 => busy avail = 68 MB < 109 MB)
        // and Host 2 (used = 22,214 - 190, reserved = 164 => busy avail = 26 MB < 98 MB).
        {
            let mut nodes = cluster.nodes.lock().unwrap();
            let t1 = &mut nodes.get_mut(&1).unwrap().telemetry;
            t1.report_seq += 1;
            t1.memory_used_mb = 22_214 - 232;
            t1.memory_reserved_mb = 164;
            t1.request_running_ms.insert(a_bt1.req_id, 60_000);
            let t2 = &mut nodes.get_mut(&2).unwrap().telemetry;
            t2.report_seq += 1;
            t2.memory_used_mb = 22_214 - 190;
            t2.memory_reserved_mb = 164;
            t2.request_running_ms.insert(a_bt2.req_id, 60_000);
        }

        // Batch 12: RunBacktest 108 MB (15 eval days + 17 lookback), 160s -> leaves 232-108=124>=123 MB on Host 1!
        let bt109_req = make_backtest_with_lookback("2024-01-02", "2024-01-22", 17);
        let bt109_in = Input::new(bt109_req, None).unwrap();
        let bt109_units = bt109_in.units(0..1).max(1) as f64;
        set_unit(&cluster, ComputeKind::RunBacktest, 160. / bt109_units);
        let b12 = batch(12, 12, Arc::new(bt109_in));
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b12, TaskPriority::Normal);

        // Batch 13: Ordered RankCorrelation (14 or 16 items x 123 MB, 20s/item).
        let corr_items: Vec<_> = (0..item_count)
            .map(|idx| {
                (
                    make_corr_matrix_req(vec![(idx + 1) as i64], vec![(idx + 1001) as i64]),
                    1usize,
                    1usize,
                )
            })
            .collect();
        let b13 = build_ordered_rank_corr_batch(13, corr_items);
        cluster
            .scheduler
            .lock()
            .unwrap()
            .submit(b13, TaskPriority::Normal);

        assert!(cluster.allocate(12, None).unwrap().is_none(), "{label}");
        assert!(cluster.allocate(13, None).unwrap().is_none(), "{label}");
        {
            let mut s = cluster.scheduler.lock().unwrap();
            let since = Instant::now() - Duration::from_secs(60);
            s.batches.get_mut(&12).unwrap().wait_started_at = Some(since);
            s.batches.get_mut(&13).unwrap().wait_started_at = Some(since);
        }

        if include_forecast {
            cluster.forecast(SupplyForecast {
                task_id: 99,
                run_epoch: 1,
                stage: "eval_seeds".into(),
                spec: crate::cluster::ComputeDemandSpec {
                    feature_millis_per_unit: None,
                    kind: ComputeKind::EvalSeeds,
                    min_memory_mb: 98,
                    requires_lightgbm: true,
                    required_gru_backend: None,
                    required_target_abi: None,
                },
                seq: 1,
                // 400s initial forecast minus 60s already elapsed on Host 3 by t=60s = 340s remaining.
                units: 340,
                max_parallelism: 4,
                expires_at: Instant::now() + Duration::from_secs(600),
            });
        }

        let snap_t60 = cluster.demand_snapshot();
        if include_forecast {
            assert!(
                snap_t60
                    .work
                    .iter()
                    .any(|w| w.source == crate::DemandSource::Forecast
                        && w.kind == ComputeKind::EvalSeeds),
                "{label}"
            );
        }
        let (sim_t60, ff_rounds) = verify_snapshot_fast_forward_equiv(
            &label,
            &cluster,
            &snap_t60,
            300.,
            if include_forecast { None } else { Some(true) },
        );
        if !include_forecast {
            assert!(
                ff_rounds > 0,
                "{label}: no-contention control must fast-forward"
            );
        }

        autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
        let d0 = autoscaler.snapshot(&cluster).decision;
        if expect_order_at_t60 {
            assert_eq!(d0.reason, "debouncing", "{label}: d0={d0:?}");
            autoscaler.set_gap_since_for_test(Some(Instant::now() - Duration::from_secs(61)));
            autoscaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
            let d60 = autoscaler.snapshot(&cluster).decision;
            assert_eq!(d60.reason, "scale_up", "{label}: d60={d60:?}");
            assert_eq!(ecs.lock().unwrap().run_instances_calls, 1, "{label}");
            if item_count == 14 {
                assert!(
                    (sim_t60.eta_secs - 250.).abs() < 1e-2,
                    "{label}: 14-item ETA={} expected=250",
                    sim_t60.eta_secs
                );
                assert!(
                    (d60.eta_secs.unwrap() - 250.).abs() < 1e-2,
                    "{label}: d60.eta={:?}",
                    d60.eta_secs
                );
                assert!(
                    (d60.projected_eta_secs.unwrap() - 230.).abs() < 1e-2,
                    "{label}: d60.proj={:?} expected=230",
                    d60.projected_eta_secs
                );
            }
        } else {
            assert_eq!(d0.reason, "within_target", "{label}: d0={d0:?}");
            assert_eq!(ecs.lock().unwrap().run_instances_calls, 0, "{label}");
        }
    }

    // Supplemental Requirement 3 control (normal worker capabilities + factor_corr forecast shape):
    // Partially-running factor_corr forecast (1 thread held on small host 3, par=4, compatible with
    // active ordered hosts) must fall back to step-by-step and predict exact 290->230s scale_up
    // (instead of R9's 292.5s within_target)!
    {
        let mut all_kinds = WorkerCapabilities::new(true).compute_kinds;
        if !all_kinds.contains(&ComputeKind::RunBacktest) {
            all_kinds.push(ComputeKind::RunBacktest);
        }
        let mut h1 = make_host_cap(1, 4, 0., 232, all_kinds.clone());
        h1.releases.push(HostRelease {
            threads: 1,
            ready_secs: 70.,
            reserved_mem_mb: 164,
        });
        let mut h2 = make_host_cap(2, 4, 0., 190, all_kinds.clone());
        h2.releases.push(HostRelease {
            threads: 1,
            ready_secs: 70.,
            reserved_mem_mb: 164,
        });
        // Host 3 has normal capabilities with 100 MB capacity (fits 98 MB forecast, not 123 MB corr).
        let h3 = make_host_cap(3, 1, 0., 100, all_kinds.clone());
        let pool = vec![h1.clone(), h2.clone(), h3.clone()];

        let mut b12 = make_demand_slice(ComputeKind::RunBacktest, 160., 1);
        b12.batch_id = Some(12);
        b12.min_memory_mb = 109;
        b12.single_host = true;
        b12.queue_wait_secs = 60.;

        let mut ordered_corr = make_demand_slice(ComputeKind::RankCorrelation, 320., 16);
        ordered_corr.batch_id = Some(13);
        ordered_corr.min_memory_mb = 123;
        ordered_corr.queue_wait_secs = 60.;
        ordered_corr.ordered_runs = vec![OrderedItemRun {
            count: 16,
            core_secs: 20.,
            parallelism: 1,
            min_memory_mb: 123,
            host_mem_mb: Vec::new(),
        }];

        let mut fc_corr = make_demand_slice(ComputeKind::RankCorrelation, 470., 4);
        fc_corr.min_memory_mb = 98;
        fc_corr.lightgbm = true;
        fc_corr.source = crate::DemandSource::Forecast;

        let work = vec![b12, ordered_corr, fc_corr];
        let (fast, _ff_rounds) =
            simulate_work_with_fast_forward_stats(&work, &pool, pool.len(), 300., 30.);
        let step = simulate_work_step_by_step(&work, &pool, pool.len(), 300., 30.);
        assert_sim_bit_equal("normal_caps_factor_corr_forecast_contention", fast, step);
        assert!(
            (fast.eta_secs - 290.).abs() < 1e-6,
            "normal_caps_factor_corr ETA={} expected=290",
            fast.eta_secs
        );
        // With 1 x 64C Spot joining at t=120s: projected ETA drops 290 -> 230s!
        let mut pool_with_spot = pool;
        pool_with_spot.push(make_host_cap(4, 64, 120., 200_000, all_kinds));
        let (fast_spot, _) =
            simulate_work_with_fast_forward_stats(&work, &pool_with_spot, 3, 300., 30.);
        let step_spot = simulate_work_step_by_step(&work, &pool_with_spot, 3, 300., 30.);
        assert_sim_bit_equal(
            "normal_caps_factor_corr_forecast_contention_spot",
            fast_spot,
            step_spot,
        );
        assert!(
            (fast_spot.eta_secs - 230.).abs() < 1e-6,
            "normal_caps_factor_corr proj={} expected=230",
            fast_spot.eta_secs
        );
    }

    // Event-boundary controls (node ready_secs, starvation_threshold_secs, target_horizon, and
    // disjoint-host / saturated multi-host no-contention controls).
    {
        let mut h1 = make_host_cap(1, 4, 0., 190, vec![ComputeKind::RankCorrelation]);
        h1.releases.push(HostRelease {
            threads: 1,
            ready_secs: 20.,
            reserved_mem_mb: 0,
        });
        let h2 = make_host_cap(2, 64, 120., 65_536, vec![ComputeKind::RankCorrelation]);
        let h3 = make_host_cap(3, 1, 0., 100, vec![ComputeKind::EvalSeeds]);
        let pool = vec![h1, h2, h3];

        let mut ordered = make_demand_slice(ComputeKind::RankCorrelation, 400., 40);
        ordered.batch_id = Some(13);
        ordered.ordered_runs = vec![OrderedItemRun {
            count: 40,
            core_secs: 10.,
            parallelism: 1,
            min_memory_mb: 123,
            host_mem_mb: Vec::new(),
        }];
        let mut disjoint_fc = make_demand_slice(ComputeKind::EvalSeeds, 400., 4);
        disjoint_fc.min_memory_mb = 98;
        disjoint_fc.source = crate::DemandSource::Forecast;
        let work = vec![ordered, disjoint_fc];

        let (fast, ff_rounds) = simulate_work_with_fast_forward_stats(&work, &pool, 2, 300., 30.);
        let step = simulate_work_step_by_step(&work, &pool, 2, 300., 30.);
        assert_sim_bit_equal("event_boundaries_ready_secs_and_disjoint_host", fast, step);
        assert!(
            ff_rounds > 0,
            "expected fast-forward rounds across [20, 120] before Spot joins"
        );
    }
}
