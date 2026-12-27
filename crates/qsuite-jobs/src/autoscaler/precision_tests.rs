//! Internal, same-input differential checks. These bit comparisons do not
//! impose a serialized ETA representation on the API.
use super::*;
use crate::autoscaler::{
    ChunkedRequestSpec, DemandSource, HostRelease, OrderedItemRun, ScalingPolicy,
    simulate_work_step_by_step, simulate_work_with_fast_forward_stats,
};
use qsuite_worker_proto::WorkerCapabilities;
use std::time::{Duration, Instant};

impl SimMetrics {
    pub(crate) fn decision_bits(self) -> [u64; 7] {
        [
            self.gap_core_secs.to_bits(),
            self.forward_gap_core_secs.to_bits(),
            self.queued_forward_gap_core_secs.to_bits(),
            self.total_tardiness_secs.to_bits(),
            self.eta_secs.to_bits(),
            self.queued_eta_secs.to_bits(),
            u64::from(self.any_overdue),
        ]
    }
}

fn ordered(n: usize, item: f64, par: usize) -> DemandSlice {
    DemandSlice {
        task_id: Some(1),
        kind: ComputeKind::RankCorrelation,
        lightgbm: false,
        required_gru_backend: None,
        required_target_abi: None,
        min_memory_mb: 1,
        core_secs: n as f64 * item,
        parallelism: n * par,
        source: DemandSource::Actual,
        stage: None,
        queue_wait_secs: 0.,
        in_flight: false,
        host_worker_id: None,
        batch_id: Some(7),
        single_host: false,
        host_mem_mb: vec![],
        chunked: None,
        ordered_runs: vec![OrderedItemRun {
            count: n,
            core_secs: item,
            parallelism: par,
            min_memory_mb: 1,
            host_mem_mb: vec![],
        }],
    }
}

fn pinned(id: u64, work: f64, par: usize) -> DemandSlice {
    DemandSlice {
        ordered_runs: vec![],
        in_flight: true,
        single_host: true,
        host_worker_id: Some(id),
        ..ordered(1, work, par)
    }
}

fn spec(vcpus: usize) -> VerifiedInstanceSpec {
    VerifiedInstanceSpec {
        instance_type: format!("test{vcpus}"),
        vcpus,
        safe_memory_mb: vcpus as u64 * 4000,
        capabilities: WorkerCapabilities::new(true),
    }
}

fn local(threads: usize) -> Capacity {
    let mut host = spec_capacity(&spec(threads), 0.);
    host.worker_id = Some(1);
    host
}

fn settings(target: u64, boot: u64) -> AutoscalerRuntimeSettings {
    AutoscalerRuntimeSettings {
        target_backlog_secs: target,
        boot_estimate_secs: boot,
        enabled: true,
        scale_up_debounce_secs: 0,
        max_instances: 16,
        ..Default::default()
    }
}

fn compare(
    work: &[DemandSlice],
    pool: &[Capacity],
    base: usize,
    horizon: f64,
) -> ([SimMetrics; 2], usize) {
    let (fast, rounds) = simulate_work_with_fast_forward_stats(work, pool, base, horizon, 30.);
    let step = simulate_work_step_by_step(work, pool, base, horizon, 30.);
    assert_eq!(
        fast.decision_bits(),
        step.decision_bits(),
        "horizon={horizon:?} pool={pool:?} work={work:?}"
    );
    ([fast, step], rounds)
}

fn gains(current: [SimMetrics; 2], trial: [SimMetrics; 2], first: bool) -> [f64; 3] {
    let [fast, step] = [0, 1].map(|i| {
        let (gap, tard, eta) = speedup_metrics(current[i], trial[i], first);
        [gap, tard, eta]
    });
    assert_eq!(fast.map(f64::to_bits), step.map(f64::to_bits));
    fast
}

#[test]
fn same_eta_and_wire_gaps_cover_both_purchase_directions() {
    // First two cases are arithmetic controls only. Last two use the
    // estimates and nonzero telemetry from the WebSocket settlements.
    for (n, unit, ms, target, boot, gap, count) in [
        (6, 1.33333333375, 0, 8, 1, 9.999998162868451e-9_f64, 0),
        (7, 4.8571428574999995, 0, 34, 1, 1.000000082740371e-8, 1),
        (6, 10.033333333749999, 200, 60, 20, 1.000000082740371e-8, 1),
        (7, 10.6571428575, 600, 74, 20, 9.999986616548995e-9, 0),
    ] {
        let item = 4. * unit;
        let mut host = local(4);
        host.memory_pressure = ms == 0;
        let d = SchedulerDemandSnapshot {
            work: vec![
                ordered(n - 1, item, 4),
                pinned(1, item - 4. * ms as f64 / 1000., 4),
            ],
            ..Default::default()
        };
        let pool = [host];
        let cfg = settings(target, boot);
        let specs = [spec(4), spec(8), spec(64)];
        let (base, rounds) = compare(&d.work, &pool, 1, target as f64);
        assert!(rounds > 0);
        assert_eq!(base[0].gap_core_secs.to_bits(), gap.to_bits());
        assert_eq!(base[0].any_overdue, count == 1);
        assert_eq!(
            crate::autoscaler::solver::fits(&d, &pool, target),
            count == 0
        );
        for sp in &specs {
            let trial = [pool[0].clone(), spec_capacity(sp, boot as f64)];
            let (candidate, skipped) = compare(&d.work, &trial, 1, target as f64);
            let reduction = gains(base, candidate, true);
            eprintln!(
                "target={target} +{}C rounds={rounds}/{skipped} base={:?} trial={:?} gains={:?}",
                sp.vcpus,
                base[0].decision_bits(),
                candidate[0].decision_bits(),
                reduction.map(f64::to_bits)
            );
            assert!(!candidate[0].any_overdue);
        }
        let mut policy = ScalingPolicy::default();
        let now = Instant::now();
        let (actual, launches) =
            policy.decide_multi_slice(now, &cfg, d.clone(), &pool, &specs, vec![], 0);
        assert_eq!(actual.gap_core_secs.to_bits(), gap.to_bits());
        assert_eq!(
            actual.reason,
            if count == 1 {
                "scale_up"
            } else {
                "within_target"
            }
        );
        assert_eq!(policy.gap_since, (count == 1).then_some(now));
        assert_eq!(actual.requested_instances, count);
        assert_eq!(launches.len(), count);
        let shadow = plan_shadow(&d, &pool, &specs, vec![], &cfg, 0, count);
        assert_eq!(shadow.recommended_launches, launches);
        assert_eq!(shadow.diff_from_active_launches, 0);
    }
}

#[test]
fn original_strict_gap_and_gain_limits_include_equality() {
    let g = 1e-8_f64;
    for x in [g.next_down(), g, g.next_up()] {
        // The deadline has already arrived. No subtraction before sampling.
        let mut w = ordered(1, x, 4);
        w.queue_wait_secs = 1.;
        let (base, _) = compare(&[w], &[local(4)], 1, 1.);
        assert_eq!(base[0].gap_core_secs.to_bits(), x.to_bits());
        assert_eq!(base[0].any_overdue, x > g);
    }
    // A single candidate retires just one item at the deadline.
    // Tardiness and ETA savings are both below the gain threshold.
    for x in [g.next_down(), g, g.next_up()] {
        let d = SchedulerDemandSnapshot {
            work: vec![ordered(2, x, 4)],
            ..Default::default()
        };
        let pool = [spec_capacity(&spec(4), 1.)];
        let boot = 1. - g / 4.;
        let trial = [pool[0].clone(), spec_capacity(&spec(4), boot)];
        let saved = gains(
            compare(&d.work, &pool, 1, 1.).0,
            compare(&d.work, &trial, 1, 1.).0,
            true,
        );
        assert_eq!(saved[0].to_bits(), x.to_bits());
        let plan = plan_active(
            &d,
            &pool,
            &[spec(4)],
            vec![],
            &settings(1, 0),
            Some(boot),
            0,
            0,
        );
        // For x > g both successive purchases save x.
        let both = [pool[0].clone(), trial[1].clone(), trial[1].clone()];
        let second = gains(
            compare(&d.work, &trial, 1, 1.).0,
            compare(&d.work, &both, 1, 1.).0,
            false,
        );
        assert_eq!(second[0].to_bits(), x.to_bits());
        assert_eq!(plan.total_instances, if x > g { 2 } else { 0 });
    }
    let tie = 1e-6_f64;
    for x in [tie.next_down(), tie, tie.next_up()] {
        // At the deadline the first host comes online. A 4C candidate
        // can retire one item, 8C two. The difference is exactly x.
        let d = SchedulerDemandSnapshot {
            work: vec![ordered(2, x, 4)],
            ..Default::default()
        };
        let pool = [spec_capacity(&spec(4), 1.)];
        let boot = 1. - tie / 4.;
        let specs = [spec(4), spec(8)];
        let (base, _) = compare(&d.work, &pool, 1, 1.);
        let gains = specs.each_ref().map(|sp| {
            let trial = [pool[0].clone(), spec_capacity(sp, boot)];
            gains(base, compare(&d.work, &trial, 1, 1.).0, true)
        });
        assert_eq!((gains[1][0] - gains[0][0]).to_bits(), x.to_bits());
        let cfg = AutoscalerRuntimeSettings {
            max_instances: 1,
            ..settings(1, 0)
        };
        let picked = plan_active(&d, &pool, &specs, vec![], &cfg, Some(boot), 0, 0);
        assert_eq!(picked.total_instances, 1);
        assert_eq!(picked.launches[0].vcpus, if x > tie { 8 } else { 4 });
    }
}

#[test]
fn candidate_ties_and_repeated_additions_match_event_gains() {
    // A synthetic 18-item tie used to prefer 2C after multiplication.
    for (n, unit, cores, wait, target, boot, chosen) in [
        (18, 3.3333333333333335e-7, 1, 1., 1, 0, 1),
        (5, 0.999998999, 4, 0., 4, 1, 8),
        (5, 0.999999, 4, 0., 4, 1, 4),
        (5, 0.999999001, 4, 0., 4, 1, 4),
        (63, 0.999998999, 4, 0., 4, 1, 8),
    ] {
        let mut w = ordered(
            if cores == 1 { n } else { n - 1 },
            unit * cores as f64,
            cores,
        );
        w.queue_wait_secs = wait;
        let mut d = SchedulerDemandSnapshot {
            work: vec![w],
            ..Default::default()
        };
        let mut host = local(cores);
        if cores == 4 {
            host.memory_pressure = true;
            d.work.push(pinned(1, unit * 4., 4));
        }
        let mut pool = vec![host];
        let cfg = settings(target, boot);
        let specs = [spec(cores), spec(2 * cores)];
        let mut policy = ScalingPolicy::default();
        let (actual, launches) =
            policy.decide_multi_slice(Instant::now(), &cfg, d.clone(), &pool, &specs, vec![], 0);
        assert_eq!(actual.reason, "scale_up");
        let mut expected = [0; 2];
        let mut base = compare(&d.work, &pool, 1, target as f64).0;
        for i in 0..cfg.max_instances {
            if !base[1].any_overdue || (i > 0 && base[1].forward_gap_core_secs <= 1e-8) {
                break;
            }
            let benefits = specs.each_ref().map(|sp| {
                let mut trial = pool.clone();
                trial.push(spec_capacity(sp, boot as f64));
                gains(base, compare(&d.work, &trial, 1, target as f64).0, i == 0)
            });
            let pick = (0..3)
                .find_map(|k| {
                    let diff = benefits[1][k] - benefits[0][k];
                    (diff.abs() > 1e-6).then_some(usize::from(diff > 0.))
                })
                .unwrap_or(0);
            if benefits[pick].iter().all(|&x| x <= 1e-8) {
                break;
            }
            eprintln!("n={n} unit={unit} round={i} gains={benefits:?} pick={pick}");
            if i == 0 {
                assert_eq!(specs[pick].vcpus, chosen);
            }
            expected[pick] += 1;
            pool.push(spec_capacity(&specs[pick], boot as f64));
            base = compare(&d.work, &pool, 1, target as f64).0;
        }
        assert_eq!(actual.requested_instances, expected.iter().sum::<usize>());
        assert_eq!(
            actual.projected_eta_secs.unwrap().to_bits(),
            base[1].eta_secs.to_bits()
        );
        for (i, sp) in specs.iter().enumerate() {
            assert_eq!(
                launches
                    .iter()
                    .find(|l| l.instance_type == sp.instance_type)
                    .map_or(0, |l| l.count),
                expected[i]
            );
        }
        if n == 63 {
            assert!(actual.requested_instances > 1);
        }
    }
}

#[test]
fn concurrent_fractional_debits_and_external_events_match_each_prefix() {
    let mut total = 0;
    for duration in [0.1, 0.3333333333333333, 1.0000000001, 10.033333333749999] {
        for chunked in [false, true] {
            let mut queue = ordered(91, 4. * duration, 4);
            if chunked {
                queue.ordered_runs.clear();
                queue.chunked = Some(ChunkedRequestSpec {
                    unit_core_secs: duration,
                    remaining_items: 364,
                    max_chunk_items: Some(4),
                    max_threads_per_request: Some(4),
                });
            }
            let mut busy = local(3);
            busy.worker_id = Some(2);
            let mut releasing = local(4);
            releasing.worker_id = Some(3);
            releasing.releases.push(HostRelease {
                threads: 4,
                ready_secs: 19.5 * duration,
                reserved_mem_mb: 1,
            });
            let work = [queue, pinned(2, 3. * duration * 40.421, 3)];
            for t in [0.5, 5., 15., 19.5, 21., 40.421, 47., 48., 200.] {
                let at: f64 = duration * t;
                for horizon in [at.next_down(), at, at.next_up()] {
                    let pool = [
                        local(4),
                        busy.clone(),
                        releasing.clone(),
                        spec_capacity(&spec(8), duration * 31.1),
                    ];
                    for len in 2..=4 {
                        let (_, skipped) = compare(&work, &pool[..len], len.min(3), horizon);
                        total += skipped;
                    }
                }
            }
        }
    }
    assert!(total > 1000);
}

#[test]
fn huge_homogeneous_queues_skip_rounds_and_preserve_unfinished_work() {
    let n = 1_000_000_000_usize;
    let start = Instant::now();
    for item in [0.5, 0.4] {
        let w = ordered(n, item, 4);
        let (m, skipped) =
            simulate_work_with_fast_forward_stats(&[w], &[local(4)], 1, f64::INFINITY, 30.);
        eprintln!(
            "n={n} item={item} elapsed={:?} skipped={skipped} result={m:?}",
            start.elapsed()
        );
        if item.to_bits() == 0.5_f64.to_bits() {
            assert_eq!(skipped, n - 1);
            assert_eq!(m.eta_secs.to_bits(), 125_000_000_f64.to_bits());
            assert_eq!(m.gap_core_secs.to_bits(), 0);
            assert!(!m.any_overdue);
        } else {
            // Independent repeated 0.1 s updates first stall on item 41,943,041.
            assert_eq!(skipped, 41_943_040);
            assert!(m.eta_secs.is_infinite() && m.any_overdue);
            assert_eq!(m.gap_core_secs.to_bits(), 383_222_783.6_f64.to_bits());
            assert_eq!(
                m.gap_core_secs.to_bits(),
                m.queued_forward_gap_core_secs.to_bits()
            );
        }
    }
}

#[test]
fn stalled_chunk_keeps_residual_and_does_not_restart_debounce() {
    let ready = 8_388_608.;
    let pool = [spec_capacity(&spec(4), ready)];
    let work = ordered(1, 0.4, 4);
    let (m, _) = compare(std::slice::from_ref(&work), &pool, 1, f64::INFINITY);
    assert_eq!(
        m[0].gap_core_secs.to_bits(),
        1.4901161415892261e-9_f64.to_bits()
    );
    assert!(m[0].any_overdue && m[0].eta_secs.is_infinite());
    let cfg = settings(300, ready as u64);
    let mut policy = ScalingPolicy::default();
    let d = SchedulerDemandSnapshot {
        work: vec![work],
        ..Default::default()
    };
    let (decision, plan) =
        policy.decide_multi_slice(Instant::now(), &cfg, d, &pool, &[spec(4)], vec![], 0);
    assert_eq!(decision.gap_core_secs.to_bits(), 0.4_f64.to_bits());
    assert_eq!(decision.reason, "no_speedup");
    assert_eq!(decision.eta_secs, None);
    assert!(plan.is_empty() && policy.gap_since.is_none());
}

#[test]
fn passing_boundary_clears_existing_timers_before_next_order() {
    let mut cfg = settings(74, 20);
    cfg.scale_up_debounce_secs = 7;
    let start = Instant::now();
    let item = 42.62857143;
    let mut policy = ScalingPolicy::default();
    let pool = [local(4)];
    for (secs, ms, reason, since) in [
        (0, 599, "debouncing", Some(0)),
        (6, 600, "within_target", None),
        (7, 599, "debouncing", Some(7)),
        (13, 599, "debouncing", Some(7)),
        (14, 599, "scale_up", Some(7)),
        (15, 601, "within_target", None),
    ] {
        let d = SchedulerDemandSnapshot {
            work: vec![
                ordered(6, item, 4),
                pinned(1, item - 4. * ms as f64 / 1000., 4),
            ],
            ..Default::default()
        };
        let base = compare(&d.work, &pool, 1, 74.).0[1];
        let (actual, launches) = policy.decide_multi_slice(
            start + Duration::from_secs(secs),
            &cfg,
            d,
            &pool,
            &[spec(64)],
            vec![],
            0,
        );
        assert_eq!(actual.gap_core_secs.to_bits(), base.gap_core_secs.to_bits());
        assert_eq!(actual.reason, reason);
        assert_eq!(
            policy.gap_since,
            since.map(|s| start + Duration::from_secs(s))
        );
        assert!(policy.non_scalable_since.is_none());
        assert_eq!(actual.gap_duration_secs, since.map_or(0, |s| secs - s));
        assert_eq!(launches.len(), usize::from(reason == "scale_up"));
    }
}

#[test]
fn stalled_after_the_horizon_keeps_measured_savings_and_quota() {
    // Both pools stall well after the 300s observation. The already
    // recorded deadline gap, not an assumed completion, drives the plan.
    let d = SchedulerDemandSnapshot {
        work: vec![ordered(1_000_000_000, 0.4, 4)],
        ..Default::default()
    };
    let cfg = AutoscalerRuntimeSettings {
        max_instances: 1,
        ..settings(300, 20)
    };
    let pool = [local(4)];
    let trial = [local(4), spec_capacity(&spec(4), 20.)];
    let (baseline, _) = simulate_work_with_fast_forward_stats(&d.work, &pool, 1, 300., 30.);
    let (candidate, _) = simulate_work_with_fast_forward_stats(&d.work, &trial, 1, 300., 30.);
    eprintln!("stalled baseline={baseline:?} candidate={candidate:?}");
    assert!(baseline.eta_secs.is_infinite() && candidate.eta_secs.is_infinite());
    assert!(baseline.any_overdue && candidate.any_overdue);
    assert!(baseline.gap_core_secs > candidate.gap_core_secs && candidate.gap_core_secs > 0.);
    let mut policy = ScalingPolicy::default();
    let (decision, plan) =
        policy.decide_multi_slice(Instant::now(), &cfg, d, &pool, &[spec(4)], vec![], 0);
    assert_eq!(
        decision.gap_core_secs.to_bits(),
        baseline.gap_core_secs.to_bits()
    );
    assert_eq!(
        (decision.eta_secs, decision.projected_eta_secs),
        (None, None)
    );
    assert_eq!(
        (
            decision.reason.as_str(),
            decision.requested_instances,
            plan[0].count
        ),
        ("scale_up", 1, 1)
    );
}

#[test]
fn stable_ties_and_zero_clock_steps_can_still_retire_tiny_chunks() {
    for start in [1_f64, 1_f64.next_up(), 2_f64.next_down()] {
        for ulps in [0.25, 0.5, 1.5, 2.5, 3.5] {
            let pool = [spec_capacity(&spec(4), start)];
            let queue = ordered(400, 4. * ulps * f64::EPSILON, 4);
            let (metrics, skipped) = compare(&[queue], &pool, 1, f64::INFINITY);
            assert_eq!(skipped, 399);
            assert!(!metrics[0].any_overdue);
            assert_eq!(metrics[0].gap_core_secs.to_bits(), 0);
        }
    }
}
