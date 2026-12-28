use super::autoscaler_demand::{
    build_ordered_rank_corr_batch, make_corr_matrix_req, prod_reconcile_fixture, start_loopback_ecs,
};
use super::*;
use crate::autoscaler::{
    resolve_instance_specs, simulate_work_step_by_step, simulate_work_with_fast_forward_stats,
    worker_capacity,
};

fn submit_corr(c: &WorkerCluster, batch_id: u64, blocks: usize, width: usize) {
    let items = (0..blocks as i64)
        .map(|idx| {
            let first = width as i64 * idx + 2;
            (
                make_corr_matrix_req(vec![1], (first..first + width as i64).collect()),
                width,
                width,
            )
        })
        .collect();
    let mut b = build_ordered_rank_corr_batch(batch_id, items);
    b.task_id = WorkloadId::FactorEval(1);
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
}

fn settle_corr(c: &WorkerCluster, id: u64, width: usize, sample: f64) {
    submit_corr(c, id, 1, width);
    let (a, _reply) = c.allocate(id, None).unwrap().unwrap();
    let stats = ChunkExecStats {
        completed_units: width as _,
        compute_core_secs: sample,
        ..Default::default()
    };
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .pending
        .remove(&a.req_id)
        .unwrap();
    assert!(c.scheduler.lock().unwrap().settle(&a, stats, true, true));
    c.record(a.cost_bucket, &[stats], None, sample);
    c.release_batch(id);
    let ema = ComputeScheduler::load(&c.pool)
        .unwrap()
        .unit(ComputeKind::RankCorrelation);
    assert_eq!(
        ema.to_bits(),
        c.scheduler
            .lock()
            .unwrap()
            .unit(ComputeKind::RankCorrelation)
            .to_bits()
    );
    eprintln!("settle {width} pairs sample={sample} EMA={ema:?}");
}

async fn timeline(samples: [(usize, f64); 3], times: &[u64]) -> u64 {
    let (endpoint, ecs) = start_loopback_ecs().await;
    let (_dir, cfg, c, scaler) = prod_reconcile_fixture(endpoint);
    let (_tx, shutdown) = watch::channel(false);
    let (specs, disabled) = resolve_instance_specs(cfg.autoscaler.aliyun.as_ref().unwrap());
    assert!(disabled.is_empty());
    let spec = &specs[0];
    let settings = &scaler.snapshot(&c).settings;
    assert_eq!(
        (
            settings.target_backlog_secs,
            settings.boot_estimate_secs,
            settings.scale_up_debounce_secs,
            settings.check_interval_secs,
            settings.max_instances
        ),
        (300, 120, 60, 20, 16)
    );
    *c.security_count_hint.lock().unwrap() = Some((Instant::now(), 12));
    for (i, (width, sample)) in samples.into_iter().enumerate() {
        settle_corr(&c, i as u64 + 1, width, sample);
    }
    submit_corr(&c, 4, 6, 4);
    let (a, _reply) = c.allocate(4, None).unwrap().unwrap();
    assert_eq!(a.chunk.estimate.to_bits(), 200.133333335_f64.to_bits());
    assert!(c.allocate(4, None).unwrap().is_none());
    let start = Instant::now();
    c.scheduler
        .lock()
        .unwrap()
        .batches
        .get_mut(&4)
        .unwrap()
        .wait_started_at = Some(start - Duration::from_millis(203));
    let mut ticks = Vec::new();
    let mut metrics = Vec::new();
    for &ns in times {
        let dt = Duration::from_nanos(ns);
        *c.scaling_time.lock().unwrap() = Some(start + dt);
        {
            let mut nodes = c.nodes.lock().unwrap();
            let t = &mut nodes.get_mut(&1).unwrap().telemetry;
            t.report_seq += 1;
            t.memory_used_mb = 20_100;
            t.memory_pressure = true;
            t.memory_reserved_mb = a.requested_mb;
            t.request_running_ms
                .insert(a.req_id, 200 + dt.as_millis() as u64);
        }
        let (raw, live, _) = c.scaling_snapshot();
        assert_eq!(raw.work[0].ordered_runs[0].count, 5);
        let mut pool = worker_capacity(&live.workers[0], &raw);
        let base = pool.len();
        let mut reference_gap = 0;
        for added in 0..=1 {
            let (fast, rounds) =
                simulate_work_with_fast_forward_stats(&raw.work, &pool, base, 300., 30.);
            let step = simulate_work_step_by_step(&raw.work, &pool, base, 300., 30.);
            eprintln!(
                "ns={ns} +{added} skipped={rounds} fast={:?} step={:?}",
                fast.decision_bits(),
                step.decision_bits()
            );
            if added == 0 {
                reference_gap = step.gap_core_secs.to_bits();
            }
            metrics.push((fast.decision_bits(), step.decision_bits()));
            pool.push(Capacity::host(
                spec.vcpus,
                120.,
                spec.safe_memory_mb,
                spec.capabilities.clone(),
            ));
        }
        scaler.reconcile(&cfg, &c, &shutdown).unwrap();
        let decision = scaler.snapshot(&c).decision;
        let since = scaler
            .gap_since_for_test()
            .map(|t| t.duration_since(start).as_nanos());
        let calls = ecs.lock().unwrap().run_instances_calls;
        eprintln!(
            "ns={ns} wait={} gap={:?} bits={} since={since:?} elapsed={} reason={} calls={calls}",
            raw.work[0].queue_wait_secs,
            decision.gap_core_secs,
            decision.gap_core_secs.to_bits(),
            decision.gap_duration_secs,
            decision.reason
        );
        ticks.push((
            decision.reason,
            decision.gap_core_secs.to_bits(),
            since,
            decision.gap_duration_secs,
            decision.requested_instances,
            calls,
            reference_gap,
        ));
        if calls > 0 {
            break;
        }
    }
    let conn = c.pool.read();
    let mut statement = conn
        .prepare(
            "SELECT action,reason,gap_core_secs,gap_duration_secs,target_delta
         FROM autoscaler_events ORDER BY event_id",
        )
        .unwrap();
    let events = statement
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, f64>(2)?.to_bits(),
                r.get::<_, u64>(3)?,
                r.get::<_, i64>(4)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    drop(statement);
    drop(conn);
    eprintln!("SQL={events:?}");
    assert_eq!(ticks.len(), times.len());
    for (actual, expected) in metrics {
        assert_eq!(actual, expected);
    }
    let last = times.len() - 1;
    assert_eq!(ticks[0].1, 9.999922667702776e-9_f64.to_bits());
    assert_eq!(ticks[last].1, 131.47866667500003_f64.to_bits());
    for (&ns, (reason, gap, since, elapsed, requested, calls, reference_gap)) in
        times.iter().zip(&ticks)
    {
        assert_eq!(gap, reference_gap, "ns={ns}");
        let first_purchase = usize::from(ns == 80 * SECOND);
        let expected_reason = match ns / SECOND {
            0 => "within_target",
            80 => "scale_up",
            _ => "debouncing",
        };
        assert_eq!(reason, expected_reason);
        assert_eq!(*since, (ns > 0).then_some(20_000_000_000));
        assert_eq!(*elapsed, (ns / SECOND).saturating_sub(20));
        assert_eq!((*requested, *calls), (first_purchase, first_purchase));
    }
    assert_eq!(
        events,
        vec![
            ("hold".into(), "within_target".into(), ticks[0].1, 0, 0),
            ("hold".into(), "debouncing".into(), ticks[1].1, 0, 0),
            ("create".into(), "scale_up".into(), ticks[last].1, 60, 1)
        ]
    );
    *c.scaling_time.lock().unwrap() = Some(start + Duration::from_secs(81));
    scaler.reconcile(&cfg, &c, &shutdown).unwrap();
    let d = scaler.snapshot(&c).decision;
    assert_eq!(
        (
            d.reason.as_str(),
            d.requested_instances,
            d.gap_duration_secs
        ),
        ("within_target", 0, 0)
    );
    assert!(scaler.gap_since_for_test().is_none());
    assert_eq!(ecs.lock().unwrap().run_instances_calls, 1);
    let rows: usize = c
        .pool
        .read()
        .query_row(
            "SELECT count(*) FROM autoscaler_events WHERE action='hold' AND reason='within_target'
         AND gap_duration_secs=0 AND target_delta=0",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(rows, 2);
    times[last]
}

const SECOND: u64 = 1_000_000_000;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_precision_default_debounce_regular_ticks() {
    let first = timeline(
        [(1, 250.), (1, 250.), (2, 145.652086675)],
        &[0, 20, 40, 60, 80].map(|t| t * SECOND),
    )
    .await;
    assert_eq!(first, 80 * SECOND);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn autoscaler_precision_default_debounce_adjacent_ticks() {
    let first = timeline(
        [(4, 1000.), (4, 1000.), (4, 291.304173350)],
        &[
            0,
            20 * SECOND,
            40 * SECOND,
            60 * SECOND - 1,
            60 * SECOND,
            80 * SECOND - 1,
            80 * SECOND,
        ],
    )
    .await;
    assert_eq!(first, 80 * SECOND);
}
