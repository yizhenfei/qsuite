use super::autoscaler_demand::{prod_reconcile_fixture, set_unit, start_loopback_ecs};
use super::*;
use std::sync::mpsc::channel;

// Keep the foreground forecast under a controlled clock. The next window
// starts as a forecast and enters the scheduler during the first gap.
async fn replay(next_missing: usize) -> Vec<(u64, String, u64, usize)> {
    let (endpoint, cloud) = start_loopback_ecs().await;
    let (_dir, mut cfg, cluster, scaler) = prod_reconcile_fixture(endpoint);
    cfg.autoscaler.aliyun.as_mut().unwrap().instance_types = vec!["ecs.g8a.4xlarge".into()];
    let (_tx, shutdown) = watch::channel(false);
    let task = cluster
        .pool
        .write_tx(|tx| {
            TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::FactorSet,
                "rolling",
                None,
                TaskPriority::Normal,
                None,
                "1",
            )?;
            TaskStore::claim_next_task_in(tx, 1, "2")
        })
        .unwrap()
        .unwrap()
        .task_id;
    let mut backend = ClusterComputeBackend::new(
        cluster.clone(),
        WorkloadId::FactorSetBuild(task),
        shutdown.clone(),
        Arc::default(),
    );
    let kind = ComputeKind::ScreenTop5;
    set_unit(&cluster, kind, 0.5);
    let (send, ready) = channel();
    let (release, wait) = channel();
    let mut ticks = Vec::new();
    backend.with_prefetch(
        &AtomicBool::new(false),
        &mut |current| {
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            let start = Instant::now();
            let batch_id = cluster.next_id();
            // The first two readings and the second pulse approximate task 9030.
            // Intermediate samples and the unit cost are controlled inputs.
            for (sec, core_secs) in [
                (0, 1299),
                (20, 1037),
                (40, 900),
                (59, 805),
                (60, 800),
                (61, 800),
                (207, 1284),
                (232, 1031),
            ] {
                let units = core_secs * 2;
                current.report_supply(kind, units, units);
                if sec == 20 && next_missing > 0 {
                    let mut screen = top5_request();
                    screen.items = (1..=next_missing as i64)
                        .map(|id| (id, screen.items[0].1.clone()))
                        .collect();
                    let input = Input::with_max_chunk_items(
                        ComputeRequest::ScreenTop5(screen),
                        None,
                        Some(512),
                    )
                    .unwrap();
                    let mut next = batch(task, batch_id, Arc::new(input));
                    next.task_id = WorkloadId::FactorSetBuild(task);
                    next.streaming = true;
                    let mut scheduler = cluster.scheduler.lock().unwrap();
                    next.forecast_scope = *scheduler
                        .forecast_owners
                        .keys()
                        .find(|scope| scope.is_prefetch())
                        .unwrap();
                    scheduler.submit(next, TaskPriority::Normal);
                }
                *cluster.scaling_time.lock().unwrap() = Some(start + Duration::from_secs(sec));
                scaler.reconcile(&cfg, &cluster, &shutdown).unwrap();
                let d = scaler.snapshot(&cluster).decision;
                let queued = if sec >= 20 { next_missing } else { 0 };
                assert_eq!(d.demand.forecast_parallelism, units + next_missing - queued);
                assert_eq!(d.demand.unassigned, queued as f64 * 0.5);
                assert_eq!(d.demand_core_secs, (units + next_missing) as f64 * 0.5);
                assert!(d.demand.work.iter().all(|w| w.task_id == Some(task)));
                let calls = cloud.lock().unwrap().run_instances_calls;
                ticks.push((sec, d.reason, d.gap_duration_secs, calls));
            }
            if next_missing > 0 {
                cluster.release_batch(batch_id);
            }
            current.report_supply(kind, 0, 0);
            release.send(()).unwrap();
            true
        },
        &mut move |next, _| {
            if next_missing > 0 {
                next.report_supply(kind, next_missing, next_missing);
            }
            send.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(15)).unwrap();
            next.report_supply(kind, 0, 0);
        },
    );
    assert!(cluster.demand_snapshot().work.is_empty());
    let creates: usize = cluster
        .pool
        .read()
        .query_row(
            "SELECT COUNT(*) FROM autoscaler_events WHERE action='create'
         AND reason='scale_up' AND gap_duration_secs=60 AND target_delta=1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let cloud = cloud.lock().unwrap();
    assert_eq!(creates, cloud.run_instances_calls);
    if creates > 0 {
        assert_eq!(cloud.instances["i-1"]["Cpu"], 16);
    }
    ticks
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_window_misses_carry_the_gap_to_the_normal_debounce_deadline() {
    let ticks = replay(1238).await;
    for (sec, reason, elapsed, calls) in ticks {
        let expected = match sec {
            0..60 => ("debouncing", sec, 0),
            60 => ("scale_up", 60, 1),
            _ => ("within_target", 0, 1),
        };
        assert_eq!((reason.as_str(), elapsed, calls), expected, "t={sec}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_or_small_next_window_does_not_bridge_separate_demand_spikes() {
    for missing in [0, 100] {
        let ticks = replay(missing).await;
        for (sec, reason, elapsed, calls) in ticks {
            let expected = if matches!(sec, 0 | 207) {
                "debouncing"
            } else {
                "within_target"
            };
            assert_eq!(
                (reason.as_str(), elapsed, calls),
                (expected, 0, 0),
                "t={sec}"
            );
        }
    }
}
