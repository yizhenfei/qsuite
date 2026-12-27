use super::*;
use crate::autoscaler::{AutoscalerRuntimeSettings, ScalingPolicy, worker_capacity};

#[test]
fn autoscaler_snapshot_propagates_inflight_memory_pressure_and_queue_wait_age() {
    let (_dir, c) = cluster();
    let (mut n, _rx) = node(1, 4);
    n.hello.total_memory_mb = 32_768;
    n.hello.memory_limit_mb = 22_214;
    n.telemetry.memory_safe_limit_mb = 22_214;
    n.telemetry.non_reclaimable_baseline_mb = 1_000;
    c.nodes.lock().unwrap().insert(1, n);

    let req1 = Arc::new(Input::new(seeds(1_200), None).unwrap());
    let req2 = Arc::new(Input::new(seeds(1_200), None).unwrap());
    let mut b1 = batch(10, 10, req1);
    let mut b2 = batch(11, 11, req2);
    b1.explicit_demand = Some(ResourceDemand {
        memory_mb: 11_849,
        ..Default::default()
    });
    b2.explicit_demand = Some(ResourceDemand {
        memory_mb: 11_849,
        ..Default::default()
    });
    let old = Instant::now() - Duration::from_secs(320);
    b2.submitted_at = old;
    b2.wait_started_at = Some(old);
    b2.shortage = b2.explicit_demand;

    c.scheduler.lock().unwrap().submit(b1, TaskPriority::Normal);
    let (a1, _reply) = c.allocate(10, None).unwrap().unwrap();
    c.scheduler.lock().unwrap().submit(b2, TaskPriority::Normal);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.request_running_ms.insert(a1.req_id, 10_000);
        t.memory_reserved_mb = 11_849;
        t.memory_pressure = true;
    }

    let demand = c.demand_snapshot();
    let in_flight = demand
        .work
        .iter()
        .find(|w| w.task_id == Some(10) && w.in_flight)
        .expect("running Shared attempt must be marked in_flight");
    assert_eq!(in_flight.queue_wait_secs, 0.);
    // Under memory_pressure, the lone running chunk claims the worker's idle memory budget.
    assert_eq!(in_flight.min_memory_mb, 21_214);

    let queued = demand
        .work
        .iter()
        .find(|w| w.task_id == Some(11) && !w.in_flight)
        .expect("blocked batch must appear as queued slice");
    assert!(queued.queue_wait_secs >= 319.);
    assert_eq!(queued.min_memory_mb, 11_849);

    let worker = &c.snapshot().workers[0];
    let pool = worker_capacity(worker, &demand);
    assert_eq!(pool.len(), 1);
    assert_eq!(pool[0].memory_mb, 21_214);

    // Even when memory_waiters holds a dispatched attempt, it remains visible to autoscaler.
    {
        let mut nodes = c.nodes.lock().unwrap();
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq += 1;
        t.wait_reason = Some("memory".into());
        t.memory_waiters = vec![a1.req_id];
    }
    let waiting_demand = c.demand_snapshot();
    assert!(waiting_demand.memory_wait_core_secs > 0.);
    assert!(
        waiting_demand
            .work
            .iter()
            .any(|w| w.task_id == Some(10) && !w.in_flight)
    );
    assert!(waiting_demand.scalable_core_secs() >= waiting_demand.memory_wait_core_secs);

    // Active policy sees overdue work and scales up once debounce elapses.
    let settings = AutoscalerRuntimeSettings {
        enabled: true,
        target_backlog_secs: 300,
        scale_up_debounce_secs: 60,
        boot_estimate_secs: 120,
        max_instances: 4,
        ..Default::default()
    };
    let candidate = Capacity {
        threads: 64,
        ready_secs: 120.,
        memory_mb: 209_715,
        capabilities: WorkerCapabilities::new(true),
    };
    let mut policy = ScalingPolicy::default();
    let now = Instant::now();
    let d0 = policy.decide(now, &settings, demand.clone(), &pool, &candidate, 0);
    assert_eq!(d0.reason, "debouncing");
    let d60 = policy.decide(
        now + Duration::from_secs(60),
        &settings,
        demand,
        &pool,
        &candidate,
        0,
    );
    assert_eq!(d60.reason, "scale_up");
    assert_eq!(d60.requested_instances, 1);
}
