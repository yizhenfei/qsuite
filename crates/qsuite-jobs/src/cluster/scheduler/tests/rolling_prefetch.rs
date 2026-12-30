use super::*;

fn rolling_batch(id: u64, scope: ForecastScope, request: ComputeRequest) -> ComputeBatch {
    let mut b = batch(1, id, Arc::new(Input::new(request, None).unwrap()));
    b.task_id = WorkloadId::FactorSetBuild(1);
    b.forecast_scope = scope;
    b.streaming = b.input.kind() != ComputeKind::PrepareSeedEval;
    b
}

fn next_prepare(id: u64) -> ComputeBatch {
    rolling_batch(
        id,
        ForecastScope::Prefetch(1),
        ComputeRequest::PrepareSeedEval(PrepareSeedEvalRequest {
            segment_start: "2024-01-01".parse().unwrap(),
            segment_end: None,
            universe: qsuite_eval::UniverseSpec::AllStock,
            scope_universe: None,
            benchmark: "000300.SH".parse().unwrap(),
            min_list_days: 60,
            neutralize: qsuite_eval::NeutralizeMode::None,
            exec_price: qsuite_eval::ExecPriceMode::Open,
            fee_bps: 0.0,
            custom_head: None,
            periods_per_year: None,
        }),
    )
}

#[test]
fn next_window_gets_one_prepare_on_the_first_refill_of_a_busy_worker() {
    let (_dir, c) = cluster();
    let (mut local, _rx) = node(1, 4);
    local.hello.memory_limit_mb = 8192;
    c.nodes.lock().unwrap().insert(1, local);
    let mut screen = top5_request();
    screen.items = (1..=1238)
        .map(|id| (id, screen.items[0].1.clone()))
        .collect();
    let current = rolling_batch(
        1,
        ForecastScope::Foreground(1),
        ComputeRequest::ScreenTop5(screen),
    );
    c.scheduler
        .lock()
        .unwrap()
        .submit(current, TaskPriority::Normal);
    let mut issued = vec![];
    while let Some(request) = c.allocate(1, None).unwrap() {
        issued.push(request);
    }
    assert!(!issued.is_empty());
    let screen_cursor = {
        let mut s = c.scheduler.lock().unwrap();
        assert!(s.batches[&1].pending());
        s.submit(next_prepare(2), TaskPriority::Normal);
        s.batches[&1].cursor
    };
    assert!(c.allocate(2, None).unwrap().is_none());

    // Refill without draining the foreground backlog or preempting a request.
    let settle = |a: &Attempt, success| {
        let mut s = c.scheduler.lock().unwrap();
        let mut nodes = c.nodes.lock().unwrap();
        let local = nodes.get_mut(&1).unwrap();
        assert!(local.pending.remove(&a.req_id).is_some());
        assert!(s.settle(a, Default::default(), success, true));
    };
    settle(&issued[0].0, true);
    assert!(c.allocate(1, None).unwrap().is_none());
    let (prepare, _reply) = c
        .allocate(2, None)
        .unwrap()
        .expect("next window can probe its cache");
    assert_eq!(prepare.kind, ComputeKind::PrepareSeedEval);
    settle(&prepare, false);
    {
        let mut s = c.scheduler.lock().unwrap();
        s.batches.get_mut(&2).unwrap().retries.push(prepare.chunk);
        assert_eq!(s.flows.len(), 1);
    }
    assert!(c.allocate(2, None).unwrap().is_none());
    let (resumed, _reply) = c
        .allocate(1, None)
        .unwrap()
        .expect("retry yields to current screen");
    assert_eq!(resumed.chunk.range.start, screen_cursor);
}

#[test]
fn prepare_respects_other_flows_and_nested_foreground_requests() {
    let mut s = ComputeScheduler::default();
    let (worker, _rx) = node(1, 4);
    let mut nodes = BTreeMap::from([(1, worker)]);
    let now = Instant::now();
    let current = rolling_batch(1, ForecastScope::Foreground(1), seeds(500));
    s.submit(current, TaskPriority::Normal);
    s.submit(next_prepare(2), TaskPriority::Normal);
    let mut nested = rolling_batch(3, ForecastScope::Foreground(1), seeds(1));
    nested.streaming = false;
    s.submit(nested, TaskPriority::Normal);
    let other = batch(2, 4, Arc::new(Input::new(seeds(1), None).unwrap()));
    s.submit(other, TaskPriority::Normal);
    let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.batch, 3);
    let nested = s.charge(choice, &nodes[&1], 1, 1, now);
    let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.batch, 4);
    assert_eq!(nested.weight, weight(TaskPriority::Normal));
    let _other = s.charge(choice, &nodes[&1], 2, 2, now);
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().batch, 2);
}

#[test]
fn bulk_prefetch_yields_without_aging_its_queued_work_in_the_simulation() {
    let mut s = ComputeScheduler::default();
    let (worker, _rx) = node(1, 4);
    let mut nodes = BTreeMap::from([(1, worker)]);
    let start = Instant::now();
    let now = start + Duration::from_secs(350);
    let mut prefetch = rolling_batch(1, ForecastScope::Prefetch(1), seeds(100));
    prefetch.wait_started_at = Some(start);
    s.submit(prefetch, TaskPriority::Normal);
    let mut current = rolling_batch(2, ForecastScope::Foreground(1), seeds(100));
    current.submitted_at = start;
    s.submit(current, TaskPriority::Normal);
    let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.batch, 2);
    let snapshot = s.snapshot(&nodes, true, now);
    let demand = |id| {
        snapshot
            .work
            .iter()
            .find(|w| w.batch_id == Some(id))
            .unwrap()
    };
    assert!(demand(1).core_secs > 0.);
    assert_eq!(demand(1).core_secs, demand(2).core_secs);
    assert_eq!(demand(1).queue_wait_secs, 0.);
    assert_eq!(demand(2).queue_wait_secs, 350.);
    assert_eq!(s.batches[&1].wait_started_at, Some(start));
}
