use super::*;
use std::sync::mpsc::channel;

#[test]
fn only_the_prefetch_branch_can_yield_its_own_fill() {
    let (_dir, c) = cluster();
    let (_, mut backend) = task_backend(&c);
    let stop = AtomicBool::new(false);
    let (send, ready) = channel();
    let (resume, wait) = channel();
    let (yielded, result) = channel();
    backend.with_prefetch(
        &stop,
        &mut |current| {
            assert!(current.prefetch_stop().is_none());
            current.report_supply(ComputeKind::EvalSeeds, 8, 8);
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(c.demand_snapshot().forecast_parallelism, 11);
            current.report_supply(ComputeKind::EvalSeeds, 0, 0);
            assert_eq!(c.demand_snapshot().forecast_parallelism, 3);
            resume.send(()).unwrap();
            true
        },
        &mut move |next, local| {
            let token = next.prefetch_stop().unwrap();
            assert!(Arc::ptr_eq(&token, &next.prefetch_stop().unwrap()));
            assert!(!std::ptr::eq(token.as_ref(), local));
            assert!(!token.load(Ordering::Acquire));
            next.report_supply(ComputeKind::EvalSeeds, 3, 3);
            send.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            token.store(true, Ordering::Release);
            yielded
                .send((
                    next.prefetch_stop().unwrap().load(Ordering::Acquire),
                    local.load(Ordering::Acquire),
                ))
                .unwrap();
        },
    );
    assert_eq!(result.try_recv().unwrap(), (true, false));
    assert!(!stop.load(Ordering::Acquire));
    assert!(backend.prefetch_stop().is_none());
    assert_eq!(c.demand_snapshot().forecast_parallelism, 0);
    assert!(c.scheduler.lock().unwrap().forecast_owners.is_empty());
}

#[test]
fn cancelled_and_panicking_foreground_restore_the_default_scope() {
    let (_dir, c) = cluster();
    let (_, mut backend) = task_backend(&c);
    let stop = AtomicBool::new(false);
    let mut previous = None;
    for unwind in [false, true] {
        let mut active = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            backend.with_prefetch(
                &stop,
                &mut |current| {
                    current.report_supply(ComputeKind::EvalSeeds, 8, 8);
                    active = c
                        .scheduler
                        .lock()
                        .unwrap()
                        .forecast_owners
                        .keys()
                        .find(|scope| matches!(scope, ForecastScope::Foreground(_)))
                        .copied();
                    assert!(!unwind, "simulated foreground panic");
                    false
                },
                &mut |next, _| {
                    next.report_supply(ComputeKind::EvalSeeds, 3, 3);
                },
            );
        }));
        assert_eq!(result.is_err(), unwind);
        assert!(active.is_some() && active != previous);
        previous = active;
        let s = c.scheduler.lock().unwrap();
        assert!(s.forecasts.is_empty() && s.forecast_owners.is_empty());
        drop(s);
        backend.report_supply(ComputeKind::EvalSeeds, 2, 2);
        assert_eq!(c.demand_snapshot().forecast_parallelism, 2);
        backend.report_supply(ComputeKind::EvalSeeds, 0, 0);
    }
    assert!(!stop.load(Ordering::Acquire));
}

#[tokio::test]
async fn split_batches_and_retries_only_debit_their_own_branch_once() {
    let (_dir, c) = cluster();
    let (task, mut backend) = task_backend(&c);
    let mut local = attach(&c, 1);
    let work = tokio::task::spawn_blocking(move || {
        let (send, ready) = channel();
        let (resume, wait) = channel();
        let (done, finished) = channel();
        let stop = AtomicBool::new(false);
        backend.with_prefetch(
            &stop,
            &mut |current| {
                current.report_supply(ComputeKind::EvalSeeds, 7, 7);
                ready.recv_timeout(Duration::from_secs(5)).unwrap();
                current.execute_request(seeds(2), &stop).unwrap();
                resume.send(()).unwrap();
                finished.recv_timeout(Duration::from_secs(5)).unwrap();
                current.execute_request(seeds(5), &stop).unwrap();
                true
            },
            &mut move |next, local| {
                next.report_supply(ComputeKind::EvalSeeds, 9, 9);
                send.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(5)).unwrap();
                next.execute_request(seeds(3), local).unwrap();
                next.report_supply(ComputeKind::EvalSeeds, 0, 0);
                done.send(()).unwrap();
            },
        );
    });
    for (step, (size, foreground, prefetch)) in [(2, 5, 9), (2, 5, 9), (3, 5, 6), (5, 0, 0)]
        .into_iter()
        .enumerate()
    {
        let (req, items) = request(&mut local).await;
        assert_eq!(items.len(), size);
        let balances = {
            let s = c.scheduler.lock().unwrap();
            let mut balances = [0, 0];
            for ((id, scope, _, _), f) in &s.forecasts {
                assert_eq!(*id, task);
                balances[usize::from(scope.is_prefetch())] += f.units;
            }
            balances
        };
        assert_eq!(balances, [foreground, prefetch]);
        let err = (step == 0).then(|| ProtoError::Storage("retry".into()));
        reply(&c, 1, req, &items, err);
    }
    work.await.unwrap();
    assert_eq!(c.demand_snapshot().scalable_core_secs(), 0.);
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [task],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total, 12.);
}

#[test]
fn ordered_items_consume_only_their_scope_and_stale_updates_cannot_revive_it() {
    let (_dir, c) = cluster();
    let current = ForecastScope::Foreground(1);
    let next = ForecastScope::Prefetch(1);
    let kind = ComputeKind::RankCorrelation;
    let report = |seq, units| SupplyForecast {
        seq,
        ..SupplyForecast::legacy(
            1,
            1,
            kind,
            units,
            units,
            Instant::now() + Duration::from_secs(60),
        )
    };
    let spec = OrderedItemSpec {
        kind,
        work_units: 2,
        max_parallelism: 2,
        requires_lightgbm: false,
        device_preference: None,
        required_gru_backend: None,
        required_target_abi: None,
    };
    let item =
        || ReadyItem::new(autoscaler_demand::make_corr_matrix_req(vec![1], vec![2, 3])).unwrap();
    for (id, scope) in [(1, current), (2, next)] {
        c.open_forecast_scope(scope, (1, 1));
        c.forecast_in(scope, report(1, 4));
        let mut b = batch(
            1,
            id,
            Arc::new(Input::ordered(kind, vec![spec.clone(); 2], None)),
        );
        b.forecast_scope = scope;
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    }
    assert_eq!(c.demand_snapshot().forecast_parallelism, 8);
    let total = c.demand_snapshot().scalable_core_secs();
    for (id, idx, expected) in [(2, 0, 6), (1, 0, 4), (2, 1, 2)] {
        c.scheduler.lock().unwrap().enqueue_ordered(id, idx, item());
        let d = c.demand_snapshot();
        assert_eq!(d.forecast_parallelism, expected);
        assert!((d.scalable_core_secs() - total).abs() < 1e-8);
    }
    c.forecast_in(next, report(1, 4));
    assert_eq!(c.demand_snapshot().forecast_parallelism, 2);
    c.forecast_in(current, report(3, 0));
    c.forecast_in(current, report(2, 6));
    assert_eq!(c.demand_snapshot().forecast_parallelism, 0);
    c.forecast_in(current, report(4, 2));
    c.close_forecast_scope(next);
    c.forecast_in(next, report(9, 100));
    assert_eq!(c.demand_snapshot().forecast_parallelism, 2);
    c.end_epoch(1, 1);
    c.forecast_in(current, report(5, 100));
    assert_eq!(c.demand_snapshot().forecast_parallelism, 0);
    c.scheduler.lock().unwrap().enqueue_ordered(99, 0, item());
    let s = c.scheduler.lock().unwrap();
    assert!(s.forecasts.is_empty() && s.forecast_owners.is_empty());
}
