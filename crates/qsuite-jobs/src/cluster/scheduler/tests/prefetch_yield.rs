use super::*;

#[tokio::test]
async fn yielding_prefetch_keeps_the_stream_open_until_its_last_reply_is_accounted() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    // One long item fills this worker's entire dispatch window.
    let (worker, mut rx) = node(1, 1);
    c.nodes.lock().unwrap().insert(1, worker);
    autoscaler_demand::set_unit(&c, ComputeKind::EvalSeeds, 20.);
    let (publish, mut token) = mpsc::unbounded_channel();
    let run = tokio::task::spawn_blocking(move || {
        let (finished, wait) = std::sync::mpsc::channel();
        let mut result = None;
        let mut prefix = Vec::new();
        backend.with_prefetch(
            &AtomicBool::new(false),
            &mut |_| wait.recv_timeout(Duration::from_secs(8)).is_ok(),
            &mut |next, stop| {
                publish.send(next.prefetch_stop().unwrap()).unwrap();
                // Three submitted items plus a forecast for two more.
                next.report_supply(ComputeKind::EvalSeeds, 5, 5);
                result = Some(next.execute_request_stream(
                    RequestStream::Request {
                        req: seeds(3),
                        max_chunk_items: Some(1),
                    },
                    stop,
                    &mut |_, range, response| {
                        let ComputeResponse::SeedsEvaluated(out) = response? else {
                            panic!("expected seed evaluations")
                        };
                        assert_eq!(range, prefix.len()..prefix.len() + out.items.len());
                        prefix.extend(out.items.into_iter().map(|item| item.factor_id));
                        Ok(StreamDecision::Continue)
                    },
                ));
                finished.send(()).unwrap();
            },
        );
        (result, prefix)
    });
    let (req, items) = request(&mut rx).await;
    assert_eq!(items, [0]);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let telemetry = &mut nodes.get_mut(&1).unwrap().telemetry;
        telemetry.report_seq += 1;
        telemetry.request_running_ms.insert(req, 0);
    }
    let before = c.demand_snapshot();
    assert_eq!((before.unassigned, before.forecast_parallelism), (40., 2));
    let mut updates = c.updates();
    token.recv().await.unwrap().store(true, Ordering::Release);
    let draining = timeout(Duration::from_secs(3), async {
        loop {
            let demand = c.demand_snapshot();
            if demand.unassigned == 0. && demand.forecast_core_secs == 0. {
                break demand;
            }
            updates.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(draining.in_flight_remaining > 0.);
    assert!(!run.is_finished());
    assert!(rx.is_empty(), "yield must not cancel the active worker");
    reply(&c, 1, req, &items, None);
    let (outcome, prefix) = timeout(Duration::from_secs(3), run).await.unwrap().unwrap();
    assert!(matches!(outcome, Some(Err(ProtoError::Cancelled))));
    assert_eq!(prefix, [0]);
    assert!(rx.is_empty(), "yield must not dispatch another chunk");
    let after = c.demand_snapshot();
    assert_eq!(
        (after.scalable_core_secs(), after.compute_core_secs),
        (0., 1.)
    );
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=? AND last_run_epoch=1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(total, 1.);
}
