use super::*;
use qsuite_core::cne5::Cne5ReturnKind;

fn request() -> ScreenCne5Batch {
    let mut b = top5_request();
    b.eval.end = Some("2026-02-27".parse().unwrap());
    ScreenCne5Batch {
        eval: b.eval,
        warmup_days: b.warmup_days,
        ret_kind: Cne5ReturnKind::C2c,
        items: b.items,
    }
}

fn reply(batch: &ScreenCne5Batch) -> ScreenCne5Output {
    ScreenCne5Output {
        eval_config_hash: "c".repeat(64),
        cne5_spec_hash: "d".repeat(64),
        ret_kind: batch.ret_kind,
        items: batch
            .items
            .iter()
            .map(|(id, _)| (*id, "a".repeat(64), Default::default()))
            .collect(),
    }
}

#[test]
fn validates_hashes_masks_chunk_size_and_signal_reservation() {
    let mut b = request();
    let out = reply(&b);
    let payload = ComputeRequest::ScreenCne5(b.clone());
    let input = Input::new(payload.clone(), None).unwrap();
    let valid = |out| {
        input
            .validate(0..4, &ComputeResponse::Cne5Screened(out))
            .is_ok()
    };
    assert!(valid(out.clone()));
    let rejected = |modify: fn(&mut ScreenCne5Output)| {
        let mut changed = out.clone();
        modify(&mut changed);
        !valid(changed)
    };
    assert!(rejected(|o| o.items.swap(1, 2)));
    assert!(rejected(|o| o.items[0].1.clear()));
    assert!(rejected(
        |o| o.items[0].2.pure_rank_ic_ann_ir_5d = Some(f64::NAN)
    ));
    assert!(rejected(|o| o.ret_kind = Cne5ReturnKind::O2o));
    assert!(rejected(|o| o.cne5_spec_hash = "0".repeat(64)));
    assert!(rejected(|o| o.eval_config_hash.clear()));
    assert!(rejected(|o| o.items.clear()));
    let demand = |req: &ComputeRequest| request_demand(req, 5000, None, 7, u64::MAX);
    let small = demand(&payload);
    assert!(small.memory_mb > 264);
    assert_eq!(small.scratch_bytes, 7);
    b.items.extend((10..55).map(|id| (id, "expr".into())));
    let many = ComputeRequest::ScreenCne5(b.clone());
    let full = demand(&many);
    assert!(full.memory_mb > small.memory_mb);
    let many = Input::new(many, None).unwrap();
    let end = many.end(0, 100).unwrap();
    assert_eq!(end, ScreenCne5Batch::MAX_ITEMS);
    assert_eq!(full, demand(&many.slice(0..end)));
    assert_eq!(many.split_point(&(0..end)), Some(end / 2));
    b.items[0].0 = b.items.last().unwrap().0;
    assert!(Input::new(ComputeRequest::ScreenCne5(b), None).is_err());
}

#[tokio::test]
async fn screen_stream_uses_a_single_core_per_chunk_and_debits_forecast() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut rx = attach(&c, 1);
    backend.report_supply(ComputeKind::ScreenCne5, 4, 4);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 2.);
    let run = tokio::task::spawn_blocking(move || {
        let mut ids = Vec::new();
        backend
            .execute_request_stream(
                RequestStream::Request {
                    req: ComputeRequest::ScreenCne5(request()),
                    max_chunk_items: Some(2),
                },
                &AtomicBool::new(false),
                &mut |_, range, response| {
                    let ComputeResponse::Cne5Screened(out) = response? else {
                        panic!()
                    };
                    assert_eq!(range, ids.len()..ids.len() + out.items.len());
                    ids.extend(out.items.into_iter().map(|item| item.0));
                    Ok(StreamDecision::Continue)
                },
            )
            .unwrap();
        ids
    });
    let mut done = 0;
    while done < 4 {
        let Some((_, WsMessage::Binary(data))) =
            timeout(Duration::from_secs(5), rx.recv()).await.unwrap()
        else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::ScreenCne5(b),
            ..
        } = MasterToWorker::decode(&data).unwrap()
        else {
            panic!()
        };
        assert!((1..=2).contains(&b.items.len()));
        assert_eq!(c.demand_snapshot().forecast_core_secs, 0.);
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .complete(req_id, c.grace)
            .unwrap();
        let load = pending.load.unwrap();
        assert_eq!((load.threads, load.occupancy), (1, Occupancy::Serial));
        done += b.items.len();
        let response = ComputeResponse::Cne5Screened(reply(&b));
        let stats = ChunkExecStats {
            compute_core_secs: b.items.len() as f64,
            completed_units: response.completed_units(0),
            ..Default::default()
        };
        pending.reply.send((Ok(response), stats)).unwrap();
        c.changed();
    }
    assert_eq!(
        timeout(Duration::from_secs(5), run).await.unwrap().unwrap(),
        [9, 3, 6, 1]
    );
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=? AND last_run_epoch=1",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total, 4.);
}

#[test]
fn a_small_worker_receives_only_as_many_signals_as_it_can_hold() {
    let payload = request();
    let input = Input::new(ComputeRequest::ScreenCne5(payload.clone()), None).unwrap();
    let mut b = batch(1, 1, Arc::new(input));
    b.streaming = true;
    b.market.securities = 5000;
    let mut scheduler = ComputeScheduler::default();
    let (mut n, _rx) = node(1, 8);
    let limit = cne5_chunk_memory_mb(&b, &payload, 0, 2);
    n.telemetry.memory_safe_limit_mb = limit;
    let mut nodes = BTreeMap::from([(1, n)]);
    scheduler.submit(b, TaskPriority::Normal);
    let now = Instant::now();
    let choice = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.end, 2);
    assert_eq!(choice.demand.memory_mb, limit);
    let attempt = scheduler.charge(choice, &nodes[&1], 1, 1, now);
    assert_eq!(attempt.requested_mb, limit);
    let retry =
        demand_for_batch(&scheduler.batches[&1], Some(&attempt.chunk), 0, 8, u64::MAX).unwrap();
    assert_eq!(retry.memory_mb, limit);
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
}
