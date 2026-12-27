use super::*;

mod boundaries;
#[path = "rank_corr_observation.rs"]
mod rank_corr_observation;
use crate::cluster::observation::{Scan, Trace};

#[test]
fn scanning_another_flow_does_not_grant_or_charge_it() {
    let (_dir, c) = cluster();
    let _worker = attach(&c, 1);
    let scans = [1, 2, 3].map(|batch_id| {
        Arc::new(Scan {
            batch_id,
            ..Default::default()
        })
    });
    let input = Arc::new(Input::new(seeds(2), None).unwrap());
    {
        let mut scheduler = c.scheduler.lock().unwrap();
        for scan in &scans {
            let mut b = batch(1, scan.batch_id, input.clone());
            if scan.batch_id > 1 {
                b.task_id = WorkloadId::FactorEval(scan.batch_id);
            }
            b.scan = Some(scan.clone());
            scheduler.submit(b, TaskPriority::Normal);
        }
        assert_eq!(
            scheduler.rejection(WorkloadId::SeedRun(1), TASK_BYTES, true),
            Some("bytes")
        );
    }
    assert!(c.allocate(3, None).unwrap().is_none());
    assert!(
        scans
            .iter()
            .all(|s| s.first.get().is_some() && s.grant.get().is_none())
    );
    assert!(scans[0].call.get().is_none());
    assert!(scans[2].call.get().is_some());
    assert_eq!(scans[2].same.load(Ordering::Relaxed), 1);
    assert_eq!(scans[1].cross.load(Ordering::Relaxed), 1);
    let (a, _rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.batch_id, 1);
    assert!(scans[0].grant.get().is_some());
    assert_eq!(scans[0].grant.get().copied(), a.observed_grant);
    assert!(scans[0].first.get() <= scans[0].call.get());
    assert!(scans[1].grant.get().is_none());
    let mut scheduler = c.scheduler.lock().unwrap();
    assert!(scheduler.settle(&a, Default::default(), true, true));
    assert!(!scheduler.settle(&a, Default::default(), true, true));
}

#[test]
fn unmounted_backtest_requires_matching_epoch_session_and_enqueued_winner() {
    let (_dir, c) = cluster();
    let worker_id = 2;
    let _worker = attach(&c, worker_id);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let kinds = &mut nodes
            .get_mut(&worker_id)
            .unwrap()
            .hello
            .capabilities
            .compute_kinds;
        if !kinds.contains(&ComputeKind::RunBacktest) {
            kinds.push(ComputeKind::RunBacktest);
        }
    }
    let req = backtest_req(Vec::new());
    let input = Arc::new(Input::new(req.clone(), None).unwrap());
    c.scheduler
        .lock()
        .unwrap()
        .submit(batch(1, 4, input), TaskPriority::Normal);
    let (mut a, _rx) = c.allocate(4, None).unwrap().unwrap();
    for (epoch, sent, settled, expected) in [
        (2, true, true, false),
        (1, false, true, false),
        (1, true, false, false),
        (1, true, true, true),
    ] {
        let s = Arc::new(Scan {
            scope: observe::Scope::task(1, epoch),
            batch_id: 4,
            ..Default::default()
        });
        let mut trace = Trace::start(&Some(s.clone()), &a).unwrap();
        trace.action = Some(observe::Action::new(&req));
        trace.enqueued = sent.then(Instant::now);
        trace.settled = Some(settled);
        trace.accepted(Default::default());
        assert_eq!(s.winner.get().is_some(), expected);
    }
    a.session_id.clear();
    let s = Arc::new(Scan {
        scope: observe::Scope::task(1, 1),
        ..Default::default()
    });
    assert!(!Trace::start(&Some(s), &a).unwrap().identifiable);
}

#[tokio::test]
async fn observed_timeout_retries_only_current_result_and_releases_late_reply() {
    let (_dir, c) = cluster();
    let _setup = backend(&c);
    let mut b = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::FactorEval(1),
        watch::channel(false).1,
        Arc::default(),
    );
    let mut local = attach(&c, 1);
    let mut remote = attach(&c, 2);
    b.expire_first_attempt();
    let serve = async {
        let (stale, items) = request(&mut local).await;
        let (current, retried) = request(&mut remote).await;
        assert_ne!(current, stale);
        assert_eq!(items, retried);
        let old = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&stale)
            .unwrap();
        assert!(
            old.reply
                .send((Ok(ComputeResponse::RoundFinalized), Default::default()))
                .is_err()
        );
        reply(&c, 2, current, &retried, None);
    };
    let (out, ()) = tokio::join!(b.compute(seeds(1), None), serve);
    assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
    assert!(b.take_backtest_winner().is_none());
    assert_eq!(
        c.scheduler.lock().unwrap().costs["EvalSeeds"].sample_count,
        1
    );
}

#[tokio::test]
async fn reclaim_before_first_pin_cannot_relabel_an_old_executor() {
    let (_dir, cluster) = cluster();
    let _setup = backend(&cluster);
    let make = |claim| {
        ClusterComputeBackend::new(
            cluster.clone(),
            WorkloadId::FactorEval(1),
            watch::channel(true).1,
            Arc::default(),
        )
        .with_observation_claim(claim)
    };
    let mut old = make(Some((1, 1)));
    assert_eq!(old.observation().run_epoch, Some(1));
    assert_eq!(make(None).observation().run_epoch, None);
    assert_eq!(make(Some((2, 1))).observation().run_epoch, None);
    cluster
        .pool
        .write_tx(|tx| {
            tx.execute("UPDATE tasks SET run_epoch=2 WHERE task_id=1", [])?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    // Even a new domain scope cannot overwrite the original claim. Cancel
    // immediately after the real pin to avoid needing a worker in this test.
    old.set_observation(observe::Scope::task(1, 2));
    let mut new = make(Some((1, 2)));
    tokio::task::spawn_blocking(move || {
        for (executor, epoch) in [(&mut old, None), (&mut new, Some(2))] {
            assert!(matches!(
                executor.execute_request(seeds(1), &AtomicBool::new(false)),
                Err(ProtoError::Cancelled)
            ));
            assert_eq!(executor.observation().run_epoch, epoch);
            assert!(executor.take_backtest_winner().is_none());
        }
    })
    .await
    .unwrap();
}
