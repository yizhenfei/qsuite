use super::*;

#[test]
fn observed_lease_separates_pressure_busy_threads_and_cancellation() {
    let broker = Arc::new(ExecutionBroker::new(Arc::new(ComputePool::new(4))));
    broker.set_budget(2, Some(true));
    let stop = AtomicBool::new(false);
    let first = broker.lease_external(1, &stop).unwrap();
    let mut probe = crate::observe::Probe::default();
    let second = broker.lease_observed(4, &stop, Some(&mut probe)).unwrap();
    let row = probe.lease.unwrap();
    assert_eq!(row["desired"], 4);
    assert_eq!(row["effective"], 2);
    assert_eq!(row["available"], 1);
    assert_eq!(row["pressure"], true);
    assert_eq!(row["granted"], second.threads());
    assert_eq!(broker.external_leased(), 2);
    let mut cancelled = crate::observe::Probe::default();
    assert!(matches!(
        broker.lease_observed(1, &AtomicBool::new(true), Some(&mut cancelled)),
        Err(ProtoError::Cancelled)
    ));
    assert!(cancelled.lease.is_none());
    drop((first, second));
    assert_eq!(broker.external_leased(), 0);
}

#[test]
fn busy_pool_reduces_the_real_grant_without_changing_the_available_budget() {
    let pool = Arc::new(ComputePool::new(2));
    let broker = Arc::new(ExecutionBroker::new(pool.clone()));
    let (ready, start) = std::sync::mpsc::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let timeout = Duration::from_secs(10);
    std::thread::scope(|s| {
        s.spawn(|| {
            pool.evaluate(vec![hold], move |gate| {
                ready.send(()).unwrap();
                gate.recv_timeout(timeout).unwrap();
            })
        });
        start.recv_timeout(timeout).unwrap();
        let mut probe = crate::observe::Probe::default();
        let lease = broker
            .lease_observed(2, &AtomicBool::new(false), Some(&mut probe))
            .unwrap();
        let row = probe.lease.unwrap();
        assert_eq!(row["available"], 2);
        assert_eq!(row["granted"], 1);
        assert_eq!(lease.threads(), 1);
        release.send(()).unwrap();
    });
    assert_eq!(broker.external_leased(), 0);
}
