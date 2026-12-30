use super::*;
use std::{
    sync::{Arc, mpsc},
    time::Duration,
};

struct Paused {
    worker: Worker,
    stop: Arc<AtomicBool>,
    ready: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
}

impl KernelBackend for Paused {
    fn prefetch_stop(&self) -> Option<Arc<AtomicBool>> {
        Some(self.stop.clone())
    }

    fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
        self.worker.report_supply(kind, units, parallelism);
    }

    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        if matches!(req, ComputeRequest::EvalSeeds(_)) {
            self.ready.send(()).unwrap();
            self.release.recv_timeout(Duration::from_secs(10)).unwrap();
            assert!(self.stop.load(Ordering::Acquire));
            assert!(!stop.load(Ordering::Acquire));
            return Err(ProtoError::Cancelled);
        }
        self.worker.execute_request(req, stop)
    }
}

#[test]
fn only_a_cold_foreground_preempts_the_speculative_fill_and_reuses_committed_screens() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("f.db")).unwrap();
    let (compiled, prepared, worker) = fixture(&store, 7);
    let mut front = Worker::new(&prepared);
    let filter = spec();
    let mut stricter = filter.clone();
    stricter.research.min_top5_ir_5d = Some(4.);
    let stop = Arc::new(AtomicBool::new(false));
    let (ready, prepared_screens) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let mut paused = Paused {
        worker,
        stop: stop.clone(),
        ready,
        release: wait,
    };
    let foreground = WindowEvaluation {
        store: &store,
        prepared: &prepared,
        compiled: &compiled,
        input_digest: "same",
        spec: &filter,
        ann: 242.,
        stop: None,
    };
    let cancelled = AtomicBool::new(false);
    let speculative = WindowEvaluation {
        stop: Some(&cancelled),
        ..foreground
    };
    std::thread::scope(|scope| {
        let child = scope.spawn(|| speculative.prefetch(&mut paused));
        prepared_screens
            .recv_timeout(Duration::from_secs(10))
            .unwrap();
        // All screened factors miss the stricter cutoff. This reader needs
        // no new reports and must leave the speculative producer alone.
        let warm = WindowEvaluation {
            spec: &stricter,
            ..foreground
        };
        let (items, _) = warm
            .ranked(&mut front, &HashSet::new(), &[], |_, _, _| {
                panic!("warm reader waited")
            })
            .unwrap();
        assert!(items.is_empty() && front.forecasts.is_empty());
        assert!(!stop.load(Ordering::Acquire));
        let mut waits = 0;
        let (items, stats) = foreground
            .ranked(&mut front, &HashSet::new(), &[], |stage, _, _| {
                if stage == "等待同窗评测" {
                    assert!(stop.load(Ordering::Acquire));
                    waits += 1;
                    release.send(()).unwrap();
                }
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            child.join().unwrap(),
            Err(FactorServiceError::Interrupted(_))
        ));
        assert_eq!((waits, stats.screened, stats.evaluated), (1, 0, 3));
        assert_eq!(items.len(), 2);
    });
    assert_eq!(front.full.evaluated_ids, [1, 2, 3]);
    assert_eq!(
        front.forecasts,
        [
            (ComputeKind::EvalSeeds, 3, 3),
            (ComputeKind::EvalSeeds, 0, 0)
        ]
    );
    assert_eq!(
        paused.worker.forecasts.last(),
        Some(&(ComputeKind::EvalSeeds, 0, 0))
    );
    assert!(paused.worker.full.evaluated_ids.is_empty());
}
