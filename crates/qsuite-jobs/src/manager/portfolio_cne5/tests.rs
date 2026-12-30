use super::*;
use crate::manager::backtest_report::tests::dummy_run;
use qsuite_worker_proto::{PortfolioCne5Output, ProtoError};

fn key(id: i64) -> Key {
    Key {
        study: 1,
        segment: 1,
        end: "2024-02-02".parse().unwrap(),
        manifest: "test".into(),
        benchmark: None,
        runs: vec![id],
    }
}

#[test]
fn cache_reuses_only_successful_visible_results_and_limits_inflight_reports() {
    let cache = Cache::default();
    let k = key(1);
    let task = cache.acquire(&k).unwrap();
    assert!(Arc::ptr_eq(&task, &cache.acquire(&k).unwrap()));
    task.set((Instant::now(), Err("missing".to_owned())))
        .unwrap();
    let retry = cache.acquire(&k).unwrap();
    assert!(!Arc::ptr_eq(&task, &retry));
    retry
        .set((Instant::now() - REPORT_TTL, Ok(Vec::new())))
        .unwrap();
    let fresh = cache.acquire(&k).unwrap();
    assert!(!Arc::ptr_eq(&retry, &fresh));
    for i in 2..=MAX_REPORTS {
        cache.acquire(&key(i as i64)).unwrap();
    }
    assert!(
        matches!(cache.acquire(&key(91)),Err(JobsError::Conflict(message)) if message.contains("繁忙"))
    );
    assert_eq!(cache.0.lock().unwrap().len(), MAX_REPORTS);
    fresh.set((Instant::now(), Ok(Vec::new()))).unwrap();
    assert!(Arc::ptr_eq(&fresh, &cache.acquire(&k).unwrap()));
    let changed = Key { segment: 2, ..k };
    assert!(!Arc::ptr_eq(&fresh, &cache.acquire(&changed).unwrap()));
}

#[test]
fn conflicting_benchmarks_require_an_explicit_override() {
    let a = dummy_run(3, Some(0), None);
    let mut b = dummy_run(4, Some(1), None);
    assert_eq!(
        benchmark(&[&a, &b], None).unwrap(),
        Some("000300.SH".parse().unwrap())
    );
    b.benchmark = None;
    assert!(benchmark(&[&a, &b], None).is_err());
    assert!(benchmark(&[&a, &b], Some("none")).unwrap().is_none());
    assert!(benchmark(&[&a], Some("600000.SH")).is_err());
}

struct Backend(usize);
impl KernelBackend for Backend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        _: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        let ComputeRequest::PortfolioCne5(req) = req else {
            panic!("unexpected request")
        };
        let part = self.0 % 2;
        assert_eq!(req.first_part, part * PARTS_PER_BATCH);
        assert_eq!(req.last_batch, part == 1);
        assert_eq!(req.prefix_size, part);
        assert_eq!(req.blobs.len(), part + 4);
        assert_eq!(req.chunks[0].1.bytes(&req.blobs).unwrap(), b"gzip");
        let mut a = Attribution::default();
        if req.run_id == 3 {
            a.execution = 0.02;
            a.portfolio_return = 0.02;
        }
        self.0 += 1;
        Ok(ComputeResponse::PortfolioAttributed(Box::new(
            PortfolioCne5Output {
                run_id: req.run_id,
                next_row: part,
                columns: 8,
                pending: if part == 0 { vec![1] } else { vec![] },
                days: if part == 0 {
                    vec![(req.unlocked_end, a)]
                } else {
                    vec![]
                },
            },
        )))
    }
}

#[test]
fn bounded_raw_chunks_carry_pending_bytes_and_average_phases() {
    let dir = tempfile::tempdir().unwrap();
    let hash = qsuite_storage::blobs::put_blob(dir.path(), b"gzip").unwrap();
    let hashes = vec![hash; PARTS_PER_BATCH + 1];
    let source = Source {
        key: &key(3),
        blobs: dir.path(),
        archive: &BTreeMap::from([(3, hashes.clone()), (4, hashes)]),
        curves: &BTreeMap::from([(3, vec![]), (4, vec![])]),
    };
    let a = dummy_run(3, Some(0), None);
    let b = dummy_run(4, Some(1), None);
    let mut backend = Backend(0);
    let output = source.compute(&[&a, &b], &mut backend).unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].1.execution.to_bits(), 0.01f64.to_bits());
    assert_eq!(backend.0, 4);
    let broken = Source {
        blobs: &dir.path().join("absent"),
        ..source
    };
    assert!(
        broken
            .compute(&[&a], &mut backend)
            .unwrap_err()
            .to_string()
            .contains("#3")
    );
}
