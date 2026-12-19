use super::*;
use std::sync::Arc;

#[derive(Default)]
struct Trace {
    frames: Vec<(ScreenScope, usize, usize, bool)>,
    misses: usize,
    comparisons: u64,
}

struct Probe {
    kernel: ComputeKernel,
    evict: bool,
    trace: Trace,
}

fn kernel() -> ComputeKernel {
    ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(
            qsuite_store::DataStore::new("unused"),
        )),
        Arc::new(ComputePool::new(2)),
        Arc::new(DedupPanelCache::new(1024)),
    )
}

impl KernelBackend for Probe {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> ScreenResult<ComputeResponse> {
        let frame = MasterToWorker::Request {
            req_id: 1,
            manifest_id: None,
            estimated_core_secs: None,
            payload: req,
        }
        .encode()?;
        let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&frame)? else {
            panic!()
        };
        let ComputeRequest::CurateScreen(b) = &payload else {
            panic!()
        };
        let estimate = payload.estimated_units();
        self.trace.frames.push((
            b.scope,
            b.added_reps.len(),
            b.candidates.len(),
            b.include_intra_candidates,
        ));
        let result = self.kernel.execute(payload, stop)?;
        match &result {
            ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync) => {
                self.trace.misses += 1
            }
            ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                comparisons, ..
            }) => {
                assert_eq!(estimate, *comparisons as usize);
                self.trace.comparisons += comparisons;
            }
            _ => panic!(),
        }
        if self.evict {
            self.kernel = kernel();
        }
        Ok(result)
    }
}

fn fp(id: i64) -> FactorFingerprint {
    let d = "2024-12-31".parse().unwrap();
    let mut data = vec![0; 8];
    data[id as usize % 7] = 1;
    FactorFingerprint {
        fp_config_hash: "fp".into(),
        data_latest_date: d,
        start_date: d,
        end_date: d,
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::None,
        sample_days: 1,
        security_count: data.len(),
        coverage_ratio: 1.0,
        data,
    }
}

#[test]
fn multipart_screen_survives_eviction_and_keeps_warm_incremental_cache() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorStore::open_cli_default(dir.path().join("test.db"));
    let mut blobs = vec![];
    let candidates = (501..=694)
        .map(|factor_id| WireCurationRep {
            factor_id,
            fingerprint: WireFingerprint::attach(fp(factor_id), &mut blobs).unwrap(),
        })
        .collect::<Vec<_>>();
    let cap = SCREEN_BLOB_BUDGET / (60 * 5568) - candidates.len();
    assert_eq!(cap, 195);
    let stop = AtomicBool::new(false);
    let mut screen = Screen {
        store: &store,
        hash: "fp",
        candidates: &candidates,
        blobs: &blobs,
        representative_budget: cap * 8,
        threshold: 0.54,
        fp: FingerprintConfig {
            sample_days: 1,
            coarse_margin: 0.,
            low_coverage_fallback: 0.,
        },
        stop: &stop,
    };
    let mut lib = RepLibrary::default();
    lib.plan_nodes.push(ScreenShardNode {
        worker_id: 0,
        memory_limit_mb: 1024,
    });
    lib.shards.push(Shard::default());
    for id in 1..=198 {
        lib.add(id, fp(id));
    }
    let mut probe = Probe {
        kernel: kernel(),
        evict: true,
        trace: Trace::default(),
    };
    let bits = |rows: Matches| {
        rows.into_iter()
            .map(|hits| {
                hits.into_iter()
                    .map(|h| (h.id, h.approx_abs_corr.to_bits()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let cold = bits(lib.run(&mut probe, &screen, 1).unwrap());
    assert_eq!(
        probe.trace.frames,
        [
            (ScreenScope::Frame, 195, 194, true),
            (ScreenScope::Frame, 3, 194, false)
        ]
    );
    assert_eq!(probe.trace.comparisons, 57133);
    assert!(cold.iter().all(|r| !r.is_empty()));
    probe.trace = Trace::default();
    probe.evict = false;
    assert_eq!(bits(lib.run(&mut probe, &screen, 1).unwrap()), cold);
    assert_eq!(probe.trace.misses, 1);
    assert_eq!(probe.trace.comparisons, 57133);
    probe.trace = Trace::default();
    assert_eq!(bits(lib.run(&mut probe, &screen, 1).unwrap()), cold);
    assert_eq!(probe.trace.frames, [(ScreenScope::Bucket, 0, 194, true)]);
    assert_eq!(probe.trace.comparisons, 57133);
    lib.remove(1);
    lib.add(199, fp(199));
    probe.trace = Trace::default();
    let delta = bits(lib.run(&mut probe, &screen, 1).unwrap());
    assert_eq!(probe.trace.frames, [(ScreenScope::Bucket, 1, 194, true)]);
    assert_ne!(delta, cold);
    probe.kernel = kernel();
    screen.representative_budget = SCREEN_BLOB_BUDGET / 2;
    assert_eq!(bits(lib.run(&mut probe, &screen, 1).unwrap()), delta);
    lib.add(1, fp(1));
    lib.remove(199);
    assert_eq!(bits(lib.run(&mut probe, &screen, 1).unwrap()), cold);
    screen.representative_budget = cap * 8;
    for id in 200..400 {
        lib.add(id, fp(id));
    }
    probe.trace = Trace::default();
    probe.evict = true;
    let oversized_delta = bits(lib.run(&mut probe, &screen, 1).unwrap());
    assert_eq!(
        probe.trace.frames,
        [
            (ScreenScope::Frame, 195, 194, true),
            (ScreenScope::Frame, 195, 194, false),
            (ScreenScope::Frame, 8, 194, false),
        ]
    );
    assert_eq!(probe.trace.comparisons, 398 * 194 + 194 * 193 / 2);
    screen.representative_budget = SCREEN_BLOB_BUDGET / 2;
    assert_eq!(
        bits(lib.run(&mut probe, &screen, 1).unwrap()),
        oversized_delta
    );
}
