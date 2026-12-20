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
        dedup_cache_budget_bytes: 256 * 1024 * 1024,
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

#[test]
fn screen_passes_respects_dedup_cache_budget_and_avoids_eviction_thrashing() {
    struct BudgetProbe {
        kernel: ComputeKernel,
        node: ScreenShardNode,
        misses: usize,
        min_retained_entries: usize,
        max_used_mb: u64,
        bucket_scopes: usize,
        frame_scopes: usize,
    }
    impl KernelBackend for BudgetProbe {
        fn screen_nodes(&mut self, _: &AtomicBool) -> ScreenResult<Vec<ScreenShardNode>> {
            Ok(vec![self.node])
        }
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> ScreenResult<ComputeResponse> {
            let ComputeRequest::CurateScreen(b) = &req else {
                panic!("expected CurateScreen")
            };
            match b.scope {
                ScreenScope::Bucket => self.bucket_scopes += 1,
                ScreenScope::Frame => self.frame_scopes += 1,
            }
            let out = self.kernel.execute(req, stop)?;
            if matches!(
                out,
                ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
            ) {
                self.misses += 1;
            }
            // Invoke real rebalance_caches via telemetry(), just like qworker after every response.
            let t = self.kernel.telemetry();
            self.min_retained_entries = self.min_retained_entries.min(t.dedup_cache_entries);
            self.max_used_mb = self.max_used_mb.max(t.dedup_cache_used_mb);
            Ok(out)
        }
    }

    let make_fp = |id: i64| -> FactorFingerprint {
        let d = "2024-12-31".parse().unwrap();
        let mut data = vec![0i8; 300 * 64];
        for day in 0..64 {
            data[day * 300 + (id as usize % 293)] = 1;
            data[day * 300 + ((id as usize * 7 + day) % 293)] = -1;
        }
        FactorFingerprint {
            fp_config_hash: "fp".into(),
            data_latest_date: d,
            start_date: d,
            end_date: d,
            universe: "all-stock".into(),
            neutralize: NeutralizeMode::None,
            sample_days: 64,
            security_count: 300,
            coverage_ratio: 1.0,
            data,
        }
    };
    let make_kernel = |dedup_bytes: usize| {
        ComputeKernel::new(
            Arc::new(qsuite_data_engine::SharedDataEngine::new(
                qsuite_store::DataStore::new("unused"),
            )),
            Arc::new(ComputePool::new(2)),
            Arc::new(DedupPanelCache::new(dedup_bytes)),
        )
    };
    let fp_cfg = FingerprintConfig {
        sample_days: 64,
        coarse_margin: 0.0,
        low_coverage_fallback: 0.0,
    };
    let dir = tempfile::tempdir().unwrap();
    let store = FactorStore::open_cli_default(dir.path().join("test.db"));
    let mut blobs = vec![];
    let candidates = (501..=516)
        .map(|factor_id| WireCurationRep {
            factor_id,
            fingerprint: WireFingerprint::attach(make_fp(factor_id), &mut blobs).unwrap(),
        })
        .collect::<Vec<_>>();
    let bits = |rows: Matches| {
        rows.into_iter()
            .map(|hits| {
                hits.into_iter()
                    .map(|h| (h.id, h.approx_abs_corr.to_bits()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };

    // Control group: 32 MiB dedup cache keeps all 256 reps (~4.9 MiB) in 1 warm bucket.
    let mut control_lib = RepLibrary::default();
    for id in 1..=256 {
        control_lib.add(id, make_fp(id));
    }
    let mut control = BudgetProbe {
        kernel: make_kernel(32 * 1024 * 1024),
        node: ScreenShardNode {
            worker_id: 1,
            memory_limit_mb: 512,
            dedup_cache_budget_bytes: 32 * 1024 * 1024,
        },
        misses: 0,
        min_retained_entries: usize::MAX,
        max_used_mb: 0,
        bucket_scopes: 0,
        frame_scopes: 0,
    };
    let expected = bits(
        control_lib
            .screen(
                &store,
                &mut control,
                "fp",
                &candidates,
                &blobs,
                0.5,
                fp_cfg.clone(),
                None,
            )
            .unwrap(),
    );
    assert_eq!(control_lib.shards.len(), 1);
    assert_eq!(control.misses, 0);
    // Second wave with same node under mild pressure (still fits in 1 pass) must stay warm.
    control.node.dedup_cache_budget_bytes = 16 * 1024 * 1024;
    let second = bits(
        control_lib
            .screen(
                &store,
                &mut control,
                "fp",
                &candidates,
                &blobs,
                0.5,
                fp_cfg.clone(),
                None,
            )
            .unwrap(),
    );
    assert_eq!(second, expected);
    assert_eq!(control.misses, 0);
    assert_eq!(control.bucket_scopes, 1);

    // Trigger group (#52): memory_limit_mb = 512, dedup_panel_cache_mb = 1 (~1 MiB < 4.9 MiB).
    let mut tight_lib = RepLibrary::default();
    for id in 1..=256 {
        tight_lib.add(id, make_fp(id));
    }
    let mut tight = BudgetProbe {
        kernel: make_kernel(1024 * 1024),
        node: ScreenShardNode {
            worker_id: 1,
            memory_limit_mb: 512,
            dedup_cache_budget_bytes: 1024 * 1024,
        },
        misses: 0,
        min_retained_entries: usize::MAX,
        max_used_mb: 0,
        bucket_scopes: 0,
        frame_scopes: 0,
    };
    for _ in 0..2 {
        let got = bits(
            tight_lib
                .screen(
                    &store,
                    &mut tight,
                    "fp",
                    &candidates,
                    &blobs,
                    0.5,
                    fp_cfg.clone(),
                    None,
                )
                .unwrap(),
        );
        assert_eq!(got, expected);
    }
    assert!(tight_lib.shards.len() > 1);
    assert_eq!(tight.misses, 0);
    assert_eq!(tight.bucket_scopes, 0);
    assert!(tight.min_retained_entries > 0);
    assert!(tight.max_used_mb <= 1);

    // Zero dedup cache budget (dedup_panel_cache_mb = 0): stateless base=0 with zero misses.
    let mut zero_lib = RepLibrary::default();
    for id in 1..=16 {
        zero_lib.add(id, make_fp(id));
    }
    let mut zero = BudgetProbe {
        kernel: make_kernel(0),
        node: ScreenShardNode {
            worker_id: 1,
            memory_limit_mb: 512,
            dedup_cache_budget_bytes: 0,
        },
        misses: 0,
        min_retained_entries: usize::MAX,
        max_used_mb: 0,
        bucket_scopes: 0,
        frame_scopes: 0,
    };
    for _ in 0..2 {
        zero_lib
            .screen(
                &store,
                &mut zero,
                "fp",
                &candidates,
                &blobs,
                0.5,
                fp_cfg.clone(),
                None,
            )
            .unwrap();
    }
    assert_eq!(zero_lib.shards.len(), 1);
    assert_eq!(zero.misses, 0);
    assert_eq!(zero.bucket_scopes, 0);
    assert!(!zero_lib.needs_flush());
}
