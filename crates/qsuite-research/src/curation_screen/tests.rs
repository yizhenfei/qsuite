use super::*;
use std::sync::Arc;

#[derive(Default)]
struct Trace {
    frames: Vec<(ScreenScope, usize, usize, bool, u64, u64)>,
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
            b.base_revision,
            b.new_revision,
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
        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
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

fn compressed_fp(id: i64) -> qsuite_factor_types::eval::CompressedFingerprint {
    let mut blobs = Vec::new();
    let wire = WireFingerprint::attach(fp(id), &mut blobs).unwrap();
    wire.to_compressed(&blobs).unwrap()
}

#[test]
fn logical_shard_delta_journal_computes_exact_net_transitions() {
    let mut lib = RepLibrary::with_logical_shards(1);
    for id in [1, 2, 3] {
        lib.add(id, compressed_fp(id));
    }
    let rev1 = compute_shard_revision(
        "fp",
        0,
        1,
        lib.active_ids.iter().copied(),
        &lib.fingerprints,
    );
    lib.shards[0].record_commit(rev1);
    assert!(!lib.needs_flush());

    lib.remove(2);
    lib.add(4, compressed_fp(4));
    let rev2 = compute_shard_revision(
        "fp",
        0,
        1,
        lib.active_ids.iter().copied(),
        &lib.fingerprints,
    );
    lib.shards[0].record_commit(rev2);

    // Add 5, remove 4, re-add 2 -> net delta from rev1 should be +5, +2? No: rev1 had {1,2,3}, now {1,3,5} => +5, -2.
    lib.add(5, compressed_fp(5));
    lib.remove(4);
    lib.add(2, compressed_fp(2));
    lib.remove(2);
    let delta = lib.shards[0].delta_from(rev1).unwrap();
    assert_eq!(delta.base_revision, rev1);
    assert_eq!(delta.added_ids, vec![5]);
    assert_eq!(delta.removed_ids, vec![2]);
    assert!(lib.shards[0].delta_from(0).is_none());
}

#[test]
fn logical_screen_stream_supports_warm_hits_eviction_and_delta_updates() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("test.db")).unwrap();
    let mut blobs = vec![];
    let candidates = (501..=516)
        .map(|factor_id| WireCurationRep {
            factor_id,
            fingerprint: WireFingerprint::attach(fp(factor_id), &mut blobs).unwrap(),
        })
        .collect::<Vec<_>>();
    let fp_cfg = FingerprintConfig {
        sample_days: 1,
        coarse_margin: 0.,
        low_coverage_fallback: 0.,
    };
    let mut lib = RepLibrary::with_logical_shards(2);
    for id in 1..=64 {
        lib.add(id, compressed_fp(id));
    }
    let bits = |rows: Matches| {
        rows.into_iter()
            .map(|hits| {
                hits.into_iter()
                    .map(|h| (h.id, h.approx_abs_corr.to_bits()))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>()
    };
    let mut probe = Probe {
        kernel: kernel(),
        evict: false,
        trace: Trace::default(),
    };
    let first = bits(
        lib.screen(
            &store,
            &mut probe,
            "curation",
            "fp",
            &candidates,
            &blobs,
            0.54,
            false,
            fp_cfg.clone(),
            None,
        )
        .unwrap(),
    );
    assert_eq!(probe.trace.misses, 0);
    assert!(!lib.needs_flush());
    assert!(first.iter().all(|r| !r.is_empty()));

    // Second wave with unchanged membership hits warm buckets with zero rep uploads.
    probe.trace = Trace::default();
    let warm = bits(
        lib.screen(
            &store,
            &mut probe,
            "curation",
            "fp",
            &candidates,
            &blobs,
            0.54,
            false,
            fp_cfg.clone(),
            None,
        )
        .unwrap(),
    );
    assert_eq!(warm, first);
    assert_eq!(probe.trace.misses, 0);
    assert!(
        probe
            .trace
            .frames
            .iter()
            .all(|(scope, added, _, _, _, _)| *scope == ScreenScope::Bucket && *added == 0)
    );

    // Evicting the worker kernel forces NeedsFullSync rebuild, matching bit-for-bit.
    probe.kernel = kernel();
    probe.trace = Trace::default();
    let rebuilt = bits(
        lib.screen(
            &store,
            &mut probe,
            "curation",
            "fp",
            &candidates,
            &blobs,
            0.54,
            false,
            fp_cfg.clone(),
            None,
        )
        .unwrap(),
    );
    assert_eq!(rebuilt, first);
    assert_eq!(probe.trace.misses, 2);

    // Passthrough Frame with new_revision == 0 must not overwrite cached bucket revision.
    let mut passthrough_blobs = Vec::new();
    let passthrough_cand = vec![WireCurationRep {
        factor_id: 900,
        fingerprint: WireFingerprint::attach(fp(900), &mut passthrough_blobs).unwrap(),
    }];
    let passthrough = CurateScreenBatch {
        signed: false,
        bucket_key: Some(screen_bucket_key("curation", "fp", 0, 2)),
        include_intra_candidates: false,
        scope: ScreenScope::Frame,
        fp_config_hash: "fp".into(),
        threshold: 0.54,
        fp: fp_cfg.clone(),
        base_revision: 0,
        new_revision: 0,
        representative_count: 1,
        added_reps: vec![],
        removed_rep_ids: vec![],
        candidates: passthrough_cand,
        blobs: passthrough_blobs,
    };
    probe
        .kernel
        .execute(
            ComputeRequest::CurateScreen(passthrough),
            &AtomicBool::new(false),
        )
        .unwrap();
    probe.trace = Trace::default();
    let after_passthrough = bits(
        lib.screen(
            &store,
            &mut probe,
            "curation",
            "fp",
            &candidates,
            &blobs,
            0.54,
            false,
            fp_cfg,
            None,
        )
        .unwrap(),
    );
    assert_eq!(after_passthrough, first);
    assert_eq!(probe.trace.misses, 0);
}
