use super::*;

struct Frames {
    chunks: Vec<LogicalScreenChunk>,
    error: Option<ProtoError>,
    supply: Vec<(usize, usize)>,
}

impl KernelBackend for Frames {
    fn execute_request(
        &mut self,
        _: ComputeRequest,
        _: &AtomicBool,
    ) -> std::result::Result<ComputeResponse, ProtoError> {
        panic!("GP screening must use the logical shard stream")
    }

    fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
        assert_eq!(kind, ComputeKind::CurateScreen);
        self.supply.push((units, parallelism));
    }

    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        _: &dyn ScreenShardProvider,
        _: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> std::result::Result<(), ProtoError> {
        assert_eq!(req.domain, "gp-evolution:13");
        assert_eq!(req.fp_config_hash, "train");
        assert_eq!(req.expected_dims, Some((3, 1)));
        assert!(!req.signed && !req.include_intra_candidates);
        assert!(
            req.shards
                .iter()
                .all(|s| s.probe_base_revision == Some(s.target_revision))
        );
        if let Some(error) = self.error.take() {
            return Err(error);
        }
        for chunk in self.chunks.drain(..) {
            assert_eq!(on_chunk(chunk)?, StreamDecision::Continue);
        }
        Ok(())
    }
}

fn run(
    inventory: &StoredScreen<'_>,
    chunks: Vec<LogicalScreenChunk>,
    error: Option<ProtoError>,
) -> Result<BTreeMap<usize, f64>> {
    let mut backend = Frames {
        chunks,
        error,
        supply: Vec::new(),
    };
    let date = "2024-01-02".parse().unwrap();
    let mut blobs = Vec::new();
    let fingerprint = WireFingerprint::attach(
        FactorFingerprint {
            fp_config_hash: "train".parse().unwrap(),
            data_latest_date: date,
            start_date: date,
            end_date: date,
            universe: "all-stock".into(),
            neutralize: NeutralizeMode::None,
            sample_days: 1,
            security_count: 3,
            coverage_ratio: 1.0,
            data: vec![-1, 1, 0],
        },
        &mut blobs,
    )
    .unwrap();
    let candidates = [-8, -2]
        .into_iter()
        .map(|factor_id| WireCurationRep {
            factor_id,
            fingerprint: fingerprint.clone(),
        })
        .collect();
    let result = screen(
        &mut backend,
        inventory,
        candidates,
        blobs,
        0.5,
        &default_fp_config(),
        13,
        &AtomicBool::new(false),
        true,
    );
    assert_eq!(backend.supply, [(6, 2), (0, 0)]);
    result.map(|outcome| match outcome {
        Outcome::Complete(scores) => scores,
        Outcome::Unreadable(id) => panic!("unexpected unreadable fingerprint #{id}"),
    })
}

fn inventory(store: &FactorService) -> StoredScreen<'_> {
    let meta = ContextMeta {
        warmup_days: 0,
        fp_config_hash: "train".into(),
        panel_scope: "gp".into(),
        expected_dims: (3, 1),
    };
    let shas = [1, 2, 1 + DEFAULT_SCREEN_SHARDS as i64]
        .into_iter()
        .map(|id| (id, format!("{id:064x}")))
        .collect();
    StoredScreen::new(store, &meta, shas)
}

fn frames(inventory: &StoredScreen<'_>) -> Vec<LogicalScreenChunk> {
    let shards = inventory.shards(true);
    let chunk = |shard: &LogicalScreenShard, start, matches: Vec<Vec<CoarseMatchWire>>| {
        LogicalScreenChunk {
            shard_id: shard.shard_id,
            target_revision: shard.target_revision,
            candidate_range: start..start + matches.len(),
            comparisons: matches.len() as u64,
            matches,
        }
    };
    let hit = |id, corr: f64| {
        vec![CoarseMatchWire {
            id,
            approx_abs_corr: corr.abs(),
            approx_corr: corr,
        }]
    };
    vec![
        chunk(&shards[1], 1, vec![vec![]]),
        chunk(&shards[0], 0, vec![hit(1, 0.60), vec![]]),
        chunk(&shards[1], 0, vec![hit(2, -0.80)]),
        chunk(
            &shards[0],
            0,
            vec![hit(1 + DEFAULT_SCREEN_SHARDS as i64, 0.70), vec![]],
        ),
    ]
}

#[test]
fn combine_shard_and_candidate_frames_once_per_sparse_key() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let inventory = inventory(&store);
    let scores = run(&inventory, frames(&inventory), None).unwrap();
    assert_eq!(scores, BTreeMap::from([(7, 0.80), (1, 0.0)]));
    assert!(matches!(
        run(&inventory, vec![], Some(ProtoError::Cancelled)),
        Err(FactorServiceError::Interrupted(_))
    ));
    assert!(matches!(
        run(&inventory, vec![], Some(ProtoError::MarketLockTimeout(3))),
        Err(FactorServiceError::MarketLockTimeout(_))
    ));
}

#[test]
fn reject_missing_or_inconsistent_comparisons_even_without_hits() {
    let dir = tempfile::tempdir().unwrap();
    let store = FactorService::open_pool_default(dir.path().join("factors.db")).unwrap();
    let inventory = inventory(&store);
    for (drop_count, affected) in [(1, 1), (4, 2)] {
        let mut chunks = frames(&inventory);
        chunks.drain(..drop_count);
        let error = run(&inventory, chunks, None).unwrap_err();
        assert!(
            error
                .to_string()
                .contains(&format!("{affected} of 2 candidates"))
        );
    }
    let mutations: [fn(&mut LogicalScreenChunk); 8] = [
        |c| c.shard_id = u32::MAX,
        |c| c.target_revision = 0,
        |c| c.comparisons = 1,
        |c| c.comparisons = 6,
        |c| c.matches[0] = vec![c.matches[0][0].clone(); 2],
        |c| c.matches[0][0].id = 2,
        |c| c.matches[0][0].approx_abs_corr = f64::NAN,
        |c| c.matches[0][0].approx_corr = f64::INFINITY,
    ];
    for mutate in mutations {
        let mut chunks = frames(&inventory);
        mutate(&mut chunks[1]);
        assert!(run(&inventory, chunks, None).is_err());
    }
}
