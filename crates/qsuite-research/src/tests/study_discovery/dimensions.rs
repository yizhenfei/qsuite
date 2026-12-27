use super::*;

struct Recording<'a> {
    inner: &'a mut dyn KernelBackend,
    store: &'a FactorService,
    batches: Vec<Vec<i64>>,
    tighten_on_reply: bool,
}

impl KernelBackend for Recording<'_> {
    fn execute_request(
        &mut self,
        request: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::ComputeFingerprints(batch) = &request {
            self.batches.push(batch.items.iter().map(|i| i.0).collect());
            let result = self.inner.execute_request(request, stop)?;
            if self.tighten_on_reply && self.batches.len() == 2 {
                tighten(self.store);
            }
            Ok(result)
        } else {
            self.inner.execute_request(request, stop)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Cache {
    Cold,
    Hot,
    Mixed,
    OldDimensions,
}

fn reopen(
    cache: Cache,
    switch: Option<Switch>,
) -> (
    Result<Option<StudyFactorSetDetail>, FactorServiceError>,
    i64,
) {
    let (f, mut data) = seeded();
    let store = &f.store;
    let set = create(
        store,
        json!({"name":"dimensions","spec":{
            "max_abs_rank_corr":0.95,"max_factors":2,"field_group_quotas":{"ohlcv":{"max":2}}
        }}),
    )
    .unwrap();
    let task = claim(store, &data, &set);
    let ids: Vec<_> = store
        .prepare_factor_set_build(task)
        .unwrap()
        .candidates
        .into_iter()
        .map(|c| c.factor_id)
        .collect();
    assert_eq!(sorted(ids.clone()), [1, 2, 3, 4]);
    let db = Connection::open(store.path()).unwrap();
    let hash: String = db
        .query_row(
            "SELECT fp_config_hash FROM factor_fingerprints LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let original = store.list_fingerprints(&hash, &ids).unwrap();
    assert_eq!(original.len(), 4);
    let stale = ids[3];
    if matches!(cache, Cache::Mixed | Cache::OldDimensions) {
        // A real, internally consistent compressed blob from a smaller universe.
        let row = original.iter().find(|r| r.factor_id == stale).unwrap();
        let width = row.security_count.checked_sub(1).unwrap();
        assert_ne!(width, 0);
        store
            .upsert_fingerprint(
                stale,
                &qsuite_factor_types::eval::FactorFingerprint {
                    fp_config_hash: row.fp_config_hash.clone(),
                    data_latest_date: row.data_latest_date,
                    start_date: row.start_date,
                    end_date: row.end_date,
                    universe: row.universe.clone(),
                    neutralize: row.neutralize,
                    sample_days: row.sample_days,
                    security_count: width,
                    coverage_ratio: 1.0,
                    data: vec![1; width * row.sample_days],
                },
            )
            .unwrap();
    }
    if cache == Cache::Cold {
        assert_eq!(
            db.execute("DELETE FROM factor_fingerprints", []).unwrap(),
            4
        );
    } else if cache == Cache::Mixed {
        assert_eq!(
            db.execute(
                "DELETE FROM factor_fingerprints WHERE factor_id=?",
                [ids[1]]
            )
            .unwrap(),
            1
        );
    }
    let reopened = FactorService::open_pool_default(store.path()).unwrap();
    let mut starts = 0;
    let (out, batches) =
        KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |inner| {
            let mut backend = Recording {
                inner,
                store: &reopened,
                batches: vec![],
                tighten_on_reply: switch == Some(Switch::BeforeArchive),
            };
            let result = reopened.execute_study_factor_set_build_with_backend(
                task,
                &mut backend,
                None,
                &mut |stage, done, _| {
                    if stage == "补齐截面指纹" && done == 0 {
                        starts += 1;
                        if switch == Some(Switch::BeforeDispatch) && starts == 2 {
                            tighten(&reopened);
                        }
                    }
                    Ok(())
                },
            );
            (result, backend.batches)
        });
    let mut expected = match cache {
        Cache::Cold => vec![ids.clone()],
        Cache::Hot => vec![],
        Cache::Mixed => vec![vec![ids[1]], vec![stale]],
        Cache::OldDimensions => vec![vec![ids[0]], vec![stale]],
    };
    assert_eq!(starts, expected.len(), "{cache:?} {out:?}");
    if switch == Some(Switch::BeforeDispatch) {
        expected.pop();
    }
    assert_eq!(batches, expected, "{cache:?}");
    let after = reopened.list_fingerprints(&hash, &ids).unwrap();
    assert_eq!(after.len(), 4);
    for (old, current) in original.iter().zip(&after) {
        assert_eq!(old.factor_id, current.factor_id);
        if switch.is_some() && current.factor_id == stale {
            assert_ne!(old.security_count, current.security_count);
        } else {
            assert_eq!(old.blob_sha256, current.blob_sha256);
            assert_eq!(old.security_count, current.security_count);
        }
    }
    (out, counts(&db).1)
}

#[test]
fn reopened_build_probes_only_when_needed_and_replaces_mismatched_dimensions() {
    let mut reference = None;
    for cache in [Cache::Cold, Cache::Hot, Cache::Mixed, Cache::OldDimensions] {
        let (out, stored) = reopen(cache, None);
        let published = out.unwrap().unwrap();
        assert!((1..=2).contains(&published.factor_ids.len()));
        assert!(published.quota_shortfalls.is_empty());
        assert_eq!(stored as usize, published.factor_ids.len());
        assert_eq!(
            reference.get_or_insert_with(|| published.factor_ids.clone()),
            &published.factor_ids
        );
    }
}

#[test]
fn tightening_stops_mismatched_dimension_dispatch_or_archive_after_probe() {
    for cache in [Cache::Mixed, Cache::OldDimensions] {
        for switch in [Switch::BeforeDispatch, Switch::BeforeArchive] {
            let (out, stored) = reopen(cache, Some(switch));
            assert!(matches!(
                out,
                Err(FactorServiceError::StudyBoundaryViolation(_))
            ));
            assert_eq!(stored, 0);
        }
    }
}
