use super::*;

mod adaptive;
mod autoscaler_demand;
mod autoscaler_fast_forward;
mod autoscaler_loopback;
mod autoscaler_precision;
mod cancel_pending;
mod cne5_screen;
mod combine_demand;
mod factor_cne5;
mod forecast_scope;
mod gru_occupancy;
mod model_fingerprints;
mod observation_tests;
mod prefetch;
mod prefetch_yield;
mod rolling_forecast;
mod rolling_prefetch;
mod study_dispatch;
mod timeout_retry;

fn exact_sample(replace: bool) -> ExactDedupBatch {
    ExactDedupBatch {
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        warmup_days: 4,
        fp: Default::default(),
        panel_scope: "scope".into(),
        dedup_gate: DedupGateConfig {
            allow_replace: replace,
            ..Default::default()
        },
        candidates: [
            (40, vec![8, 7, 6, 5]),
            (11, vec![]),
            (73, vec![7]),
            (15, vec![]),
        ]
        .into_iter()
        .map(|(pos, ids)| DedupCandidateSpec {
            candidate_pos: pos,
            historical_suspect_ids: ids,
            expr_toml: pos.to_string(),
            expr_hash: format!("h{pos}"),
        })
        .collect(),
        historical_factors: (5..=8).map(|id| (id, id.to_string())).collect(),
        intra_round_pairs: vec![(40, 11), (11, 73), (40, 11), (73, 40)],
    }
}

fn exact_reply(b: &ExactDedupBatch) -> ComputeResponse {
    let mut out = ExactDedupOutput::default();
    for c in &b.candidates {
        let mut hits = vec![];
        for &id in &c.historical_suspect_ids {
            assert!(b.historical_factors.iter().any(|i| i.0 == id));
            out.dedup.history_pairs += 1;
            hits.push((id, 0.9));
            if !b.dedup_gate.allow_replace {
                break;
            }
            out.replacement_portfolios.insert(id, (Some(0.5), None));
        }
        out.historical_conflicts_by_pos
            .insert(c.candidate_pos, hits);
    }
    for &(a, z) in &b.intra_round_pairs {
        assert!(
            [a, z]
                .iter()
                .all(|pos| out.historical_conflicts_by_pos.contains_key(pos))
        );
        out.intra_round_corrs.push((a, z, 0.73));
    }
    ComputeResponse::DedupCompleted(out)
}

#[test]
fn exact_dedup_every_split_preserves_priority_endpoints_and_replacements() {
    for replace in [true, false] {
        let sample = exact_sample(replace);
        let input = Input::new(ComputeRequest::ExactDedup(sample.clone()), None).unwrap();
        let ComputeResponse::DedupCompleted(expected) = exact_reply(&sample) else {
            unreachable!()
        };
        for width in 1..=input.len() {
            let mut results = vec![];
            let mut start = 0;
            while start < input.len() {
                let end = input.end(start, width).unwrap();
                assert!(end > start && end <= input.len());
                let ComputeRequest::ExactDedup(part) = input.slice(start..end) else {
                    panic!()
                };
                let output = exact_reply(&part);
                input.validate(start..end, &output).unwrap();
                results.push(output);
                start = end;
            }
            let ComputeResponse::DedupCompleted(actual) = input.merge(results).unwrap() else {
                panic!()
            };
            assert_eq!(
                actual.historical_conflicts_by_pos,
                expected.historical_conflicts_by_pos
            );
            assert_eq!(actual.intra_round_corrs, expected.intra_round_corrs);
            assert_eq!(
                actual.replacement_portfolios,
                expected.replacement_portfolios
            );
        }
        let mut bad = sample;
        bad.intra_round_pairs.push((11, 99));
        assert!(Input::new(ComputeRequest::ExactDedup(bad), None).is_err());
    }
}

#[tokio::test]
async fn exact_dedup_fans_out_with_reversed_replies_even_when_scale_down_is_pending() {
    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut receivers = Vec::new();
    for id in 2..6 {
        receivers.push((id, attach(&c, id)));
    }
    c.concentrate(HashSet::from([3, 4, 5]));
    let mut backend = backend(&c);
    let sample = exact_sample(false);
    let serve = async {
        let mut replies = Vec::new();
        for (id, rx) in &mut receivers {
            let Some((_, WsMessage::Binary(bytes))) = rx.recv().await else {
                panic!()
            };
            let MasterToWorker::Request {
                req_id,
                payload: ComputeRequest::ExactDedup(part),
                ..
            } = MasterToWorker::decode(&bytes).unwrap()
            else {
                panic!()
            };
            replies.push((*id, req_id, exact_reply(&part)));
        }
        assert_eq!(replies.len(), 4);
        for (id, req_id, out) in replies.into_iter().rev() {
            let p = c
                .nodes
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .pending
                .remove(&req_id)
                .unwrap();
            p.reply.send((Ok(out), Default::default())).unwrap();
            c.changed();
        }
    };
    let (out, ()) = timeout(Duration::from_secs(3), async {
        tokio::join!(
            backend.compute(ComputeRequest::ExactDedup(sample.clone()), None),
            serve
        )
    })
    .await
    .unwrap();
    let ComputeResponse::DedupCompleted(actual) = out.unwrap() else {
        panic!()
    };
    assert_eq!(actual.historical_conflicts_by_pos[&40], [(8, 0.9)]);
    assert_eq!(
        actual
            .intra_round_corrs
            .iter()
            .map(|&(a, z, _)| (a, z))
            .collect::<Vec<_>>(),
        sample.intra_round_pairs
    );
    assert_eq!(actual.historical_conflicts_by_pos.len(), 4);
}

fn screen_batch_with_blobs(blobs: Vec<u8>) -> CurateScreenBatch {
    CurateScreenBatch {
        bucket_key: None,
        include_intra_candidates: true,
        scope: ScreenScope::Bucket,
        fp_config_hash: "fp".into(),
        threshold: 0.75,
        signed: false,
        fp: Default::default(),
        base_revision: 0,
        new_revision: 1,
        representative_count: 0,
        added_reps: vec![],
        removed_rep_ids: vec![],
        candidates: vec![],
        blobs,
    }
}

#[test]
fn screen_fingerprint_attachments_are_accounted_once() {
    let n = 1024 * 1024;
    let b = screen_batch_with_blobs(vec![255; n]);
    assert!(serde_json::to_value(&b).unwrap().get("blobs").is_none());
    let input = Input::new(ComputeRequest::CurateScreen(b), None).unwrap();
    assert!((n..n + 1024).contains(&input.bytes));
    let frame = MasterToWorker::Request {
        req_id: 1,
        manifest_id: None,
        estimated_core_secs: None,
        payload: input.payload,
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request {
        payload: ComputeRequest::CurateScreen(b),
        ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!()
    };
    assert_eq!(b.blobs, vec![255; n]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_stream_overlaps_two_waves_and_commits_in_input_order() {
    let (_d, c) = cluster();
    let mut remote = attach(&c, 1);
    let mut backend = backend(&c);
    let work = tokio::task::spawn_blocking(move || {
        let mut next = vec![23, 17].into_iter();
        let mut applied = Vec::new();
        backend
            .execute_exact_stream(&AtomicBool::new(false), &mut |_, reply| {
                if let Some(out) = reply {
                    applied.extend(out.historical_conflicts_by_pos.into_keys());
                }
                Ok(next.next().map(|pos| {
                    let mut b = exact_sample(false);
                    b.candidates.truncate(1);
                    b.candidates[0].candidate_pos = pos;
                    b.candidates[0].historical_suspect_ids.truncate(1);
                    b.intra_round_pairs.clear();
                    b
                }))
            })
            .unwrap();
        applied
    });
    let mut pending = Vec::new();
    for _ in 0..2 {
        let Some((_, WsMessage::Binary(bytes))) = timeout(Duration::from_secs(4), remote.recv())
            .await
            .unwrap()
        else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::ExactDedup(b),
            ..
        } = MasterToWorker::decode(&bytes).unwrap()
        else {
            panic!()
        };
        pending.push((b.candidates[0].candidate_pos, req_id, exact_reply(&b)));
    }
    pending.sort_by_key(|p| p.0);
    for (_, req_id, out) in pending {
        let p = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&req_id)
            .unwrap();
        p.reply.send((Ok(out), Default::default())).unwrap();
        c.changed();
    }
    assert_eq!(work.await.unwrap(), [23, 17]);
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
}

#[tokio::test]
async fn binary_fingerprints_preserve_bytes_and_offsets_across_nodes() {
    let (_d, c) = cluster();
    let mut local = attach(&c, 1);
    let mut remote = attach(&c, 2);
    let mut backend = backend(&c);
    let req = ComputeRequest::ComputeFingerprints(ComputeFingerprintsBatch {
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        fp: Default::default(),
        warmup_days: 0,
        items: (0..7).map(|id| (id, format!("factor{id}"))).collect(),
    });
    let serve = async {
        for (id, rx) in [(2, &mut remote), (1, &mut local)] {
            let Some((_, WsMessage::Binary(data))) =
                timeout(Duration::from_secs(2), rx.recv()).await.unwrap()
            else {
                panic!()
            };
            let MasterToWorker::Request {
                req_id,
                payload: ComputeRequest::ComputeFingerprints(b),
                ..
            } = MasterToWorker::decode(&data).unwrap()
            else {
                panic!()
            };
            let mut blobs = vec![];
            let fingerprints = b
                .items
                .into_iter()
                .map(|(factor, _)| {
                    let wire = WireFingerprint::attach(
                        qsuite_factor_types::eval::FactorFingerprint {
                            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp")
                                .unwrap(),
                            data_latest_date: "2025-01-02".parse().unwrap(),
                            start_date: "2025-01-02".parse().unwrap(),
                            end_date: "2025-01-02".parse().unwrap(),
                            universe: "all-stock".into(),
                            neutralize: qsuite_eval::NeutralizeMode::None,
                            sample_days: 1,
                            security_count: 2,
                            coverage_ratio: 1.,
                            data: vec![factor as i8, (255 - factor) as i8],
                        },
                        &mut blobs,
                    )
                    .unwrap();
                    (factor, wire)
                })
                .collect();
            let response = ComputeResponse::FingerprintsComputed(ComputeFingerprintsOutput {
                meta: ContextMeta {
                    warmup_days: 0,
                    panel_scope: "scope".into(),
                    fp_config_hash: "fp".into(),
                    expected_dims: (2, 1),
                },
                fingerprints,
                perf: Default::default(),
                blobs,
            });
            let pending = c
                .nodes
                .lock()
                .unwrap()
                .get_mut(&id)
                .unwrap()
                .pending
                .remove(&req_id)
                .unwrap();
            pending
                .reply
                .send((Ok(response), Default::default()))
                .unwrap();
        }
    };
    let (out, ()) = tokio::join!(backend.compute(req, None), serve);
    let ComputeResponse::FingerprintsComputed(o) = out.unwrap() else {
        panic!()
    };
    let mut expected_offset = 0u32;
    for (i, (id, fp)) in o.fingerprints.iter().enumerate() {
        assert_eq!((*id, fp.data.offset), (i as i64, expected_offset));
        let unpacked = fp.clone().unpack(&o.blobs).unwrap();
        assert_eq!(unpacked.data, &[i as i8, -(i as i8) - 1]);
        expected_offset += fp.data.len;
    }
    assert_eq!(o.blobs.len(), expected_offset as usize);
}

#[tokio::test]
async fn timeout_cancels_and_reserves_until_late_response() {
    let (_d, c) = cluster();
    let mut local = attach(&c, 1);
    let mut large = attach(&c, 2);
    let mut backend = backend(&c);
    backend.expire_first_attempt();
    let serve = async {
        let (stale, items) = request(&mut local).await;
        let Some((_, WsMessage::Binary(cancel))) =
            timeout(Duration::from_secs(2), local.recv()).await.unwrap()
        else {
            panic!()
        };
        assert!(
            matches!(MasterToWorker::decode(&cancel).unwrap(),MasterToWorker::Cancel{req_id} if req_id==stale)
        );
        let (current, range) = request(&mut large).await;
        assert_ne!(current, stale);
        assert_eq!(range, items);
        assert_eq!(c.demand_snapshot().available_threads, 3);
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&stale)
            .unwrap();
        assert!(
            pending
                .reply
                .send((Ok(ComputeResponse::RoundFinalized), Default::default()))
                .is_err()
        );
        assert_eq!(c.demand_snapshot().available_threads, 4);
        reply(&c, 2, current, &range, None);
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(1), None), serve);
    assert!(matches!(result, Ok(ComputeResponse::SeedsEvaluated(_))));
    assert_eq!(
        c.scheduler.lock().unwrap().costs["EvalSeeds"].sample_count,
        1
    );
}

#[tokio::test]
async fn typed_errors_and_lightgbm_filter() {
    let (_d, c) = cluster();
    let mut local = attach(&c, 1);
    let mut backend = backend(&c);
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .hello
        .capabilities = WorkerCapabilities::new(false);
    let start = "2025-01-01".parse().unwrap();
    let req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: None,
        eval_template: qsuite_eval::EvalConfig::new(start),
        combine_config: Default::default(),
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    });
    assert!(matches!(
        backend.compute(req, None).await,
        Err(ProtoError::CapabilityUnavailable(_))
    ));
    assert!(local.is_empty());
    let serve = async {
        let mut last = None;
        for err in [
            ProtoError::ManifestMismatch("version".into()),
            ProtoError::Storage("retry".into()),
            ProtoError::Config("invalid".into()),
        ] {
            let (req, range) = request(&mut local).await;
            assert_ne!(last, Some(req));
            last = Some(req);
            assert_eq!(range, [0, 1]);
            reply(&c, 1, req, &range, Some(err));
        }
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(2), None), serve);
    assert!(matches!(result, Err(ProtoError::Config(_))));
    assert!(local.is_empty());
    assert!(c.scheduler.lock().unwrap().costs.is_empty());
}
use qsuite_storage::{PathSource, StorageLayout};

fn seeds(len: usize) -> ComputeRequest {
    ComputeRequest::EvalSeeds(EvalSeedBatch {
        omit_series: false,
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        warmup_days: 0,
        fp: Default::default(),
        items: (0..len)
            .map(|i| EvalSeedItem {
                factor_id: i as i64,
                expr_toml: format!("expr{i}"),
                need_eval: false,
                need_fingerprint: false,
            })
            .collect(),
    })
}
fn batch(task: i64, id: u64, input: Arc<Input>) -> ComputeBatch {
    ComputeBatch {
        scan: None,
        forecast_scope: ForecastScope::Default,
        streaming: false,
        backpressure_paused: false,
        buffered_result_bytes: 0,
        buffered_result_count: 0,
        delivered: 0,
        screen_group: None,
        task_id: WorkloadId::SeedRun(task),
        run_epoch: 1,
        batch_id: id,
        submitted_at: Instant::now(),
        cursor: 0,
        retries: vec![],
        active: HashMap::new(),
        scope: String::new(),
        affinity: None,
        pinned_worker: None,
        bytes: input.bytes,
        blocked_reason: None,
        shortage: None,
        wait_started_at: None,
        hard_error: None,
        explicit_demand: None,
        market: Default::default(),
        matrices: Default::default(),
        timeout_failures: Default::default(),
        transient_failures: Default::default(),
        disconnect_failures: Default::default(),
        input,
    }
}
fn cluster() -> (tempfile::TempDir, Arc<WorkerCluster>) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    cfg.worker.local_enabled = true;
    let pool = SqlitePool::open_with_init(
        dir.path().join("scheduler.db"),
        &Default::default(),
        2,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();
    cluster.set_retry_backoff_base(Duration::from_millis(100));
    (dir, cluster)
}
fn node(id: u64, threads: usize) -> (Node, mpsc::UnboundedReceiver<Outbound>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let hello = WorkerHello {
        worker_id: id.to_string(),
        session_id: format!("session{id}"),
        name: id.to_string(),
        kind: if id == 1 {
            WorkerKind::Local
        } else {
            WorkerKind::Remote
        },
        memory_limit_mb: id * 1024,
        capabilities: WorkerCapabilities::new(true),
        build_id: QSUITE_BUILD_ID.into(),
        protocol_version: PROTOCOL_VERSION,
        pid: 1,
        cpu_cores: threads,
        compute_threads: threads,
        total_memory_mb: 8192,
        field_cache_limit_mb: 128,
        dedup_cache_limit_mb: 128,
        cas_disk_limit_mb: 0,
        combine_slots: 1,
        scratch_volume_id: None,
        scratch_total_bytes: 0,
        scratch_reserve_bytes: 0,
    };
    (
        Node {
            state_version: 1,
            hello,
            control: tx.clone(),
            tx,
            peer: "127.0.0.1:1".parse().unwrap(),
            connected_at: Utc::now(),
            state: WorkerState::Active,
            manual: false,
            drain_requested: false,
            drain_flushed_at: None,
            drain_acknowledged: false,
            refilling: true,
            telemetry: Default::default(),
            pending: Default::default(),
        },
        rx,
    )
}
fn attach(c: &WorkerCluster, id: u64) -> mpsc::UnboundedReceiver<Outbound> {
    let (n, rx) = node(id, 2);
    c.nodes.lock().unwrap().insert(id, n);
    rx
}
#[test]
fn resource_update_waits_for_last_batch_and_cannot_be_resumed() {
    let (_dir, cluster) = cluster();
    let mut local = attach(&cluster, 1);
    let mut remote = attach(&cluster, 2);
    let (reply, _rx) = oneshot::channel();
    cluster
        .nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .pending
        .insert(
            10,
            Pending {
                cancel_requested: false,
                sampled: false,
                load: None,
                progress_tx: None,
                workload: WorkloadId::SegmentLgbmEval(1, 1, 1),
                reply,
            },
        );
    let mut cfg = *cluster.worker.lock().unwrap();
    cluster.configure_local(cfg);
    assert_eq!(cluster.snapshot().workers[0].state, WorkerState::Active);
    cfg.compute_threads = Some(3);
    cluster.configure_local(cfg);
    assert!(!cluster.manual_drain(1, false));
    assert_eq!(cluster.snapshot().workers[0].state, WorkerState::Draining);
    assert!(local.try_recv().is_err());
    cluster
        .nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .complete(10, cluster.grace)
        .unwrap();
    let (_, WsMessage::Binary(frame)) = local.try_recv().unwrap() else {
        panic!()
    };
    assert!(matches!(
        MasterToWorker::decode(&frame).unwrap(),
        MasterToWorker::Drain { .. }
    ));
    assert!(remote.try_recv().is_err());
    assert_eq!(cluster.worker.lock().unwrap().compute_threads, Some(3));
}

fn backend(c: &Arc<WorkerCluster>) -> ClusterComputeBackend {
    c.pool
        .write_tx(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO tasks(task_id, kind, title, priority, status, run_epoch, created_at, enqueued_at, updated_at)
                 VALUES(1, 'segment_eval', 'seg-eval', 2, 'running', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                [],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::SegmentLgbmEval(1, 1, 1),
        watch::channel(false).1,
        Arc::default(),
    )
}

fn task_backend(c: &Arc<WorkerCluster>) -> (i64, ClusterComputeBackend) {
    let task = c
        .pool
        .write_tx(|tx| {
            TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Seed,
                "seed",
                Some(7),
                TaskPriority::Normal,
                None,
                "1",
            )?;
            TaskStore::claim_next_task_in(tx, 1, "2")
        })
        .unwrap()
        .unwrap();
    (
        task.task_id,
        ClusterComputeBackend::new(
            c.clone(),
            WorkloadId::SeedRun(task.task_id),
            watch::channel(false).1,
            Arc::default(),
        ),
    )
}

#[test]
fn supply_is_capped_and_cleared_only_for_the_current_epoch() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    backend.report_supply(ComputeKind::EvalSeeds, 8, 16);
    let demand = c.demand_snapshot();
    assert_eq!(demand.forecast_core_secs, 4.);
    assert_eq!(demand.forecast_parallelism, 8);
    let forecast_key = (
        task_id,
        ForecastScope::Default,
        "EvalSeeds".to_owned(),
        ComputeDemandSpec::for_kind(ComputeKind::EvalSeeds).key(),
    );
    let forecast = c.scheduler.lock().unwrap().forecasts[&forecast_key].clone();
    c.forecast(SupplyForecast {
        units: 0,
        run_epoch: 0,
        ..forecast.clone()
    });
    assert_eq!(c.demand_snapshot().forecast_core_secs, 4.);
    backend.report_supply(ComputeKind::EvalSeeds, 0, 16);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.);
    assert!(c.scheduler.lock().unwrap().forecasts.is_empty());
    backend.report_supply(ComputeKind::EvalSeeds, 8, 2);
    backend.report_supply(ComputeKind::EvalSeeds, 8, 0);
    assert!(c.scheduler.lock().unwrap().forecasts.is_empty());
    backend.report_supply(ComputeKind::ExactDedup, 2000, 32);
    backend.report_supply(ComputeKind::CurateScreen, 4000, 96);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 6.);
    backend.report_supply(ComputeKind::CurateScreen, 0, 0);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 2.);
    c.end_epoch(task_id, forecast.run_epoch);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.);
}

#[tokio::test]
async fn logical_screen_stream_avoids_training_worker_and_fails_over_on_drain() {
    struct StaticProvider {
        ids: Vec<i64>,
    }
    impl ScreenShardProvider for StaticProvider {
        fn delta_for(&self, _shard_id: u32, base_revision: u64) -> Option<ScreenShardDelta> {
            (base_revision == 10).then(|| ScreenShardDelta {
                base_revision,
                added_ids: vec![],
                removed_ids: vec![],
            })
        }
        fn full_ids(&self, _shard_id: u32, range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(self.ids[range.start.min(self.ids.len())..range.end.min(self.ids.len())].to_vec())
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _max_expanded_bytes: usize,
            _max_blob_bytes: usize,
            _stop: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            let mut blobs = Vec::new();
            let d = "2024-01-01".parse().unwrap();
            let mut reps = Vec::new();
            for &id in ids {
                let fp = qsuite_factor_types::eval::FactorFingerprint {
                    fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
                    data_latest_date: d,
                    start_date: d,
                    end_date: d,
                    universe: "all-stock".into(),
                    neutralize: qsuite_eval::NeutralizeMode::None,
                    sample_days: 1,
                    security_count: 4,
                    coverage_ratio: 1.0,
                    data: vec![1, 2, -2, -1],
                };
                reps.push(WireCurationRep {
                    factor_id: id,
                    fingerprint: WireFingerprint::attach(fp, &mut blobs)?,
                });
            }
            Ok((reps.len(), ScreenRepChunk { reps, blobs }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut target = attach(&c, 2);
    let mut sibling = attach(&c, 3);
    {
        let (reply, _rx) = oneshot::channel();
        let mut nodes = c.nodes.lock().unwrap();
        let n2 = nodes.get_mut(&2).unwrap();
        n2.pending.insert(
            99,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload: WorkloadId::CombineRun(42),
                reply,
                load: None,
                progress_tx: None,
            },
        );
    }
    let mut backend = backend(&c);
    let job = tokio::task::spawn_blocking(move || {
        let stop = AtomicBool::new(false);
        let provider = StaticProvider { ids: vec![1] };
        let req = LogicalScreenRequest {
            domain: "curation".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![LogicalScreenShard {
                shard_id: 0,
                total_shards: 1,
                probe_base_revision: None,
                target_revision: 10,
                representative_count: 1,
                estimated_bytes: 1024,
            }],
            candidates: vec![],
            candidate_blobs: vec![],
        };
        let mut chunks = 0usize;
        backend
            .execute_screen_stream(req.clone(), &provider, &stop, &mut |_| {
                chunks += 1;
                Ok(StreamDecision::Continue)
            })
            .unwrap();
        assert_eq!(chunks, 1);

        // Warm second wave hits worker 3 with zero rep uploads.
        let mut warm = req;
        warm.shards[0].probe_base_revision = Some(10);
        backend
            .execute_screen_stream(warm, &provider, &stop, &mut |_| {
                Ok(StreamDecision::Continue)
            })
            .unwrap();
    });
    let serve = async {
        // First wave goes to sibling (3), avoiding training worker (2).
        let Some((_, WsMessage::Binary(frame))) = sibling.recv().await else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::CurateScreen(b),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!()
        };
        assert_eq!(b.scope, ScreenScope::Frame);
        assert_eq!(b.added_reps.len(), 1);
        reply_screen(
            &c,
            3,
            req_id,
            CurateScreenOutput::Screened {
                comparisons: 1,
                matches: vec![],
            },
        );

        // Second wave hits warm bucket on sibling (3) with 0 added_reps.
        let Some((_, WsMessage::Binary(frame))) = sibling.recv().await else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::CurateScreen(b),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!()
        };
        assert_eq!(b.scope, ScreenScope::Bucket);
        assert_eq!(b.base_revision, 10);
        assert_eq!(b.added_reps.len(), 0);
        reply_screen(
            &c,
            3,
            req_id,
            CurateScreenOutput::Screened {
                comparisons: 1,
                matches: vec![],
            },
        );
        job.await.unwrap();
    };
    tokio::select! {
        _ = serve => {}
        Some(_) = target.recv() => panic!("screen reached the training worker"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("screen stream stalled"),
    }
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
}

#[test]
fn screen_worker_rank_prefers_idle_multithread_remote_over_warm_busy_local() {
    let (mut local_busy, _) = node(1, 1);
    let (reply, _rx) = oneshot::channel();
    local_busy.pending.insert(
        1,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::BacktestTask(1),
            reply,
            load: None,
            progress_tx: None,
        },
    );
    let (local_idle, _) = node(1, 1);
    let (remote_idle_16, _) = node(2, 16);
    let (mut remote_headroom_16, _) = node(3, 16);
    let (reply_r, _rx_r) = oneshot::channel();
    remote_headroom_16.pending.insert(
        2,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::BacktestTask(2),
            reply: reply_r,
            load: Some(Load {
                estimate: 10.0,
                threads: 1,
                occupancy: Occupancy::Serial,
                report_seq: 0,
            }),
            progress_tx: None,
        },
    );
    let (mut remote_sat_16, _) = node(4, 16);
    let (reply_s, _rx_s) = oneshot::channel();
    remote_sat_16.pending.insert(
        3,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::MiningJob(1),
            reply: reply_s,
            load: Some(Load {
                estimate: 10.0,
                threads: 16,
                occupancy: Occupancy::Shared,
                report_seq: 0,
            }),
            progress_tx: None,
        },
    );
    let (remote_idle_32, _) = node(5, 32);
    let (remote_idle_1, _) = node(6, 1);
    let (mut remote_pressured_16, _) = node(7, 16);
    remote_pressured_16.telemetry.memory_pressure = true;
    let (mut remote_telemetry_busy_16, _) = node(8, 16);
    remote_telemetry_busy_16.telemetry.busy_threads = 16;

    let rank = crate::cluster::backend::rank_screen_worker;
    // Exact prod regression: busy warm 1-thread local loses to idle cold 16-core remote.
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(1, &local_busy, true, false, true, false, true)
    );
    // Idle 16-core remote also outranks idle warm 1-thread local.
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(1, &local_idle, true, false, true, false, true)
    );
    // Remote with free threads outranks saturated warm 1-thread local.
    assert!(
        rank(3, &remote_headroom_16, true, false, false, false, true)
            > rank(1, &local_busy, true, false, true, false, true)
    );
    // Idle cold 16-core remote outranks saturated warm 16-core remote (pending or telemetry).
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(4, &remote_sat_16, true, false, true, false, true)
    );
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(8, &remote_telemetry_busy_16, true, false, true, false, true)
    );
    // When all are idle 16-core remotes, preserve warm_exact > warm_delta > cold.
    assert!(
        rank(2, &remote_idle_16, true, false, true, false, true)
            > rank(3, &remote_idle_16, true, false, false, true, true)
    );
    assert!(
        rank(3, &remote_idle_16, true, false, false, true, true)
            > rank(4, &remote_idle_16, true, false, false, false, true)
    );
    // Do not cold-migrate off an idle warm 16-core remote onto a larger cold 32-core remote.
    assert!(
        rank(2, &remote_idle_16, true, false, true, false, true)
            > rank(5, &remote_idle_32, true, false, false, false, true)
    );
    // Prefer remote over local when threads and cache status match.
    assert!(
        rank(6, &remote_idle_1, true, false, false, false, true)
            > rank(1, &local_idle, true, false, false, false, true)
    );
    // Avoid memory-pressured idle nodes when a healthy idle node exists.
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(7, &remote_pressured_16, true, false, true, false, false)
    );
    // Prefer untried workers over already-tried warm workers.
    assert!(
        rank(2, &remote_idle_16, true, false, false, false, true)
            > rank(3, &remote_idle_16, false, false, true, false, true)
    );
    // force_passthrough disables warm_exact preference so worker ID tie-breaker wins.
    let passthrough_warm = rank(3, &remote_idle_16, true, true, true, false, true);
    let passthrough_cold = rank(2, &remote_idle_16, true, true, false, false, true);
    assert!(passthrough_cold > passthrough_warm);
    // Even when every worker is saturated, prefer 16-core remote over 1-thread local.
    assert!(
        rank(4, &remote_sat_16, true, false, false, false, true)
            > rank(1, &local_busy, true, false, true, false, true)
    );
}

#[tokio::test]
async fn logical_screen_spills_from_busy_warm_local_to_idle_remote_and_defers_saturated_shard() {
    struct TwoShardProvider;
    impl ScreenShardProvider for TwoShardProvider {
        fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
            None
        }
        fn full_ids(&self, shard_id: u32, _range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(vec![shard_id as i64 + 1])
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _max_expanded_bytes: usize,
            _max_blob_bytes: usize,
            _stop: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            let mut blobs = Vec::new();
            let d = "2024-01-01".parse().unwrap();
            let reps = ids
                .iter()
                .map(|&factor_id| {
                    let fp = qsuite_factor_types::eval::FactorFingerprint {
                        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp")
                            .unwrap(),
                        data_latest_date: d,
                        start_date: d,
                        end_date: d,
                        universe: "all-stock".into(),
                        neutralize: qsuite_eval::NeutralizeMode::None,
                        sample_days: 1,
                        security_count: 4,
                        coverage_ratio: 1.0,
                        data: vec![1, 2, -2, -1],
                    };
                    WireCurationRep {
                        factor_id,
                        fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
                    }
                })
                .collect();
            Ok((ids.len(), ScreenRepChunk { reps, blobs }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(true);
    let (mut local_node, mut local_rx) = node(1, 1);
    let (reply, _rx) = oneshot::channel();
    local_node.pending.insert(
        99,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::BacktestTask(787),
            reply,
            load: None,
            progress_tx: None,
        },
    );
    let (remote_node, mut remote_rx) = node(2, 16);
    {
        let mut nodes = c.nodes.lock().unwrap();
        nodes.insert(1, local_node);
        nodes.insert(2, remote_node);
    }
    // Seed exact warm revisions for both shards on busy 1-thread local worker 1.
    {
        let mut revs = c.screen_revisions.lock().unwrap();
        revs.insert(
            (
                1,
                "session1".into(),
                "curation".into(),
                screen_bucket_key("curation", "fp", 0, 2),
            ),
            11,
        );
        revs.insert(
            (
                1,
                "session1".into(),
                "curation".into(),
                screen_bucket_key("curation", "fp", 1, 2),
            ),
            22,
        );
    }
    let mut backend = backend(&c);
    let job = tokio::task::spawn_blocking(move || {
        let stop = AtomicBool::new(false);
        let req = LogicalScreenRequest {
            domain: "curation".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![
                LogicalScreenShard {
                    shard_id: 0,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 11,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
                LogicalScreenShard {
                    shard_id: 1,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 22,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
            ],
            candidates: vec![],
            candidate_blobs: vec![],
        };
        let mut seen = Vec::new();
        backend
            .execute_screen_stream(req, &TwoShardProvider, &stop, &mut |chunk| {
                seen.push((chunk.shard_id, chunk.target_revision));
                Ok(StreamDecision::Continue)
            })
            .unwrap();
        seen
    });

    let serve = async {
        // Shard 0 spills to idle 16-core remote worker 2.
        let Some((_, WsMessage::Binary(frame0))) = remote_rx.recv().await else {
            panic!()
        };
        let MasterToWorker::Request { req_id: r0, .. } = MasterToWorker::decode(&frame0).unwrap()
        else {
            panic!()
        };
        // Shard 1 must wait instead of pinning onto saturated 1-thread local worker 1.
        tokio::time::sleep(Duration::from_millis(50)).await;
        reply_screen(
            &c,
            2,
            r0,
            CurateScreenOutput::Screened {
                comparisons: 1,
                matches: vec![],
            },
        );
        // Once remote worker 2 completes shard 0, shard 1 runs on worker 2 as well.
        let Some((_, WsMessage::Binary(frame1))) = remote_rx.recv().await else {
            panic!()
        };
        let MasterToWorker::Request { req_id: r1, .. } = MasterToWorker::decode(&frame1).unwrap()
        else {
            panic!()
        };
        reply_screen(
            &c,
            2,
            r1,
            CurateScreenOutput::Screened {
                comparisons: 1,
                matches: vec![],
            },
        );
        let mut seen = job.await.unwrap();
        seen.sort();
        assert_eq!(seen, vec![(0, 11), (1, 22)]);
    };
    tokio::select! {
        _ = serve => {}
        Some(_) = local_rx.recv() => panic!("screen pinned onto saturated 1-thread local worker"),
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("screen stream stalled"),
    }
    let revs = c.screen_revisions.lock().unwrap();
    assert_eq!(
        revs.get(&(
            2,
            "session2".into(),
            "curation".into(),
            screen_bucket_key("curation", "fp", 0, 2),
        )),
        Some(&11)
    );
    assert_eq!(
        revs.get(&(
            2,
            "session2".into(),
            "curation".into(),
            screen_bucket_key("curation", "fp", 1, 2),
        )),
        Some(&22)
    );
}

fn reply_screen(c: &WorkerCluster, worker: u64, req_id: u64, out: CurateScreenOutput) {
    let mut nodes = c.nodes.lock().unwrap();
    let pending = nodes.get_mut(&worker).unwrap().complete(req_id, 1).unwrap();
    let _ = pending.reply.send((
        Ok(ComputeResponse::CurationScreened(out)),
        ChunkExecStats::default(),
    ));
    c.updates.send_replace(());
}

#[tokio::test]
async fn logical_screen_rebuilds_only_missed_shard_and_absorbs_new_worker() {
    struct MultiProvider;
    impl ScreenShardProvider for MultiProvider {
        fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
            None
        }
        fn full_ids(&self, shard_id: u32, _range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(vec![shard_id as i64 + 1])
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _max_expanded_bytes: usize,
            _max_blob_bytes: usize,
            _stop: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            let mut blobs = Vec::new();
            let d = "2024-01-01".parse().unwrap();
            let reps = ids
                .iter()
                .map(|&factor_id| {
                    let fp = qsuite_factor_types::eval::FactorFingerprint {
                        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp")
                            .unwrap(),
                        data_latest_date: d,
                        start_date: d,
                        end_date: d,
                        universe: "all-stock".into(),
                        neutralize: qsuite_eval::NeutralizeMode::None,
                        sample_days: 1,
                        security_count: 4,
                        coverage_ratio: 1.0,
                        data: vec![1, 2, -2, -1],
                    };
                    WireCurationRep {
                        factor_id,
                        fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
                    }
                })
                .collect();
            Ok((ids.len(), ScreenRepChunk { reps, blobs }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut w1 = attach(&c, 2);
    let mut backend = backend(&c);
    let c2 = c.clone();
    let job = tokio::task::spawn_blocking(move || {
        let stop = AtomicBool::new(false);
        let req = LogicalScreenRequest {
            domain: "curation".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![
                LogicalScreenShard {
                    shard_id: 0,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 11,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
                LogicalScreenShard {
                    shard_id: 1,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 22,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
            ],
            candidates: vec![],
            candidate_blobs: vec![],
        };
        let mut seen = Vec::new();
        backend
            .execute_screen_stream(req, &MultiProvider, &stop, &mut |chunk| {
                seen.push((chunk.shard_id, chunk.target_revision));
                Ok(StreamDecision::Continue)
            })
            .unwrap();
        seen
    });

    // Shard 0 completes on worker 2.
    let Some((_, WsMessage::Binary(frame))) = w1.recv().await else {
        panic!()
    };
    let MasterToWorker::Request { req_id, .. } = MasterToWorker::decode(&frame).unwrap() else {
        panic!()
    };
    reply_screen(
        &c,
        2,
        req_id,
        CurateScreenOutput::Screened {
            comparisons: 1,
            matches: vec![],
        },
    );

    // Worker 2 starts shard 1 then drains/rejects; worker 3 joins and finishes shard 1.
    let Some((_, WsMessage::Binary(frame))) = w1.recv().await else {
        panic!()
    };
    let MasterToWorker::Request { req_id, .. } = MasterToWorker::decode(&frame).unwrap() else {
        panic!()
    };
    let mut w2 = attach(&c2, 3);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let pending = nodes.get_mut(&2).unwrap().complete(req_id, 1).unwrap();
        let _ = pending.reply.send((
            Err(ProtoError::DrainingRejected.into()),
            ChunkExecStats::default(),
        ));
        nodes.get_mut(&2).unwrap().state = WorkerState::Draining;
    }
    c.clear_screen_revisions(2);
    c.changed();

    let Some((_, WsMessage::Binary(frame))) = w2.recv().await else {
        panic!()
    };
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::CurateScreen(b),
        ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!()
    };
    assert!(b.bucket_key.unwrap().contains("#shard1of2"));
    reply_screen(
        &c,
        3,
        req_id,
        CurateScreenOutput::Screened {
            comparisons: 1,
            matches: vec![],
        },
    );
    assert_eq!(job.await.unwrap(), vec![(0, 11), (1, 22)]);
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
}

#[tokio::test]
async fn task_core_secs_include_retries_and_failed_zero_unit_replies() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut local = attach(&c, 1);
    let total = || {
        c.pool
            .read()
            .query_row(
                "SELECT last_run_epoch, total_core_secs FROM task_stats WHERE task_id=?",
                [task_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, f64>(1)?)),
            )
            .unwrap()
    };
    let fail = |id, error: ProtoError| {
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&id)
            .unwrap();
        pending
            .reply
            .send((
                Err(error.into()),
                ChunkExecStats {
                    compute_core_secs: 0.75,
                    completed_units: 0,
                    ..Default::default()
                },
            ))
            .unwrap();
        c.changed();
    };
    let serve = async {
        let (id, _) = request(&mut local).await;
        fail(id, ProtoError::Storage("retry".into()));
        let (id, items) = request(&mut local).await;
        reply(&c, 1, id, &items, None);
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(2), None), serve);
    result.unwrap();
    assert_eq!(total(), (1, 2.75));
    let serve = async {
        let (id, _) = request(&mut local).await;
        fail(id, ProtoError::Config("invalid".into()));
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(1), None), serve);
    assert!(result.is_err());
    assert_eq!(total(), (1, 3.5));
    assert_eq!(
        ComputeScheduler::load(&c.pool).unwrap().costs["EvalSeeds"].sample_count,
        1
    );
}

#[tokio::test]
async fn partial_batch_persists_completed_work_when_a_sibling_fails() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut local = attach(&c, 1);
    let mut remote = attach(&c, 2);
    let serve = async {
        let (first, left) = request(&mut local).await;
        let (second, right) = request(&mut remote).await;
        let mut updates = c.updates();
        reply(&c, 1, first, &left, None);
        while c.demand_snapshot().compute_core_secs < 1. {
            timeout(Duration::from_secs(2), updates.changed())
                .await
                .unwrap()
                .unwrap();
        }
        reply(
            &c,
            2,
            second,
            &right,
            Some(ProtoError::Config("invalid".into())),
        );
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(4), None), serve);
    assert!(result.is_err());
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total, 4.);
    assert_eq!(
        ComputeScheduler::load(&c.pool).unwrap().costs["EvalSeeds"].sample_count,
        1
    );
}

async fn request(rx: &mut mpsc::UnboundedReceiver<Outbound>) -> (u64, Vec<i64>) {
    let Some((_, WsMessage::Binary(data))) =
        timeout(Duration::from_secs(2), rx.recv()).await.unwrap()
    else {
        panic!()
    };
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::EvalSeeds(b),
        ..
    } = MasterToWorker::decode(&data).unwrap()
    else {
        panic!()
    };
    (req_id, b.items.into_iter().map(|x| x.factor_id).collect())
}
fn reply(c: &WorkerCluster, id: u64, req: u64, items: &[i64], err: Option<ProtoError>) {
    let mut nodes = c.nodes.lock().unwrap();
    let p = nodes.get_mut(&id).unwrap().pending.remove(&req).unwrap();
    let result = if let Some(e) = err {
        Err(e.into())
    } else {
        Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
            meta: ContextMeta {
                warmup_days: 0,
                panel_scope: "scope".into(),
                fp_config_hash: "fp".into(),
                expected_dims: (1, 1),
            },
            blobs: vec![],
            panel_scope: "scope".into(),
            items: items
                .iter()
                .map(|&factor_id| EvalSeedResult {
                    factor_id,
                    report: None,
                    fingerprint: None,
                })
                .collect(),
        }))
    };
    let stats = ChunkExecStats {
        compute_core_secs: items.len() as f64,
        completed_units: items.len() as u64,
        data_fetch_ms: 10000,
        queue_wait_ms: 200,
        memory_wait_ms: 400,
        ..Default::default()
    };
    p.reply.send((result, stats)).unwrap();
    c.updates.send_replace(());
}
#[tokio::test]
async fn unified_pool_out_of_order_replay_preserves_siblings_and_cost() {
    let (_d, c) = cluster();
    let mut local = attach(&c, 1);
    let mut remote = attach(&c, 2);
    let mut backend = backend(&c);
    let serve = async {
        let (l, left) = request(&mut local).await;
        let (r, right) = request(&mut remote).await;
        assert_eq!(left, [0, 1, 2, 3]);
        assert_eq!(right, [4, 5, 6, 7]);
        let first = c
            .scheduler
            .lock()
            .unwrap()
            .batches
            .values()
            .next()
            .unwrap()
            .active
            .values()
            .find(|a| a.req_id == l)
            .unwrap()
            .clone();
        assert_eq!(c.demand_snapshot().worker_queued, 4.);
        reply(&c, 2, r, &right, None);
        c.nodes.lock().unwrap().remove(&1);
        c.set_local_enabled(false);
        let (retry, range) = request(&mut remote).await;
        assert_eq!(left, range);
        {
            let mut s = c.scheduler.lock().unwrap();
            let active = s.batches[&first.batch_id].active.values().next().unwrap();
            assert_ne!(active.attempt_id, first.attempt_id);
            assert_eq!(active.chunk.chunk_id, first.chunk.chunk_id);
            assert!(!s.settle(&first, Default::default(), true, true));
        }
        reply(&c, 2, retry, &range, None);
    };
    let (out, ()) = tokio::join!(backend.compute(seeds(8), None), serve);
    let ComputeResponse::SeedsEvaluated(out) = out.unwrap() else {
        panic!()
    };
    assert_eq!(
        out.items.iter().map(|i| i.factor_id).collect::<Vec<_>>(),
        (0..8).collect::<Vec<_>>()
    );
    let s = ComputeScheduler::load(&c.pool).unwrap();
    assert_eq!(s.costs["EvalSeeds"].sample_count, 2);
    assert!((s.unit(ComputeKind::EvalSeeds) - 0.595).abs() < 1e-9);
    let snapshot = c.demand_snapshot();
    assert_eq!(snapshot.scalable_core_secs(), 0.);
    assert_eq!(snapshot.compute_core_secs, 8.);
    assert_eq!(snapshot.data_fetch_ms, 20000);
}
#[tokio::test]
async fn memory_failure_escalates_once_and_drain_is_reversible() {
    let (_d, c) = cluster();
    let mut local = attach(&c, 1);
    let mut large = attach(&c, 2);
    assert!(c.manual_drain(2, true));
    assert_eq!(c.demand_snapshot().available_threads, 2);
    let mut backend = backend(&c);
    let serve = async {
        let (req, items) = request(&mut local).await;
        assert!(c.manual_drain(2, false));
        reply(
            &c,
            1,
            req,
            &items,
            Some(ProtoError::InsufficientMemory("small".into())),
        );
        let (retry, range) = request(&mut large).await;
        assert_eq!(range, items);
        reply(&c, 2, retry, &range, None);
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(2), None), serve);
    result.unwrap();
    assert_eq!(c.demand_snapshot().retry_core_secs, 2.);
    assert_eq!(
        c.scheduler.lock().unwrap().costs["EvalSeeds"].sample_count,
        1
    );
}
#[tokio::test]
async fn equal_memory_cloud_workers_split_rejected_prefix_without_stalling() {
    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    c.cloud_enabled.store(true, Ordering::Release);
    let (id, mut backend) = task_backend(&c);
    let mut receivers = Vec::new();
    for worker in 2..6 {
        let (mut n, rx) = node(worker, 16);
        n.hello.memory_limit_mb = 26624;
        n.hello.total_memory_mb = 32768;
        c.nodes.lock().unwrap().insert(worker, n);
        receivers.push((worker, rx));
    }
    let serve = async {
        let mut received = HashSet::new();
        let mut rejected = false;
        let mut splits = 0;
        while received.len() < 1900 {
            for (worker, rx) in &mut receivers {
                if rx.is_empty() {
                    continue;
                }
                let (req, items) = request(rx).await;
                if !rejected && items[0] == 0 {
                    assert_eq!(items.len(), 320);
                    rejected = true;
                    reply(
                        &c,
                        *worker,
                        req,
                        &items,
                        Some(ProtoError::InsufficientMemory("busy".into())),
                    );
                    continue;
                }
                if items[0] < 320 {
                    splits += 1;
                    assert_eq!(items.len(), 160);
                }
                assert!(items.iter().all(|i| received.insert(*i)));
                reply(&c, *worker, req, &items, None);
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(splits, 2);
    };
    let (out, ()) = timeout(Duration::from_secs(4), async {
        tokio::join!(backend.compute(seeds(1900), None), serve)
    })
    .await
    .unwrap();
    let ComputeResponse::SeedsEvaluated(out) = out.unwrap() else {
        panic!()
    };
    assert!(out.items.iter().map(|i| i.factor_id).eq(0..1900));
    assert_eq!(c.demand_snapshot().retry_core_secs, 320.);
    assert_eq!(c.demand_snapshot().scalable_core_secs(), 0.);
    let record: (Option<String>, f64) = c.pool.read().query_row(
        "SELECT wait_reason,total_core_secs FROM tasks JOIN task_stats USING(task_id) WHERE task_id=?",
        [id], |r| Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(record, (None, 2220.));
}
#[tokio::test]
async fn indivisible_memory_wait_holds_no_lease_and_wakes_on_new_capacity() {
    let (_dir, c) = cluster();
    c.cloud_enabled.store(true, Ordering::Release);
    let (id, mut backend) = task_backend(&c);
    let mut local = attach(&c, 1);
    c.set_resource_wait_timeout(Duration::from_millis(25));
    c.pool
        .write_tx(|tx| tx.execute_batch(crate::store::JOBS_MIGRATIONS[16].sql))
        .unwrap();
    let serve = async {
        let (req, items) = request(&mut local).await;
        reply(
            &c,
            1,
            req,
            &items,
            Some(ProtoError::InsufficientMemory("too big".into())),
        );
        loop {
            let wait: Option<String> = c
                .pool
                .read()
                .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
                    r.get(0)
                })
                .unwrap();
            if wait.as_deref() == Some("memory")
                && c.load_resource_wait_ms(id, 1, "EvalSeeds:0") >= 25
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(c.scheduler.lock().unwrap().leases.is_empty());
        assert!(local.is_empty());
        assert!(c.observations.lock().unwrap().failures.is_empty());
        let mut bigger = attach(&c, 2);
        c.updates.send_replace(());
        let (req, same) = request(&mut bigger).await;
        assert_eq!(same, items);
        reply(&c, 2, req, &same, None);
    };
    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(seeds(1), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
    assert_eq!(c.demand_snapshot().retry_core_secs, 1.);
    assert_eq!(
        c.scheduler.lock().unwrap().costs["EvalSeeds"].sample_count,
        1
    );
    assert_eq!(c.load_resource_wait_ms(id, 1, "EvalSeeds:0"), 0);
    let wait: Option<String> = c
        .pool
        .read()
        .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(wait, None);
}
#[test]
fn exact_waves_spread_before_reusing_a_warm_worker_with_overdue_requests() {
    let mut s = ComputeScheduler {
        cold_fetch_secs: 15.,
        ..Default::default()
    };
    let mut nodes = BTreeMap::from([(1, node(1, 16).0), (2, node(2, 16).0)]);
    let input =
        Arc::new(Input::new(ComputeRequest::ExactDedup(exact_sample(false)), None).unwrap());
    let mut work = batch(1, 1, input);
    work.affinity = Some(1);
    s.submit(work, TaskPriority::Normal);
    let now = Instant::now();
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
    let mut replies = vec![];
    for i in 0..MAX_EXACT_WAVES as u64 {
        let (reply, rx) = oneshot::channel();
        replies.push(rx);
        let warm = nodes.get_mut(&1).unwrap();
        warm.telemetry.report_seq = 1;
        warm.telemetry.request_running_ms.insert(i, 30000);
        warm.pending.insert(
            i,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload: WorkloadId::FactorSetBuild(9),
                load: Some(Load {
                    estimate: 2.,
                    threads: 16,
                    occupancy: Occupancy::Shared,
                    report_seq: 0,
                }),
                progress_tx: None,
                reply,
            },
        );
        assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 2);
    }
    nodes.remove(&2);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    nodes.get_mut(&1).unwrap().pending.remove(&0);
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
}

#[test]
fn exact_work_avoids_training_even_when_the_trainer_has_a_free_slot() {
    let mut s = ComputeScheduler::default();
    let mut nodes = BTreeMap::from([(1, node(1, 16).0), (2, node(2, 16).0)]);
    let input =
        Arc::new(Input::new(ComputeRequest::ExactDedup(exact_sample(false)), None).unwrap());
    s.submit(batch(1, 1, input), TaskPriority::Normal);
    let (reply, _rx) = oneshot::channel();
    nodes.get_mut(&1).unwrap().pending.insert(
        99,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::CombineRun(2),
            load: Some(Load {
                estimate: 0.001,
                threads: 16,
                occupancy: Occupancy::Shared,
                report_seq: 0,
            }),
            progress_tx: None,
            reply,
        },
    );
    let now = Instant::now();
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 2);
    nodes
        .get_mut(&2)
        .unwrap()
        .hello
        .capabilities
        .compute_kinds
        .retain(|&kind| kind != ComputeKind::ExactDedup);
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
    nodes.get_mut(&2).unwrap().state = WorkerState::Draining;
    assert_eq!(s.next(&mut nodes, true, now).unwrap().unwrap().worker, 1);
}

#[test]
fn scaling_candidates_receive_no_new_chunks_until_retained_again() {
    let mut scheduler = ComputeScheduler::default();
    let (local, _rx1) = node(1, 2);
    let (elastic, _rx2) = node(2, 32);
    let mut nodes = BTreeMap::from([(1, local), (2, elastic)]);
    let input = Arc::new(Input::new(seeds(16), None).unwrap());
    scheduler.submit(batch(1, 1, input), TaskPriority::Normal);
    scheduler.surplus.insert(2);
    let now = Instant::now();
    let first = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(first.worker, 1);
    scheduler.surplus.clear();
    let second = scheduler.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(second.worker, 2);
}

#[test]
fn retained_worker_keeps_a_burst_while_its_first_chunk_is_in_flight() {
    let (_dir, c) = cluster();
    let _local = attach(&c, 1);
    let _remote = attach(&c, 2);
    c.concentrate(HashSet::from([2]));
    let input = Arc::new(Input::new(seeds(50), None).unwrap());
    c.scheduler
        .lock()
        .unwrap()
        .submit(batch(1, 1, input), TaskPriority::Normal);

    let (first, _rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!((first.worker, first.chunk.range.clone()), (1, 0..40));
    assert!(c.allocate(1, None).unwrap().is_none());
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .pending
        .remove(&first.req_id)
        .unwrap();
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&first, Default::default(), true, true)
    );
    let (last, _rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!((last.worker, last.chunk.range), (1, 40..50));
}

#[test]
fn pinned_work_keeps_its_turn_while_its_worker_is_busy() {
    let mut s = ComputeScheduler::default();
    let mut nodes = BTreeMap::from([(1, node(1, 1).0), (2, node(2, 1).0)]);
    let input = Arc::new(Input::new(seeds(1000), None).unwrap());
    s.submit(batch(1, 1, input.clone()), TaskPriority::High);
    let mut pinned = batch(2, 2, input);
    pinned.task_id = WorkloadId::FactorSetBuild(2);
    pinned.pinned_worker = Some(1);
    s.submit(pinned, TaskPriority::Normal);
    let now = Instant::now();
    let first = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(first.batch, 1);
    s.charge(first, &nodes[&1], 1, 1, now);
    let target = nodes.remove(&1).unwrap();
    let next = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(next.worker, 2);
    s.charge(next, &nodes[&2], 2, 2, now);
    nodes.insert(1, target);
    let served = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!((served.batch, served.worker), (2, 1));
}

#[test]
fn wfq_sustained_service_is_per_task_and_corrected_by_actual_cost() {
    let mut s = ComputeScheduler::default();
    let (n, _rx) = node(1, 1);
    let mut nodes = BTreeMap::from([(1, n)]);
    let input = Arc::new(Input::new(seeds(10000), None).unwrap());
    use TaskPriority::*;
    for (id, p) in [Normal, Normal, High, Low].into_iter().enumerate() {
        s.submit(batch(id as i64, id as u64, input.clone()), p);
    }
    for i in 4..10 {
        s.submit(batch(0, i, input.clone()), Normal);
    }
    let mut counts = [0; 4];
    for i in 1..=900 {
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let a = s.charge(choice, &nodes[&1], i, i, now);
        let task = s.batches[&a.batch_id].task_id.task_id().unwrap() as usize;
        counts[task] += 1;
        assert!(s.settle(
            &a,
            ChunkExecStats {
                compute_core_secs: 8.,
                ..Default::default()
            },
            true,
            true
        ));
        assert!(!s.settle(&a, Default::default(), true, true));
    }
    assert_eq!(counts, [200, 200, 400, 100]);
    assert_eq!(
        s.flows[&FlowKey::Workload(WorkloadId::SeedRun(0))].service,
        800.
    );
    s.submit(batch(4, 20, input), Normal);
    s.next(&mut nodes, true, Instant::now()).unwrap();
    assert_eq!(
        s.flows[&FlowKey::Workload(WorkloadId::SeedRun(4))].service,
        800.
    );
}
#[test]
fn reserve_hysteresis_serial_capacity_and_monotonic_demand() {
    let (_d, c) = cluster();
    let (mut n, _rx) = node(1, 16);
    let (reply, _serial) = oneshot::channel();
    n.pending.insert(
        999,
        Pending {
            cancel_requested: false,
            sampled: false,
            load: Some(Load {
                estimate: 100.,
                threads: 1,
                occupancy: Occupancy::Serial,
                report_seq: 0,
            }),
            reply,
            workload: WorkloadId::BacktestTask(1),
            progress_tx: None,
        },
    );
    n.telemetry.report_seq = 1;
    n.telemetry.request_running_ms.insert(999, 1000);
    assert_eq!(n.gap().unwrap().0, 150.);
    c.nodes.lock().unwrap().insert(1, n);
    let input = Arc::new(Input::new(seeds(500), None).unwrap());
    c.forecast(SupplyForecast::legacy(
        1,
        1,
        ComputeKind::EvalSeeds,
        510,
        8,
        Instant::now() + Duration::from_secs(2),
    ));
    c.scheduler
        .lock()
        .unwrap()
        .submit(batch(1, 1, input), TaskPriority::High);
    let (a, _reply) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.chunk.estimate, 150.);
    let s = c.demand_snapshot();
    assert_eq!((s.available_threads, s.serial_threads), (15, 1));
    assert_eq!(
        (
            s.unassigned,
            s.worker_queued,
            s.in_flight_remaining,
            s.forecast_core_secs
        ),
        (100., 150., 0., 5.)
    );
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.telemetry.report_seq = 2;
        n.telemetry.request_running_ms.insert(a.req_id, 9000);
        n.telemetry.wait_reason = Some("memory".into());
        assert!(n.gap().is_none());
    }
    let s = c.demand_snapshot();
    assert_eq!(s.memory_wait_core_secs, 150.);
    assert_eq!(s.worker_queued, 0.);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.telemetry.wait_reason = None;
        n.telemetry.report_seq = 3;
        assert!(n.gap().is_none());
        n.telemetry.request_running_ms.insert(a.req_id, 11000);
        n.telemetry.report_seq = 4;
        assert!(n.gap().is_some());
    }
    let s = c.demand_snapshot();
    assert_eq!((s.worker_queued, s.in_flight_remaining), (0., 62.));
}
#[test]
fn caps_grouping_and_response_identity() {
    let mut s = ComputeScheduler::default();
    let input = Arc::new(Input::new(seeds(1), None).unwrap());
    for id in 0..PER_TASK {
        s.submit(batch(1, id as u64, input.clone()), TaskPriority::Low);
    }
    assert!(!s.fits(WorkloadId::SeedRun(1), 1, true));
    assert!(!s.fits(WorkloadId::SeedRun(2), TASK_BYTES + 1, true));
    assert!(s.fits(WorkloadId::SeedRun(2), 1, true));
    assert!(
        input
            .validate(
                0..1,
                &ComputeResponse::SeedsEvaluated(EvalSeedOutput {
                    meta: ContextMeta {
                        warmup_days: 0,
                        panel_scope: "scope".into(),
                        fp_config_hash: "fp".into(),
                        expected_dims: (1, 1)
                    },
                    blobs: vec![],
                    panel_scope: String::new(),
                    items: vec![]
                })
            )
            .is_err()
    );
    let req = ComputeRequest::EvalCandidates(EvalCandidatesBatch {
        eval: qsuite_eval::EvalConfig::new("2025-01-01".parse().unwrap()),
        fp: Default::default(),
        quality_gate: Default::default(),
        warmup_days: 0,
        probe: true,
        extra_fields: vec![],
        items: [0, 1, 0, 2, 2, 3]
            .into_iter()
            .enumerate()
            .map(|(key_id, candidate_index)| EvalCandidateItem {
                key_id,
                candidate_index,
                expr_toml: String::new(),
                unflipped_toml: None,
            })
            .collect(),
    });
    let probe = Input::new(req, None).unwrap();
    assert_eq!(probe.end(0, 1).unwrap(), 3);
    assert_eq!(probe.end(3, 1).unwrap(), 5);
    assert_eq!(probe.split_point(&(0..3)), None);
    assert_eq!(probe.split_point(&(0..5)), Some(3));
    assert_eq!(probe.split_point(&(3..6)), Some(5));
}

#[test]
fn scale_down_and_dispatch_use_different_horizons() {
    for (units, retained, dispatch) in [(8000, 1, 4), (12000, 2, 4), (200, 1, 1)] {
        let (dir, c) = cluster();
        c.set_local_enabled(false);
        let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
        let mut receivers = vec![];
        for id in 2..=5 {
            let (n, rx) = node(id, 16);
            c.nodes.lock().unwrap().insert(id, n);
            receivers.push(rx);
        }
        let input = Arc::new(Input::new(seeds(units), None).unwrap());
        c.scheduler
            .lock()
            .unwrap()
            .submit(batch(1, 1, input), TaskPriority::Normal);
        assert_eq!(c.demand_snapshot().unassigned, units as f64 / 2.);
        let snapshot = crate::autoscaler::plan_four_workers(&cfg, &c);
        assert_eq!(snapshot.decision.scale_down_candidates.len(), 4 - retained);
        assert_eq!(snapshot.desired_instances, retained);
        let surplus = c.scheduler.lock().unwrap().surplus.clone();
        assert_eq!(surplus.len(), 4 - dispatch);
        let mut workers = HashSet::new();
        while let Some((a, _)) = c.allocate(1, None).unwrap() {
            assert!(!surplus.contains(&a.worker));
            workers.insert(a.worker);
        }
        assert_eq!(workers.len(), dispatch);
    }
}
#[test]
fn idle_without_fixed_capacity_keeps_single_dispatch_anchor_out_of_surplus() {
    // 1. Without fixed capacity (local_enabled = false) and zero demand,
    // all cloud workers remain scale-down candidates, yet one active anchor
    // stays outside surplus so intermittent tiny bursts concentrate onto it.
    let (dir, c) = cluster();
    c.set_local_enabled(false);
    let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    let mut receivers = vec![];
    for id in 2..=5 {
        let (n, rx) = node(id, 16);
        c.nodes.lock().unwrap().insert(id, n);
        receivers.push(rx);
    }
    let snapshot = crate::autoscaler::plan_four_workers(&cfg, &c);
    assert_eq!(snapshot.desired_instances, 0);
    assert_eq!(snapshot.decision.scale_down_candidates.len(), 4);
    let surplus = c.scheduler.lock().unwrap().surplus.clone();
    assert_eq!(surplus.len(), 3);

    // A small burst arriving while idle (before the next autoscaler tick)
    // must pack onto the single anchor worker instead of spraying across all 4.
    let input = Arc::new(Input::new(seeds(200), None).unwrap());
    c.scheduler
        .lock()
        .unwrap()
        .submit(batch(1, 1, input), TaskPriority::Normal);
    let mut workers = HashSet::new();
    while let Some((a, _)) = c.allocate(1, None).unwrap() {
        assert!(!surplus.contains(&a.worker));
        workers.insert(a.worker);
    }
    assert_eq!(workers.len(), 1);

    // 2. With fixed local capacity enabled (has_fixed = true) and zero demand,
    // all 4 cloud workers are marked surplus so bursts pack onto local first.
    let (dir2, c2) = cluster();
    c2.set_local_enabled(true);
    let cfg2 = JobsConfig::new(StorageLayout::new(dir2.path().into(), PathSource::Derived));
    let mut receivers2 = vec![];
    for id in 1..=5 {
        let (n, rx) = node(id, 16);
        c2.nodes.lock().unwrap().insert(id, n);
        receivers2.push(rx);
    }
    let snapshot2 = crate::autoscaler::plan_four_workers(&cfg2, &c2);
    assert_eq!(snapshot2.desired_instances, 0);
    assert_eq!(snapshot2.decision.scale_down_candidates.len(), 4);
    assert_eq!(c2.scheduler.lock().unwrap().surplus.len(), 4);
}
#[test]
fn stream_watermark_allows_gap_retries() {
    let mut scheduler = ComputeScheduler::default();
    let (n, _rx) = node(1, 2);
    let mut nodes = BTreeMap::from([(1, n)]);
    let mut b = batch(1, 1, Arc::new(Input::new(seeds(20), None).unwrap()));
    b.cursor = 2;
    b.streaming = true;
    b.buffered_result_bytes = STREAM_BUFFER_WATERMARK;
    scheduler.submit(b, TaskPriority::Normal);
    let now = Instant::now();
    assert!(scheduler.next(&mut nodes, true, now).unwrap().is_none());
    // A previous resource wait must not reserve the worker while the stream
    // is backpressured. A retry that fills a gap can still use its turn.
    scheduler.batches.get_mut(&1).unwrap().wait_started_at = Some(now);
    scheduler.submit(
        batch(2, 2, Arc::new(Input::new(seeds(1), None).unwrap())),
        TaskPriority::Normal,
    );
    let now = now + scheduler.starvation_threshold;
    assert_eq!(
        scheduler
            .next(&mut nodes, true, now)
            .unwrap()
            .unwrap()
            .batch,
        2
    );
    scheduler.batches.get_mut(&1).unwrap().retries.push(Chunk {
        chunk_id: 0,
        range: 0..2,
        estimate: 1.,
        retry_at: now,
        memory_retry: false,
        min_memory_mb: 0,
        min_scratch_bytes: 0,
        busy_retries: 0,
        rejected: HashMap::new(),
        avoid: None,
    });
    assert_eq!(
        scheduler
            .next(&mut nodes, true, now)
            .unwrap()
            .unwrap()
            .retry,
        Some(0)
    );
}
fn top5_request() -> ScreenTop5Batch {
    ScreenTop5Batch {
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        warmup_days: 5,
        horizon: 5,
        items: [9, 3, 6, 1]
            .map(|id| (id, "[steps]\noutput='close'".into()))
            .to_vec(),
    }
}

fn top5_reply(batch: &ScreenTop5Batch) -> ScreenTop5Output {
    ScreenTop5Output {
        eval_config_hash: "a".repeat(64),
        horizon: batch.horizon,
        items: batch
            .items
            .iter()
            .map(|(id, expr)| qsuite_factor_types::eval::Top5Screen {
                factor_id: *id,
                expr_hash: qsuite_factor::check_factor(
                    &qsuite_factor::FactorSpec::parse_toml(expr).unwrap(),
                )
                .unwrap()
                .expr_hash,
                ann_excess: None,
                ir: Some(2.8),
                one_sided_turnover: None,
            })
            .collect(),
    }
}

#[test]
fn top5_rejects_invalid_input_ranges_and_misaligned_results() {
    let mut bad = top5_request();
    bad.items[3].0 = bad.items[0].0;
    assert!(matches!(
        Input::new(ComputeRequest::ScreenTop5(bad), None),
        Err(ProtoError::Invalid("invalid or duplicate Top 5% input"))
    ));
    let batch = top5_request();
    let out = top5_reply(&batch);
    let input = Input::new(ComputeRequest::ScreenTop5(batch), None).unwrap();
    assert_eq!(input.units(1..4), 3);
    let valid = |range, out| {
        input
            .validate(range, &ComputeResponse::Top5Screened(out))
            .is_ok()
    };
    assert!(valid(0..4, out.clone()));
    assert!(!valid(1..4, out.clone()));
    assert!(!valid(1..5, out.clone()));
    let mut wrong = out.clone();
    wrong.items.swap(0, 1);
    assert!(!valid(0..4, wrong));
    let mut wrong = out.clone();
    wrong.items[1].factor_id = wrong.items[0].factor_id;
    assert!(!valid(0..4, wrong));
    let mut wrong = out.clone();
    wrong.items[1].expr_hash.clear();
    assert!(!valid(0..4, wrong));
    let mut wrong = out.clone();
    wrong.items[0].ann_excess = Some(f64::NAN);
    assert!(!valid(0..4, wrong));
    assert!(!valid(
        0..4,
        ScreenTop5Output {
            horizon: 10,
            ..out.clone()
        }
    ));
    assert!(!valid(
        0..4,
        ScreenTop5Output {
            eval_config_hash: String::new(),
            ..out
        }
    ));
}

#[test]
fn split_top5_requests_transfer_only_the_submitted_part_of_the_forecast() {
    let (_dir, c) = cluster();
    let (id, mut backend) = task_backend(&c);
    let input = Input::new(ComputeRequest::ScreenTop5(top5_request()), None).unwrap();
    backend.report_supply(ComputeKind::ScreenTop5, 4, 4);
    let full = c.demand_snapshot().forecast_core_secs;
    assert_eq!(full, 0.6);
    for (bid, range) in [(1, 0..2), (2, 2..4)] {
        let half = Input::new(input.slice(range), None).unwrap();
        c.scheduler
            .lock()
            .unwrap()
            .submit(batch(id, bid, Arc::new(half)), TaskPriority::Normal);
        let pending = c.demand_snapshot();
        assert_eq!(pending.unassigned, full / 2.);
        assert_eq!(
            pending.forecast_core_secs,
            if bid == 1 { full / 2. } else { 0. }
        );
        c.scheduler.lock().unwrap().batches.remove(&bid);
    }
    assert_eq!(c.demand_snapshot().scalable_core_secs(), 0.);
}

#[tokio::test]
async fn top5_stream_orders_shards_and_accounts_separately_from_seeds() {
    let (_dir, c) = cluster();
    let (task_id, mut backend) = task_backend(&c);
    let mut local = attach(&c, 1);
    let mut remote = attach(&c, 2);
    backend.report_supply(ComputeKind::ScreenTop5, 4, 4);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.6);
    let run = tokio::task::spawn_blocking(move || {
        let mut ids = Vec::new();
        backend
            .execute_request_stream(
                RequestStream::Request {
                    req: ComputeRequest::ScreenTop5(top5_request()),
                    max_chunk_items: Some(2),
                },
                &AtomicBool::new(false),
                &mut |_, range, response| {
                    let ComputeResponse::Top5Screened(out) = response? else {
                        panic!()
                    };
                    assert_eq!(range, ids.len()..ids.len() + 2);
                    ids.extend(out.items.into_iter().map(|item| item.factor_id));
                    Ok(StreamDecision::Continue)
                },
            )
            .unwrap();
        ids
    });
    let mut replies = Vec::new();
    for (worker, rx) in [(1, &mut local), (2, &mut remote)] {
        let Some((_, WsMessage::Binary(data))) =
            timeout(Duration::from_secs(3), rx.recv()).await.unwrap()
        else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::ScreenTop5(part),
            ..
        } = MasterToWorker::decode(&data).unwrap()
        else {
            panic!()
        };
        assert_eq!(part.items.len(), 2);
        assert_eq!((part.horizon, part.warmup_days), (5, 5));
        replies.push((
            worker,
            req_id,
            ComputeResponse::Top5Screened(top5_reply(&part)),
        ));
    }
    let queued = c.demand_snapshot();
    assert_eq!(queued.forecast_core_secs, 0.);
    assert_eq!(queued.scalable_core_secs(), 0.6);
    for (worker, req_id, response) in replies.into_iter().rev() {
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&worker)
            .unwrap()
            .pending
            .remove(&req_id)
            .unwrap();
        let stats = ChunkExecStats {
            compute_core_secs: 1.,
            completed_units: response.completed_units(0),
            ..Default::default()
        };
        pending.reply.send((Ok(response), stats)).unwrap();
        c.changed();
    }
    assert_eq!(
        timeout(Duration::from_secs(3), run).await.unwrap().unwrap(),
        [9, 3, 6, 1]
    );
    let s = ComputeScheduler::load(&c.pool).unwrap();
    assert_eq!(s.costs["ScreenTop5"].sample_count, 2);
    assert!(!s.costs.contains_key("EvalSeeds"));
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=? AND last_run_epoch=1",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total, 2.);
}

#[tokio::test]
async fn seed_stream_recycles_bytes_and_cancels_outstanding_work() {
    let (_dir, c) = cluster();
    let mut one = attach(&c, 1);
    let mut two = attach(&c, 2);
    let cancel_source = CancelSource::new();
    c.pool
        .write_tx(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO tasks(task_id, kind, title, priority, status, run_epoch, created_at, enqueued_at, updated_at)
                 VALUES(1, 'segment_eval', 'seg-eval', 2, 'running', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                [],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let mut backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::SegmentLgbmEval(1, 1, 1),
        cancel_source.subscribe(),
        Arc::default(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let run = tokio::task::spawn_blocking({
        let stop = cancel_source.flag_arc();
        let c = c.clone();
        move || {
            backend.execute_request_stream(
                RequestStream::Request {
                    req: seeds(200),
                    max_chunk_items: Some(2),
                },
                &stop,
                &mut |_, range, out| {
                    let _ = out?;
                    let s = c.scheduler.lock().unwrap();
                    let b = s.batches.values().next().unwrap();
                    assert!(b.streaming);
                    if range == (0..2) {
                        assert!(b.buffered_result_bytes > 0);
                        assert!(b.bytes > b.input.bytes);
                    } else {
                        assert_eq!(b.buffered_result_bytes, 0);
                        assert_eq!(b.bytes, b.input.bytes);
                    }
                    tx.send((range, b.batch_id)).unwrap();
                    Ok(StreamDecision::Continue)
                },
            )
        }
    });
    let (first, a) = request(&mut one).await;
    let (second, b) = request(&mut two).await;
    assert_eq!(a, [0, 1]);
    assert_eq!(b, [2, 3]);
    reply(&c, 2, second, &b, None);
    let (third, items) = request(&mut two).await;
    assert!(items[0] > 3);
    assert!(rx.try_recv().is_err());
    reply(&c, 1, first, &a, None);
    let (range, id) = timeout(Duration::from_secs(3), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(range, 0..2);
    assert_eq!(rx.recv().await.unwrap(), (2..4, id));
    let mut updates = c.updates();
    timeout(Duration::from_secs(3), async {
        loop {
            {
                let s = c.scheduler.lock().unwrap();
                let batch = &s.batches[&id];
                if batch.bytes == batch.input.bytes {
                    assert_eq!(batch.buffered_result_bytes, 0);
                    assert_eq!(s.costs["EvalSeeds"].sample_count, 2);
                    break;
                }
            }
            updates.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    assert!(c.nodes.lock().unwrap()[&2].pending.contains_key(&third));
    cancel_source.cancel();
    assert!(matches!(
        timeout(Duration::from_secs(3), run).await.unwrap().unwrap(),
        Err(ProtoError::Cancelled)
    ));
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
}

#[test]
fn gru_idle_device_order_and_explicit_routing() {
    use qsuite_factor_types::gru::{DevicePreference as D, GruBackendCapability as B};
    for (device, gpu, expected) in [
        (D::Auto, B::Cuda, 3),
        (D::Auto, B::Cpu, 2),
        (D::Metal, B::Cuda, 2),
        (D::Cuda, B::Cuda, 3),
    ] {
        let mut s = ComputeScheduler::default();
        let (cpu, _cpu) = node(1, 64);
        let (mut metal, _metal) = node(2, 8);
        let (mut cuda, _cuda) = node(3, 1);
        metal.hello.capabilities.gru_backend = B::Metal;
        cuda.hello.capabilities.gru_backend = gpu;
        let mut nodes = BTreeMap::from([(1, cpu), (2, metal), (3, cuda)]);
        nodes.get_mut(&1).unwrap().hello.capabilities.gru_backend = B::Cpu;
        let request = ComputeRequest::RunGruTrain(RunGruTrainRequest {
            diagnose_cne5: false,
            eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: device,
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        });
        s.submit(
            batch(1, 1, Arc::new(Input::new(request, None).unwrap())),
            TaskPriority::Normal,
        );
        assert_eq!(
            s.next(&mut nodes, true, Instant::now())
                .unwrap()
                .unwrap()
                .worker,
            expected
        );
    }
}

#[tokio::test]
async fn register_local_does_not_spawn_or_write_config_after_shutdown() {
    let (_d, c) = cluster();
    let mut listeners = c.serve().await.unwrap();
    let guard = c.child.lock().await;
    let shutdown = tokio::spawn({
        let c = c.clone();
        async move {
            c.shutdown().await;
        }
    });
    while c.is_serving() {
        tokio::task::yield_now().await;
    }
    let waiter = tokio::spawn({
        let c = c.clone();
        async move { c.register_local(&AtomicBool::new(false)).await }
    });
    tokio::task::yield_now().await;
    drop(guard);
    shutdown.await.unwrap();
    listeners.shutdown().await;
    assert!(matches!(waiter.await.unwrap(), Err(ProtoError::Cancelled)));
    assert!(!c.local_config_path.exists());
    assert!(c.local_addr.lock().unwrap().is_none());
    assert!(matches!(
        c.register_local(&AtomicBool::new(false)).await,
        Err(ProtoError::Cancelled)
    ));
    assert!(!c.local_config_path.exists());
}

#[test]
fn streaming_backpressure_never_deadlocks_nested_batch_on_same_workload() {
    let mut s = ComputeScheduler::default();
    let (n, _rx) = node(1, 4);
    let mut nodes = BTreeMap::from([(1, n)]);
    let mut outer = batch(7, 1, Arc::new(Input::new(seeds(20), None).unwrap()));
    outer.task_id = WorkloadId::BackgroundTask(7);
    outer.streaming = true;
    outer.backpressure_paused = true;
    s.submit(outer, TaskPriority::Normal);

    let mut nested = batch(7, 2, Arc::new(Input::new(seeds(2), None).unwrap()));
    nested.task_id = WorkloadId::BackgroundTask(7);
    nested.streaming = false;
    s.submit(nested, TaskPriority::Normal);

    let now = Instant::now();
    let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice.batch, 2);

    // Even before outer hits backpressure, non-streaming nested child batch is prioritized.
    s.batches.get_mut(&1).unwrap().backpressure_paused = false;
    let choice2 = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(choice2.batch, 2);
}

#[test]
fn long_indivisible_compute_deadlines_exceed_300s_and_run_gru_is_serial() {
    let mut s = ComputeScheduler::default();
    let (n, _rx) = node(1, 16);
    let mut nodes = BTreeMap::from([(1, n)]);
    let start: qsuite_core::TradeDate = "2023-01-03".parse().unwrap();
    let end: qsuite_core::TradeDate = "2025-01-03".parse().unwrap();

    let mut gru_eval = qsuite_eval::EvalConfig::new(start);
    gru_eval.end = Some(end);
    let gru_req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
        diagnose_cne5: false,
        eval: gru_eval.clone(),
        gru_config: Default::default(),
        extra_factors: vec![],
        device_preference: qsuite_factor_types::gru::DevicePreference::Cpu,
        fingerprint: None,
        factor_set_slices: vec![],
        fold_index_offset: 0,
    });
    let expected_units = gru_req.estimated_units();
    let gru_in = Arc::new(Input::new(gru_req, None).unwrap());
    assert_eq!(gru_in.work_units, expected_units);
    assert_eq!(gru_in.max_parallelism, expected_units);
    assert!(gru_in.work_units > 1);
    let units = gru_in.work_units;
    let mut gru_b = batch(10, 10, gru_in);
    let gru_key = (
        10,
        ForecastScope::Default,
        "RunGruTrain".to_owned(),
        ComputeDemandSpec::for_kind(ComputeKind::RunGruTrain).key(),
    );
    s.forecasts.insert(
        gru_key.clone(),
        SupplyForecast::legacy(
            10,
            gru_b.run_epoch,
            ComputeKind::RunGruTrain,
            2 * units,
            2,
            Instant::now() + Duration::from_secs(60),
        ),
    );
    gru_b.task_id = WorkloadId::GruRun(10);
    s.submit(gru_b, TaskPriority::Normal);
    let remaining = s.forecasts[&gru_key].clone();
    assert_eq!(remaining.units, units);
    assert_eq!(remaining.max_parallelism, 1);

    let now = Instant::now();
    let c = s.next(&mut nodes, true, now).unwrap().unwrap();
    let a = s.charge(c, &nodes[&1], 1, 1, now);
    assert_eq!(a.load.occupancy, Occupancy::CpuTraining);
    assert_eq!(a.load.threads, 16);
    assert!(a.deadline >= now + Duration::from_secs(7200));

    // Explicit GPU preference remains serial / 1 host thread.
    let gpu_req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
        diagnose_cne5: false,
        eval: gru_eval.clone(),
        gru_config: Default::default(),
        extra_factors: vec![],
        device_preference: qsuite_factor_types::gru::DevicePreference::Cuda,
        fingerprint: None,
        factor_set_slices: vec![],
        fold_index_offset: 0,
    });
    let gpu_in = Arc::new(Input::new(gpu_req, None).unwrap());
    assert_eq!(gpu_in.max_parallelism, 1);
    let (mut gpu_n, _gpu_rx) = node(2, 16);
    gpu_n.hello.capabilities.gru_backend = qsuite_worker_proto::GruBackendCapability::Cuda;
    let mut gpu_nodes = BTreeMap::from([(2, gpu_n)]);
    let mut gpu_s = ComputeScheduler::default();
    gpu_s.submit(batch(12, 12, gpu_in), TaskPriority::Normal);
    let c_gpu = gpu_s.next(&mut gpu_nodes, true, now).unwrap().unwrap();
    let a_gpu = gpu_s.charge(c_gpu, &gpu_nodes[&2], 3, 3, now);
    assert_eq!(a_gpu.load.occupancy, Occupancy::Serial);
    assert_eq!(a_gpu.load.threads, 1);

    let comb_req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: Some(end),
        eval_template: gru_eval,
        combine_config: Default::default(),
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    });
    let comb_in = Arc::new(Input::new(comb_req, None).unwrap());
    assert!(comb_in.work_units > 1);
    let mut comb_b = batch(11, 11, comb_in);
    comb_b.task_id = WorkloadId::CombineRun(11);
    s.submit(comb_b, TaskPriority::Normal);
    let c2 = s.next(&mut nodes, true, now).unwrap().unwrap();
    let a2 = s.charge(c2, &nodes[&1], 2, 2, now);
    assert!(a2.deadline >= now + Duration::from_secs(3600));
}

#[tokio::test]
async fn draining_rejected_retries_immediately_without_burning_failure_budget() {
    let (_d, c) = cluster();
    let mut w1 = attach(&c, 1);
    let mut w2 = attach(&c, 2);
    let mut backend = backend(&c);
    let serve = async {
        for i in 0..5 {
            let (id, rx) = if i % 2 == 0 {
                (1, &mut w1)
            } else {
                (2, &mut w2)
            };
            let (req_id, items) = request(rx).await;
            reply(&c, id, req_id, &items, Some(ProtoError::DrainingRejected));
        }
        let (req_id, items) = request(&mut w2).await;
        reply(&c, 2, req_id, &items, None);
    };
    let (out, ()) = timeout(Duration::from_secs(3), async {
        tokio::join!(backend.compute(seeds(1), None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(out, Ok(ComputeResponse::SeedsEvaluated(_))));
}

#[test]
fn many_concurrent_factor_evals_share_one_wfq_flow_and_do_not_starve_high_task() {
    let mut s = ComputeScheduler::default();
    let (n, _rx) = node(1, 1);
    let mut nodes = BTreeMap::from([(1, n)]);
    let input = Arc::new(Input::new(seeds(10000), None).unwrap());
    s.submit(batch(1, 1, input.clone()), TaskPriority::High);
    for seq in 1..=32u64 {
        let mut b = batch(0, 100 + seq, input.clone());
        b.task_id = WorkloadId::FactorEval(seq);
        s.submit(b, TaskPriority::Normal);
    }
    let mut high_count = 0usize;
    let mut eval_count = 0usize;
    for i in 1..=600u64 {
        let now = Instant::now();
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        let a = s.charge(choice, &nodes[&1], i, i, now);
        match s.batches[&a.batch_id].task_id {
            WorkloadId::SeedRun(1) => high_count += 1,
            WorkloadId::FactorEval(_) => eval_count += 1,
            other => panic!("unexpected workload {other:?}"),
        }
        assert!(s.settle(
            &a,
            ChunkExecStats {
                compute_core_secs: 4.,
                ..Default::default()
            },
            true,
            true
        ));
    }
    // High (weight=4) vs shared FactorEvalPool (weight=2) => 2:1 ratio (~400 vs ~200).
    assert!(high_count >= 390, "high={high_count}, eval={eval_count}");
    assert!(eval_count <= 210, "high={high_count}, eval={eval_count}");
}

#[tokio::test]
async fn cuda_gru_fails_fast_when_only_cpu_cloud_specs_configured() {
    let (_d, c) = cluster();
    c.set_local_enabled(false);
    c.cloud_enabled.store(true, Ordering::Release);
    let _cpu = attach(&c, 2);
    let mut backend = backend(&c);
    let req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
        diagnose_cne5: false,
        eval: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        gru_config: Default::default(),
        extra_factors: vec![],
        device_preference: qsuite_factor_types::gru::DevicePreference::Cuda,
        fingerprint: None,
        factor_set_slices: vec![],
        fold_index_offset: 0,
    });
    assert!(matches!(
        backend.compute(req, None).await,
        Err(ProtoError::CapabilityUnavailable(_))
    ));
}

#[test]
fn active_task_ids_tracks_all_task_kinds_and_retire_waits_for_inflight() {
    let (_d, c) = cluster();
    let mut remote = attach(&c, 2);
    let (reply_tx, _reply_rx) = oneshot::channel();
    c.nodes.lock().unwrap().get_mut(&2).unwrap().pending.insert(
        77,
        Pending {
            cancel_requested: false,
            sampled: false,
            load: Some(Load {
                estimate: 100.,
                threads: 1,
                occupancy: Occupancy::Serial,
                report_seq: 0,
            }),
            progress_tx: None,
            workload: WorkloadId::GruRun(42),
            reply: reply_tx,
        },
    );
    let snap = c.snapshot();
    assert!(snap.workers[0].active_jobs.is_empty());
    assert!(snap.workers[0].active_task_ids.contains(&42));

    c.retire_worker(2);
    assert_eq!(c.snapshot().workers[0].state, WorkerState::Draining);
    // retire_worker must NOT send bounded Drain frame while in-flight work is running.
    assert!(remote.try_recv().is_err());
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .complete(77, c.grace);
    let (_, WsMessage::Binary(frame)) = remote.try_recv().unwrap() else {
        panic!("expected Drain frame after last request completes")
    };
    assert!(matches!(
        MasterToWorker::decode(&frame).unwrap(),
        MasterToWorker::Drain { .. }
    ));
}

#[tokio::test]
async fn screen_passthrough_respects_zero_and_tight_dedup_cache_budget() {
    struct SingleRepProvider;
    impl ScreenShardProvider for SingleRepProvider {
        fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
            None
        }
        fn full_ids(&self, _shard_id: u32, _range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(vec![1])
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _max_expanded_bytes: usize,
            _max_blob_bytes: usize,
            _stop: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            let mut blobs = Vec::new();
            let d = "2024-01-01".parse().unwrap();
            let fp = qsuite_factor_types::eval::FactorFingerprint {
                fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
                data_latest_date: d,
                start_date: d,
                end_date: d,
                universe: "all-stock".into(),
                neutralize: qsuite_eval::NeutralizeMode::None,
                sample_days: 1,
                security_count: 4,
                coverage_ratio: 1.0,
                data: vec![1, 2, -2, -1],
            };
            Ok((
                ids.len(),
                ScreenRepChunk {
                    reps: vec![WireCurationRep {
                        factor_id: ids[0],
                        fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
                    }],
                    blobs,
                },
            ))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut w = attach(&c, 2);
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n2 = nodes.get_mut(&2).unwrap();
        n2.hello.dedup_cache_limit_mb = 0;
    }
    let mut backend = backend(&c);
    let job = tokio::task::spawn_blocking(move || {
        let stop = AtomicBool::new(false);
        let req = LogicalScreenRequest {
            domain: "curation".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![LogicalScreenShard {
                shard_id: 0,
                total_shards: 1,
                probe_base_revision: Some(99),
                target_revision: 99,
                representative_count: 1,
                estimated_bytes: 1024,
            }],
            candidates: vec![],
            candidate_blobs: vec![],
        };
        backend
            .execute_screen_stream(req, &SingleRepProvider, &stop, &mut |_| {
                Ok(StreamDecision::Continue)
            })
            .unwrap();
    });
    let Some((_, WsMessage::Binary(frame))) = w.recv().await else {
        panic!()
    };
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::CurateScreen(b),
        ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!()
    };
    // Zero cache budget uses passthrough Frame with new_revision == 0 (never polluting buckets).
    assert_eq!(b.scope, ScreenScope::Frame);
    assert_eq!(b.new_revision, 0);
    reply_screen(
        &c,
        2,
        req_id,
        CurateScreenOutput::Screened {
            comparisons: 1,
            matches: vec![],
        },
    );
    job.await.unwrap();
    assert!(c.screen_revisions.lock().unwrap().is_empty());
}

#[test]
fn short_window_backtest_samples_do_not_skew_ema() {
    let mut s = ComputeScheduler::default();
    // 1. Cold full-range backtest (1212 trading days, 69.27s -> 0.05715 s/day) updates EMA cleanly.
    assert!(s.sample(
        ComputeKind::RunBacktest,
        ChunkExecStats {
            compute_core_secs: 69.27,
            completed_units: 1212,
            ..Default::default()
        },
    ));
    let baseline = s.unit(ComputeKind::RunBacktest);
    assert_eq!(s.costs["RunBacktest"].sample_count, 1);
    assert!((baseline - (0.9 * 0.05 + 0.1 * (69.27 / 1212.0))).abs() < 1e-9);

    // 2. Repeated 5-day and 30-day smoke probes with high fixed warmup/lookback cost are ignored.
    for (days, secs) in [(5, 4.71), (5, 5.20), (20, 6.0), (59, 9.0)] {
        assert!(!s.sample(
            ComputeKind::RunBacktest,
            ChunkExecStats {
                compute_core_secs: secs,
                completed_units: days,
                ..Default::default()
            },
        ));
    }
    assert_eq!(s.costs["RunBacktest"].sample_count, 1);
    assert!((s.unit(ComputeKind::RunBacktest) - baseline).abs() < 1e-12);
    let demand_1212 = 1212.0 * s.unit(ComputeKind::RunBacktest);
    assert!(
        (55.0..75.0).contains(&demand_1212),
        "unexpected demand forecast {demand_1212}"
    );

    // 3. Even an extreme >= 60-day outlier (20x baseline) is clamped to 4x EMA so EMA moves <= +30%.
    assert!(s.sample(
        ComputeKind::RunBacktest,
        ChunkExecStats {
            compute_core_secs: 60.0 * baseline * 20.0,
            completed_units: 60,
            ..Default::default()
        },
    ));
    let after_outlier = s.unit(ComputeKind::RunBacktest);
    assert_eq!(s.costs["RunBacktest"].sample_count, 2);
    assert!((after_outlier - baseline * 1.3).abs() < 1e-9);
}

#[test]
fn run_backtest_cost_version_v3_ignores_legacy_v2_and_cold_starts_from_0_05() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePool::open_with_init(
        dir.path().join("scheduler.db"),
        &Default::default(),
        2,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    pool.write_tx(|tx| {
        tx.execute(
            "INSERT INTO compute_cost_stats
                (compute_kind, cost_version, work_unit, sample_count, ema_core_secs_per_unit, updated_at)
             VALUES ('RunBacktest', 2, 'trading_day', 40, 1.0, '2026-12-01T00:00:00Z')",
            [],
        )
    })
    .unwrap();

    let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    let cluster = WorkerCluster::new(&cfg, pool.clone(), Arc::default()).unwrap();
    {
        let s = cluster.scheduler.lock().unwrap();
        assert!((s.unit(ComputeKind::RunBacktest) - 0.05).abs() < 1e-12);
        assert!(!s.costs.contains_key("RunBacktest"));
    }

    cluster.record(
        ComputeKind::RunBacktest,
        &[ChunkExecStats {
            compute_core_secs: 4.0,
            completed_units: 200,
            ..Default::default()
        }],
        None,
        0.0,
    );

    let rows: Vec<(i64, i64, f64)> = pool
        .read()
        .prepare(
            "SELECT cost_version, sample_count, ema_core_secs_per_unit
             FROM compute_cost_stats
             WHERE compute_kind='RunBacktest'
             ORDER BY cost_version",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, 2);
    assert_eq!(rows[0].1, 40);
    assert!((rows[0].2 - 1.0).abs() < 1e-12);
    let expected_v3 = 0.9 * 0.05 + 0.1 * (4.0 / 200.0);
    assert_eq!(rows[1].0, 3);
    assert_eq!(rows[1].1, 1);
    assert!((rows[1].2 - expected_v3).abs() < 1e-12);

    let reloaded = ComputeScheduler::load(&pool).unwrap();
    assert!((reloaded.unit(ComputeKind::RunBacktest) - rows[1].2).abs() < 1e-12);
    assert_eq!(reloaded.costs["RunBacktest"].cost_version, 3);
    assert_eq!(reloaded.costs["RunBacktest"].sample_count, 1);
}

#[test]
fn gru_eval_buckets_and_lgbm_folds_learn_independently() {
    let mut s = ComputeScheduler::default();
    let buckets = [
        CostBucket::GruPrepare,
        CostBucket::GruEvaluate,
        CostBucket::GruScreen,
        CostBucket::GruExact,
        CostBucket::LgbmFold,
    ];
    for (i, bucket) in buckets.iter().copied().enumerate() {
        let previous = buckets.map(|b| s.unit(b));
        assert!(s.sample(
            bucket,
            ChunkExecStats {
                completed_units: 20,
                compute_core_secs: 200.,
                ..Default::default()
            }
        ));
        for (j, b) in buckets.iter().copied().enumerate() {
            assert_eq!((previous[j] - s.unit(b)).abs() > 1e-10, i == j);
        }
        assert!((s.unit(bucket) - (0.9 * previous[i] + 1.)).abs() < 1e-10);
    }
    assert_eq!(s.costs["EvalCombine.Fold"].work_unit, "fold");
    assert_eq!(s.costs["EvalGru.Screen"].work_unit, "comparison");
    assert_eq!(
        s.unit(ComputeKind::RankCorrelation),
        s.unit(CostBucket::GruExact)
    );
    assert_ne!(
        s.unit(ComputeKind::RankCorrelation),
        s.unit(ComputeKind::EvalGru)
    );
    assert_eq!(s.costs.len(), 5);
}

#[tokio::test]
async fn ordered_gru_stream_runs_12_concurrent_trials_and_delivers_in_order_with_early_stop() {
    struct TestGruSource {
        total: usize,
    }
    impl OrderedRequestSource for TestGruSource {
        fn len(&self) -> usize {
            self.total
        }
        fn kind(&self) -> ComputeKind {
            ComputeKind::PrepareSeedEval
        }
        fn item_spec(&self, _index: usize) -> OrderedItemSpec {
            OrderedItemSpec {
                kind: ComputeKind::PrepareSeedEval,
                work_units: 2,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            }
        }
        fn build_request(&mut self, index: usize) -> Result<ComputeRequest, ProtoError> {
            Ok(ComputeRequest::PrepareSeedEval(PrepareSeedEvalRequest {
                segment_start: "2024-01-01".parse().unwrap(),
                segment_end: None,
                universe: qsuite_eval::UniverseSpec::AllStock,
                scope_universe: None,
                benchmark: "000300.SH".parse().unwrap(),
                min_list_days: index,
                neutralize: qsuite_eval::NeutralizeMode::None,
                exec_price: qsuite_eval::ExecPriceMode::Open,
                fee_bps: 0.0,
                custom_head: None,
                periods_per_year: None,
            }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut workers: Vec<(u64, mpsc::UnboundedReceiver<Outbound>)> =
        (2..=13).map(|id| (id, attach(&c, id))).collect();
    let (task_id, mut backend) = task_backend(&c);
    let run_epoch: i64 = c
        .pool
        .read()
        .query_row(
            "SELECT run_epoch FROM tasks WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    c.forecast(SupplyForecast::legacy(
        task_id,
        run_epoch,
        ComputeKind::PrepareSeedEval,
        32,
        32,
        Instant::now() + Duration::from_secs(600),
    ));

    let delivered_order = Arc::new(Mutex::new(Vec::<usize>::new()));
    let progress_seen = Arc::new(Mutex::new(Vec::<(usize, Option<f64>)>::new()));
    let cancel_source = CancelSource::new();
    let job = tokio::task::spawn_blocking({
        let delivered_order = delivered_order.clone();
        let progress_seen = progress_seen.clone();
        let stop = cancel_source.flag_arc();
        move || {
            let mut source = TestGruSource { total: 32 };
            let mut on_prog = |idx: usize, p: KernelProgress| {
                progress_seen.lock().unwrap().push((idx, p.fraction));
            };
            backend.execute_request_stream(
                RequestStream::Ordered {
                    source: &mut source,
                    on_progress: Some(&mut on_prog),
                },
                &stop,
                &mut |_, range, res| {
                    assert!(res.is_ok());
                    delivered_order.lock().unwrap().push(range.start);
                    if range.start == 2 {
                        Ok(StreamDecision::Stop)
                    } else {
                        Ok(StreamDecision::Continue)
                    }
                },
            )
        }
    });

    // Barrier: all 12 distinct workers MUST receive a request concurrently (> PER_TASK = 8!).
    let mut inflight = Vec::new();
    for (wid, rx) in &mut workers {
        let Some((_, WsMessage::Binary(frame))) = timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("expected 12 concurrent ordered stream items")
        else {
            panic!()
        };
        let MasterToWorker::Request {
            req_id,
            payload: ComputeRequest::PrepareSeedEval(r),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!()
        };
        inflight.push((*wid, req_id, r.min_list_days));
    }
    assert_eq!(inflight.len(), 12);

    // Emit progress on item 0 and verify Load::remaining reduces using progress_fraction.
    let (w0, r0, _) = inflight
        .iter()
        .find(|(_, _, idx)| *idx == 0)
        .cloned()
        .unwrap();
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&w0).unwrap();
        n.telemetry.report_seq += 1;
        n.telemetry.request_running_ms.insert(r0, 100);
        n.telemetry.request_progress.insert(r0, 0.5);
        let p = n.pending.get(&r0).unwrap();
        let load = p.load.unwrap();
        let (rem, running, waiting) = load.remaining(n, r0);
        assert!(running && !waiting);
        assert!(rem <= load.estimate * 0.5 + 1e-6);
        let _ = p.progress_tx.as_ref().unwrap().send(KernelProgress {
            stage: Some("gru_training".into()),
            done: 1,
            total: 2,
            line: "折 1/2".into(),
            fraction: Some(0.5),
        });
    }

    // Reply out of order: items 1 and 2 finish BEFORE item 0 (late head).
    let finish = |c: &WorkerCluster, wid: u64, req_id: u64, core_secs: f64| {
        let mut nodes = c.nodes.lock().unwrap();
        let p = nodes.get_mut(&wid).unwrap().complete(req_id, 1).unwrap();
        let d = "2024-01-01".parse().unwrap();
        let _ = p.reply.send((
            Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                eval: qsuite_eval::EvalConfig::new(d),
                resolved_end: d,
                eval_config_hash: "e".into(),
                fp_config_hash: "f".into(),
                panel_scope: "p".into(),
                calendar_dates: vec![],
            })),
            ChunkExecStats {
                compute_core_secs: core_secs,
                completed_units: 1,
                ..Default::default()
            },
        ));
        c.updates.send_replace(());
    };
    for target_idx in [1usize, 2usize] {
        let (wid, req_id, _) = inflight
            .iter()
            .find(|(_, _, idx)| *idx == target_idx)
            .cloned()
            .unwrap();
        finish(&c, wid, req_id, 1.5);
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(delivered_order.lock().unwrap().is_empty());

    // Now finish late head t0 -> items 0, 1, 2 delivered in strict order and StreamDecision::Stop fires!
    finish(&c, w0, r0, 2.0);
    timeout(Duration::from_secs(3), job)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(*delivered_order.lock().unwrap(), vec![0, 1, 2]);
    assert!(c.scheduler.lock().unwrap().batches.is_empty());
    assert!(
        progress_seen
            .lock()
            .unwrap()
            .iter()
            .any(|&(idx, frac)| idx == 0 && frac == Some(0.5))
    );
}

#[test]
fn refresh_fingerprints_streams_and_slices_like_compute_fingerprints() {
    let mut eval = qsuite_eval::EvalConfig::new("2024-01-01".parse().unwrap());
    eval.end = Some("2024-01-10".parse().unwrap());
    let req = ComputeRequest::RefreshFingerprints(RefreshFingerprintsBatch {
        eval,
        fp: qsuite_eval::FingerprintConfig::default(),
        warmup_days: 0,
        items: (0..10).map(|i| (i, format!("f{i}"))).collect(),
    });
    assert_eq!(request_stream_len(&req), Some(10));
    let input = Input::new(req.clone(), None).unwrap();
    assert_eq!(input.len(), 10);
    let sliced = slice_request_range(&req, 2..5);
    assert_eq!(request_stream_len(&sliced), Some(3));
    let parts = split_compute_request(req, &[1, 1]);
    assert_eq!(parts.len(), 2);
}

#[tokio::test]
async fn ordered_gru_stream_uses_effective_threads_for_multi_thread_workers() {
    struct TestSource(usize);
    impl OrderedRequestSource for TestSource {
        fn len(&self) -> usize {
            self.0
        }
        fn kind(&self) -> ComputeKind {
            ComputeKind::PrepareSeedEval
        }
        fn item_spec(&self, _index: usize) -> OrderedItemSpec {
            OrderedItemSpec {
                kind: ComputeKind::PrepareSeedEval,
                work_units: 2,
                max_parallelism: 1,
                requires_lightgbm: false,
                device_preference: None,
                required_gru_backend: None,
                required_target_abi: None,
            }
        }
        fn build_request(&mut self, index: usize) -> Result<ComputeRequest, ProtoError> {
            Ok(ComputeRequest::PrepareSeedEval(PrepareSeedEvalRequest {
                segment_start: "2024-01-01".parse().unwrap(),
                segment_end: None,
                universe: qsuite_eval::UniverseSpec::AllStock,
                scope_universe: None,
                benchmark: "000300.SH".parse().unwrap(),
                min_list_days: index,
                neutralize: qsuite_eval::NeutralizeMode::None,
                exec_price: qsuite_eval::ExecPriceMode::Open,
                fee_bps: 0.0,
                custom_head: None,
                periods_per_year: None,
            }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    // 3 remote workers x 4 effective threads = 12 slots.
    let mut workers = Vec::new();
    for id in 2..=4 {
        let (n, rx) = node(id, 4);
        c.nodes.lock().unwrap().insert(id, n);
        workers.push((id, rx));
    }
    let (_task_id, mut backend) = task_backend(&c);
    let cancel_source = CancelSource::new();
    let job = tokio::task::spawn_blocking({
        let stop = cancel_source.flag_arc();
        move || {
            let mut source = TestSource(24);
            backend.execute_request_stream(
                RequestStream::Ordered {
                    source: &mut source,
                    on_progress: None,
                },
                &stop,
                &mut |_, range, res| {
                    assert!(res.is_ok());
                    if range.start == 11 {
                        Ok(StreamDecision::Stop)
                    } else {
                        Ok(StreamDecision::Continue)
                    }
                },
            )
        }
    });

    // All 12 items (0..12) MUST dispatch concurrently without waiting for replies.
    let mut inflight = HashMap::<usize, (u64, u64)>::new();
    timeout(Duration::from_secs(3), async {
        loop {
            for (wid, rx) in &mut workers {
                while let Ok((_, WsMessage::Binary(frame))) = rx.try_recv() {
                    let MasterToWorker::Request {
                        req_id,
                        payload: ComputeRequest::PrepareSeedEval(r),
                        ..
                    } = MasterToWorker::decode(&frame).unwrap()
                    else {
                        panic!()
                    };
                    inflight.insert(r.min_list_days, (*wid, req_id));
                }
            }
            if inflight.len() >= 12 && (0..12).all(|i| inflight.contains_key(&i)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("expected 12 concurrent items (0..12) across 3x4-thread workers");
    assert!(inflight.len() >= 12);

    let d = "2024-01-01".parse().unwrap();
    for idx in 0..12 {
        let (wid, req_id) = inflight[&idx];
        let mut nodes = c.nodes.lock().unwrap();
        let p = nodes.get_mut(&wid).unwrap().complete(req_id, 1).unwrap();
        let _ = p.reply.send((
            Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                eval: qsuite_eval::EvalConfig::new(d),
                resolved_end: d,
                eval_config_hash: "e".into(),
                fp_config_hash: "f".into(),
                panel_scope: "p".into(),
                calendar_dates: vec![],
            })),
            ChunkExecStats {
                compute_core_secs: 1.0,
                completed_units: 1,
                ..Default::default()
            },
        ));
        c.updates.send_replace(());
    }
    timeout(Duration::from_secs(3), job)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn logical_screen_runs_multiple_shards_in_parallel_across_workers() {
    struct TwoShardProvider;
    impl ScreenShardProvider for TwoShardProvider {
        fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
            None
        }
        fn full_ids(&self, shard_id: u32, _range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
            Ok(vec![shard_id as i64 + 1])
        }
        fn load_reps(
            &self,
            ids: &[i64],
            _max_expanded_bytes: usize,
            _max_blob_bytes: usize,
            _stop: &AtomicBool,
        ) -> Result<(usize, ScreenRepChunk), ProtoError> {
            let mut blobs = Vec::new();
            let d = "2024-01-01".parse().unwrap();
            let reps = ids
                .iter()
                .map(|&factor_id| {
                    let fp = qsuite_factor_types::eval::FactorFingerprint {
                        fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp")
                            .unwrap(),
                        data_latest_date: d,
                        start_date: d,
                        end_date: d,
                        universe: "all-stock".into(),
                        neutralize: qsuite_eval::NeutralizeMode::None,
                        sample_days: 1,
                        security_count: 4,
                        coverage_ratio: 1.0,
                        data: vec![1, 2, -2, -1],
                    };
                    WireCurationRep {
                        factor_id,
                        fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
                    }
                })
                .collect();
            Ok((ids.len(), ScreenRepChunk { reps, blobs }))
        }
    }

    let (_dir, c) = cluster();
    c.set_local_enabled(false);
    let mut w2 = attach(&c, 2);
    let mut w3 = attach(&c, 3);
    let mut backend = backend(&c);
    let job = tokio::task::spawn_blocking(move || {
        let stop = AtomicBool::new(false);
        let req = LogicalScreenRequest {
            domain: "curation".into(),
            snapshot_ref: None,
            fp_config_hash: "fp".into(),
            expected_dims: Some((4, 1)),
            threshold: 0.5,
            fp: qsuite_eval::FingerprintConfig {
                sample_days: 1,
                coarse_margin: 0.0,
                low_coverage_fallback: 0.0,
            },
            include_intra_candidates: false,
            signed: false,
            shards: vec![
                LogicalScreenShard {
                    shard_id: 0,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 11,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
                LogicalScreenShard {
                    shard_id: 1,
                    total_shards: 2,
                    probe_base_revision: None,
                    target_revision: 22,
                    representative_count: 1,
                    estimated_bytes: 1024,
                },
            ],
            candidates: vec![],
            candidate_blobs: vec![],
        };
        let mut seen = Vec::new();
        backend
            .execute_screen_stream(req, &TwoShardProvider, &stop, &mut |chunk| {
                seen.push((chunk.shard_id, chunk.target_revision));
                Ok(StreamDecision::Continue)
            })
            .unwrap();
        seen
    });

    // Both distinct workers must receive a shard concurrently before either replies.
    let Some((_, WsMessage::Binary(f2))) = timeout(Duration::from_secs(3), w2.recv())
        .await
        .expect("worker 2 should receive a shard concurrently")
    else {
        panic!()
    };
    let Some((_, WsMessage::Binary(f3))) = timeout(Duration::from_secs(3), w3.recv())
        .await
        .expect("worker 3 should receive a shard concurrently")
    else {
        panic!()
    };
    let MasterToWorker::Request { req_id: r2, .. } = MasterToWorker::decode(&f2).unwrap() else {
        panic!()
    };
    let MasterToWorker::Request { req_id: r3, .. } = MasterToWorker::decode(&f3).unwrap() else {
        panic!()
    };
    reply_screen(
        &c,
        2,
        r2,
        CurateScreenOutput::Screened {
            comparisons: 1,
            matches: vec![],
        },
    );
    reply_screen(
        &c,
        3,
        r3,
        CurateScreenOutput::Screened {
            comparisons: 1,
            matches: vec![],
        },
    );
    let mut seen = job.await.unwrap();
    seen.sort();
    assert_eq!(seen, vec![(0, 11), (1, 22)]);
}

#[tokio::test]
async fn mining_job_supply_forecast_and_core_secs_accounting() {
    let (_dir, c) = cluster();
    let task = c
        .pool
        .write_tx(|tx| {
            TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Mining,
                "mining",
                Some(7),
                TaskPriority::Normal,
                None,
                "1",
            )?;
            TaskStore::claim_next_task_in(tx, 1, "2")
        })
        .unwrap()
        .unwrap();
    let task_id = task.task_id;
    let mut backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::MiningJob(task_id),
        watch::channel(false).1,
        Arc::default(),
    );
    backend.report_supply(ComputeKind::EvalCandidates, 4, 4);
    backend.report_supply(ComputeKind::CurateScreen, 2000, 16);
    assert!(c.demand_snapshot().forecast_core_secs > 0.0);
    backend.report_supply(ComputeKind::CurateScreen, 0, 0);
    backend.report_supply(ComputeKind::EvalCandidates, 0, 0);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.0);

    let mut local = attach(&c, 1);
    let serve = async {
        let Some((_, WsMessage::Binary(data))) =
            timeout(Duration::from_secs(2), local.recv()).await.unwrap()
        else {
            panic!();
        };
        let MasterToWorker::Request { req_id, .. } = MasterToWorker::decode(&data).unwrap() else {
            panic!();
        };
        let mut nodes = c.nodes.lock().unwrap();
        let pending = nodes.get_mut(&1).unwrap().complete(req_id, 1).unwrap();
        let _ = pending.reply.send((
            Ok(ComputeResponse::CurationScreened(
                CurateScreenOutput::Screened {
                    comparisons: 4,
                    matches: vec![],
                },
            )),
            ChunkExecStats {
                compute_core_secs: 2.5,
                completed_units: 4,
                ..Default::default()
            },
        ));
        c.updates.send_replace(());
    };
    let req = ComputeRequest::CurateScreen(CurateScreenBatch {
        bucket_key: None,
        include_intra_candidates: false,
        scope: ScreenScope::Frame,
        fp_config_hash: "h".into(),
        threshold: 0.8,
        signed: false,
        fp: Default::default(),
        base_revision: 0,
        new_revision: 0,
        representative_count: 0,
        added_reps: vec![],
        removed_rep_ids: vec![],
        candidates: vec![],
        blobs: vec![],
    });
    let (res, ()) = tokio::join!(backend.compute(req, None), serve);
    res.unwrap();
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    assert!(total > 0.0, "expected positive core_secs for mining job");
    c.end_epoch(task_id, task.run_epoch);
    assert_eq!(c.demand_snapshot().forecast_core_secs, 0.0);
}

#[test]
fn joint_multinode_shortage_waits_for_tasks_and_reports_immediate_callers() {
    const MIB: u64 = 1024 * 1024;
    let (_dir, c) = cluster();
    let (mut na, _rxa) = node(2, 4);
    na.hello.memory_limit_mb = 4096;
    na.hello.combine_slots = 1;
    na.hello.scratch_volume_id = Some("vol:a".into());
    na.hello.scratch_total_bytes = 200 * MIB;
    na.telemetry.report_seq = 1;
    na.telemetry.memory_safe_limit_mb = 4096;
    na.telemetry.scratch_probe_ok = true;
    na.telemetry.scratch_volume_id = Some("vol:a".into());
    na.telemetry.scratch_total_bytes = 200 * MIB;
    na.telemetry.scratch_available_bytes = 100 * MIB;

    let (mut nb, _rxb) = node(3, 4);
    nb.hello.memory_limit_mb = 512;
    nb.hello.combine_slots = 1;
    nb.hello.scratch_volume_id = Some("vol:b".into());
    nb.hello.scratch_total_bytes = 10 * 1024 * MIB;
    nb.telemetry.report_seq = 1;
    nb.telemetry.memory_safe_limit_mb = 512;
    nb.telemetry.scratch_probe_ok = true;
    nb.telemetry.scratch_volume_id = Some("vol:b".into());
    nb.telemetry.scratch_total_bytes = 10 * 1024 * MIB;
    nb.telemetry.scratch_available_bytes = 10 * 1024 * MIB;

    c.nodes.lock().unwrap().insert(2, na);
    c.nodes.lock().unwrap().insert(3, nb);

    let mut b = batch(1, 1, Arc::new(Input::new(seeds(1), None).unwrap()));
    b.explicit_demand = Some(ResourceDemand {
        memory_mb: 2048,
        scratch_bytes: 512 * MIB,
        combine_slots: 1,
        exact: true,
    });
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    assert!(c.allocate(1, None).unwrap().is_none());
    assert!(
        c.scheduler.lock().unwrap().batches[&1]
            .blocked_reason
            .is_some()
    );
    let mut immediate = batch(3, 3, Arc::new(Input::new(seeds(1), None).unwrap()));
    immediate.explicit_demand = c.scheduler.lock().unwrap().batches[&1].explicit_demand;
    immediate.task_id = WorkloadId::StrategyCompile(3);
    c.scheduler
        .lock()
        .unwrap()
        .submit(immediate, TaskPriority::Normal);
    assert!(matches!(
        c.allocate(3, None),
        Err(ProtoError::ResourceLimitExceeded(_))
    ));
    c.release_batch(3);

    // Single node with enough memory & slots but insufficient scratch -> InsufficientTemporaryDisk.
    c.nodes.lock().unwrap().remove(&3);
    let mut b2 = batch(2, 2, Arc::new(Input::new(seeds(1), None).unwrap()));
    b2.explicit_demand = Some(ResourceDemand {
        memory_mb: 512,
        scratch_bytes: 512 * MIB,
        combine_slots: 1,
        exact: true,
    });
    c.scheduler.lock().unwrap().submit(b2, TaskPriority::Normal);
    assert!(c.allocate(2, None).unwrap().is_none());
    assert_eq!(
        c.scheduler.lock().unwrap().batches[&2].blocked_reason,
        Some(BlockedReason::TemporaryDisk)
    );
    let mut immediate = batch(4, 4, Arc::new(Input::new(seeds(1), None).unwrap()));
    immediate.explicit_demand = c.scheduler.lock().unwrap().batches[&2].explicit_demand;
    immediate.task_id = WorkloadId::StrategyCompile(4);
    c.scheduler
        .lock()
        .unwrap()
        .submit(immediate, TaskPriority::Normal);
    assert!(matches!(
        c.allocate(4, None),
        Err(ProtoError::InsufficientTemporaryDisk(_))
    ));
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .scratch_available_bytes = 2048 * MIB;
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .scratch_total_bytes = 4096 * MIB;
    let (attempt, _rx) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(attempt.worker, 2);
    assert_eq!(c.scheduler.lock().unwrap().leases.len(), 1);
}

#[test]
fn incomplete_telemetry_never_falsely_hard_rejects() {
    const MIB: u64 = 1024 * 1024;
    for (report_seq, scratch_probe_ok) in [(0, true), (1, false)] {
        let (_dir, c) = cluster();
        let (mut n, _rx) = node(2, 4);
        n.hello.memory_limit_mb = 512;
        n.hello.combine_slots = 1;
        n.telemetry.report_seq = report_seq;
        n.telemetry.memory_safe_limit_mb = 512;
        n.telemetry.scratch_probe_ok = scratch_probe_ok;
        n.telemetry.scratch_total_bytes = 200 * MIB;
        n.telemetry.scratch_available_bytes = 100 * MIB;
        c.nodes.lock().unwrap().insert(2, n);

        let mut b = batch(1, 1, Arc::new(Input::new(seeds(1), None).unwrap()));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 2048,
            scratch_bytes: 512 * MIB,
            combine_slots: 1,
            exact: true,
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
        assert!(c.allocate(1, None).unwrap().is_none());
        assert!(c.scheduler.lock().unwrap().batches[&1].hard_error.is_none());
    }
}

#[test]
fn shared_scratch_volume_blocks_second_node_until_first_settles() {
    const MIB: u64 = 1024 * 1024;
    let (_dir, c) = cluster();
    for id in [2u64, 3] {
        let (mut n, _rx) = node(id, 4);
        n.hello.memory_limit_mb = 4096;
        n.hello.combine_slots = 2;
        n.hello.scratch_volume_id = Some("vol:shared".into());
        n.hello.scratch_total_bytes = 1024 * MIB;
        n.hello.scratch_reserve_bytes = 0;
        n.telemetry.report_seq = 1;
        n.telemetry.memory_safe_limit_mb = 4096;
        n.telemetry.scratch_probe_ok = true;
        n.telemetry.scratch_volume_id = Some("vol:shared".into());
        n.telemetry.scratch_total_bytes = 1024 * MIB;
        n.telemetry.scratch_available_bytes = 1024 * MIB;
        n.telemetry.scratch_reserve_bytes = 0;
        c.nodes.lock().unwrap().insert(id, n);
    }
    for (task, id) in [(1, 1), (2, 2)] {
        let mut b = batch(task, id, Arc::new(Input::new(seeds(1), None).unwrap()));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 256,
            scratch_bytes: 700 * MIB,
            combine_slots: 1,
            exact: true,
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    }
    let (a1, _rx1) = c.allocate(1, None).unwrap().expect("first fits shared vol");
    assert!(c.allocate(2, None).unwrap().is_none());
    assert_eq!(
        c.scheduler.lock().unwrap().batches[&2].blocked_reason,
        Some(BlockedReason::TemporaryDisk)
    );
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a1, Default::default(), true, true)
    );
    let (a2, _rx2) = c
        .allocate(2, None)
        .unwrap()
        .expect("second fits after settle");
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a2, Default::default(), true, true)
    );
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[test]
fn single_slot_combine_serializes_with_slot_wait_reason() {
    let (_dir, c) = cluster();
    let (mut n, _rx) = node(2, 4);
    n.hello.memory_limit_mb = 4096;
    n.hello.combine_slots = 1;
    n.telemetry.report_seq = 1;
    n.telemetry.memory_safe_limit_mb = 4096;
    n.telemetry.scratch_probe_ok = true;
    c.nodes.lock().unwrap().insert(2, n);

    for (task, id) in [(1, 1), (2, 2)] {
        let mut b = batch(task, id, Arc::new(Input::new(seeds(1), None).unwrap()));
        b.explicit_demand = Some(ResourceDemand {
            memory_mb: 128,
            scratch_bytes: 0,
            combine_slots: 1,
            exact: true,
        });
        c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);
    }
    let (a1, _rx1) = c.allocate(1, None).unwrap().expect("first takes slot");
    assert!(c.allocate(2, None).unwrap().is_none());
    assert_eq!(
        c.scheduler.lock().unwrap().batches[&2].blocked_reason,
        Some(BlockedReason::Slot)
    );
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a1, Default::default(), true, true)
    );
    let (a2, _rx2) = c.allocate(2, None).unwrap().expect("second takes slot");
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a2, Default::default(), true, true)
    );
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[test]
fn starvation_protection_reserves_node_for_waiting_large_batch() {
    let (_dir, c) = cluster();
    c.set_starvation_threshold(Duration::from_millis(5));
    let (mut n, _rx) = node(2, 4);
    n.hello.memory_limit_mb = 1024;
    n.hello.combine_slots = 1;
    n.telemetry.report_seq = 1;
    n.telemetry.memory_safe_limit_mb = 1024;
    n.telemetry.scratch_probe_ok = true;
    c.nodes.lock().unwrap().insert(2, n);

    // Holder occupies 400 MiB, leaving 624 MiB free.
    let mut holder = batch(1, 1, Arc::new(Input::new(seeds(1), None).unwrap()));
    holder.explicit_demand = Some(ResourceDemand {
        memory_mb: 400,
        scratch_bytes: 0,
        combine_slots: 0,
        exact: true,
    });
    let mut large = batch(2, 2, Arc::new(Input::new(seeds(1), None).unwrap()));
    large.explicit_demand = Some(ResourceDemand {
        memory_mb: 800,
        scratch_bytes: 0,
        combine_slots: 0,
        exact: true,
    });
    let mut small = batch(3, 3, Arc::new(Input::new(seeds(1), None).unwrap()));
    small.explicit_demand = Some(ResourceDemand {
        memory_mb: 100,
        scratch_bytes: 0,
        combine_slots: 0,
        exact: true,
    });
    {
        let mut s = c.scheduler.lock().unwrap();
        s.submit(holder, TaskPriority::Normal);
        s.submit(large, TaskPriority::Normal);
    }
    let (ah, _rxh) = c.allocate(1, None).unwrap().unwrap();
    assert!(c.allocate(2, None).unwrap().is_none());
    {
        let mut s = c.scheduler.lock().unwrap();
        s.batches.get_mut(&2).unwrap().wait_started_at =
            Some(Instant::now() - Duration::from_secs(1));
        s.submit(small, TaskPriority::Normal);
    }
    // Small batch fits in remaining 624 MiB, but node 2 is reserved for the starving large batch.
    assert!(c.allocate(3, None).unwrap().is_none());
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&ah, Default::default(), true, true)
    );
    let (al, _rxl) = c
        .allocate(2, None)
        .unwrap()
        .expect("starving large batch dispatches first");
    assert_eq!(al.batch_id, 2);
}

#[test]
fn cancel_and_timeout_hold_lease_until_reply_or_disconnect() {
    let (_dir, c) = cluster();
    let (mut n, _rx) = node(2, 4);
    n.hello.memory_limit_mb = 1024;
    n.hello.combine_slots = 1;
    n.telemetry.report_seq = 1;
    n.telemetry.memory_safe_limit_mb = 1024;
    n.telemetry.scratch_probe_ok = true;
    c.nodes.lock().unwrap().insert(2, n);

    let mut b1 = batch(1, 1, Arc::new(Input::new(seeds(1), None).unwrap()));
    b1.explicit_demand = Some(ResourceDemand {
        memory_mb: 800,
        scratch_bytes: 0,
        combine_slots: 1,
        exact: true,
    });
    c.scheduler.lock().unwrap().submit(b1, TaskPriority::Normal);
    let (a1, _rx1) = c.allocate(1, None).unwrap().unwrap();
    // Cancel holds lease while pending on the worker.
    c.release_batch(1);
    {
        let s = c.scheduler.lock().unwrap();
        let lease = s
            .leases
            .get(&a1.attempt_id)
            .expect("lease retained on cancel");
        assert!(lease.cancelled);
        let nodes = c.nodes.lock().unwrap();
        let bg = node_budget(
            2,
            &nodes[&2],
            &nodes,
            &s.leases,
            ResourceDemand {
                memory_mb: 800,
                scratch_bytes: 0,
                combine_slots: 1,
                exact: true,
            },
        );
        assert_eq!(bg.current_mem_avail_mb, 224);
        assert_eq!(bg.slots_avail, 0);
    }
    // Late reply settle returns false (no double-accounting).
    assert!(
        !c.scheduler
            .lock()
            .unwrap()
            .settle(&a1, Default::default(), true, true)
    );
    // Worker reply clears the cancelled lease.
    c.release_lease_by_req(a1.worker, &a1.session_id, a1.req_id);
    assert!(c.scheduler.lock().unwrap().leases.is_empty());

    // Timeout (release_lease = false) also retains cancelled lease until worker disconnect.
    let mut b2 = batch(2, 2, Arc::new(Input::new(seeds(1), None).unwrap()));
    b2.explicit_demand = Some(ResourceDemand {
        memory_mb: 800,
        scratch_bytes: 0,
        combine_slots: 1,
        exact: true,
    });
    c.scheduler.lock().unwrap().submit(b2, TaskPriority::Normal);
    let (a2, _rx2) = c.allocate(2, None).unwrap().unwrap();
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .settle(&a2, Default::default(), false, false)
    );
    assert!(
        c.scheduler
            .lock()
            .unwrap()
            .leases
            .get(&a2.attempt_id)
            .is_some_and(|l| l.cancelled)
    );
    c.release_worker_session(a2.worker, &a2.session_id);
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[test]
fn resource_wait_tracker_persists_timeout_and_resumes_after_restart() {
    let (_dir, c) = cluster();
    c.pool
        .write_tx(|tx| -> qsuite_storage::Result<()> {
            tx.execute_batch(crate::store::JOBS_MIGRATIONS[16].sql)?;
            tx.execute(
                "INSERT INTO tasks(task_id, kind, title, priority, status, run_epoch, created_at, enqueued_at, updated_at)
                 VALUES(1, 'combine', 'combo', 2, 'running', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    c.set_resource_wait_timeout(Duration::from_millis(120));
    c.save_resource_wait_ms(1, 1, "chunk:0", 80, Some("slot"));

    let mut tracker =
        super::super::backend::ResourceWaitTracker::new(c.clone(), Some((1, 1)), "chunk:0".into());
    let start = Instant::now();
    assert!(tracker.update(Some("slot"), start).is_ok());
    tracker
        .update(Some("slot"), start + Duration::from_millis(50))
        .unwrap();
    assert_eq!(c.load_resource_wait_ms(1, 1, "chunk:0"), 130);
    let mut direct =
        super::super::backend::ResourceWaitTracker::new(c.clone(), None, "direct".into());
    direct.update(Some("memory"), start).unwrap();
    assert!(matches!(
        direct.update(Some("memory"), start + Duration::from_millis(125)),
        Err(ProtoError::ResourceLimitExceeded(_))
    ));
    assert!(
        tracker
            .update(None, start + Duration::from_millis(60))
            .is_ok()
    );
    assert_eq!(c.load_resource_wait_ms(1, 1, "chunk:0"), 140);
    tracker.resolved();
    assert_eq!(c.load_resource_wait_ms(1, 1, "chunk:0"), 0);
}

#[tokio::test]
async fn resource_busy_retries_with_bounded_backoff_without_consuming_failure_budget() {
    // Verify monotonic exponential backoff + deterministic jitter bounded at 30s.
    let base = Duration::from_secs(1);
    let d1 = super::super::backend::resource_backoff(base, 1, 7);
    let d2 = super::super::backend::resource_backoff(base, 2, 7);
    let d3 = super::super::backend::resource_backoff(base, 3, 7);
    let d9 = super::super::backend::resource_backoff(base, 9, 7);
    assert!(d1 >= Duration::from_secs(1) && d1 < Duration::from_millis(1200));
    assert!(d2 >= Duration::from_secs(2) && d2 > d1);
    assert!(d3 >= Duration::from_secs(4) && d3 > d2);
    assert_eq!(d9, Duration::from_secs(30));

    let (_dir, c) = cluster();
    c.set_retry_backoff_base(Duration::from_millis(5));
    let mut rx = attach(&c, 2);
    let mut b = backend(&c);
    let serve = async {
        for _attempt in 0..5 {
            let Some((_, WsMessage::Binary(bytes))) =
                timeout(Duration::from_secs(2), rx.recv()).await.unwrap()
            else {
                panic!()
            };
            let MasterToWorker::Request { req_id, .. } = MasterToWorker::decode(&bytes).unwrap()
            else {
                panic!()
            };
            let p = c
                .nodes
                .lock()
                .unwrap()
                .get_mut(&2)
                .unwrap()
                .pending
                .remove(&req_id)
                .unwrap();
            let res = Err(ComputeErrorWire {
                kind: ErrorKind::ResourceBusy,
                message: "slot busy".into(),
                retryable: true,
                cancelled: false,
            });
            p.reply.send((res, Default::default())).unwrap();
            c.changed();
        }
        let Some((_, WsMessage::Binary(bytes))) =
            timeout(Duration::from_secs(2), rx.recv()).await.unwrap()
        else {
            panic!()
        };
        let MasterToWorker::Request { req_id, .. } = MasterToWorker::decode(&bytes).unwrap() else {
            panic!()
        };
        reply(&c, 2, req_id, &[0, 1], None);
    };
    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(b.compute(seeds(2), None), serve)
    })
    .await
    .unwrap();
    assert!(
        out.is_ok(),
        "ResourceBusy must not hit the 4-failure cap: {out:?}"
    );
}

#[test]
fn capability_aware_forecasts_deduct_atomically_reject_stale_seq_and_verify_local_boot() {
    let (_dir, c) = cluster();
    let mac = WorkerTargetAbi::for_target("macos", "aarch64");
    let gru_spec = ComputeDemandSpec {
        feature_millis_per_unit: None,
        kind: ComputeKind::RunGruTrain,
        requires_lightgbm: false,
        required_gru_backend: Some(GruBackendCapability::Cuda),
        required_target_abi: None,
        min_memory_mb: 16384,
    };
    let bt_spec = ComputeDemandSpec {
        feature_millis_per_unit: None,
        kind: ComputeKind::RunBacktest,
        requires_lightgbm: true,
        required_gru_backend: None,
        required_target_abi: Some(mac.clone()),
        min_memory_mb: 2048,
    };
    c.forecast(SupplyForecast {
        task_id: 42,
        run_epoch: 2,
        stage: "gru_train".into(),
        spec: gru_spec.clone(),
        seq: 10,
        units: 20,
        max_parallelism: 4,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    // Stale seq must be rejected.
    c.forecast(SupplyForecast {
        task_id: 42,
        run_epoch: 2,
        stage: "gru_train".into(),
        spec: gru_spec.clone(),
        seq: 5,
        units: 1,
        max_parallelism: 1,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    // Stale run_epoch must be rejected.
    c.forecast(SupplyForecast {
        task_id: 42,
        run_epoch: 1,
        stage: "gru_train".into(),
        spec: gru_spec.clone(),
        seq: 99,
        units: 0,
        max_parallelism: 0,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    c.forecast(SupplyForecast {
        task_id: 43,
        run_epoch: 1,
        stage: "backtest".into(),
        spec: bt_spec.clone(),
        seq: 1,
        units: 5,
        max_parallelism: 1,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    let snap = c.demand_snapshot();
    assert_eq!(snap.work.len(), 2);
    let g = snap
        .work
        .iter()
        .find(|w| w.kind == ComputeKind::RunGruTrain)
        .unwrap();
    assert_eq!(g.source, crate::DemandSource::Forecast);
    assert_eq!(g.stage.as_deref(), Some("gru_train"));
    assert_eq!(g.required_gru_backend, Some(GruBackendCapability::Cuda));
    assert_eq!(g.min_memory_mb, 16384);
    let bt = snap
        .work
        .iter()
        .find(|w| w.kind == ComputeKind::RunBacktest)
        .unwrap();
    assert_eq!(bt.source, crate::DemandSource::Forecast);
    assert_eq!(bt.stage.as_deref(), Some("backtest"));
    assert!(bt.lightgbm);
    assert_eq!(bt.required_target_abi.as_ref(), Some(&mac));
    assert_eq!(bt.min_memory_mb, 2048);

    // Atomic deduction on submit doesn't go below zero.
    {
        let mut s = c.scheduler.lock().unwrap();
        s.debit_forecast_item(
            WorkloadId::GruRun(42),
            2,
            ForecastScope::Default,
            ComputeKind::RunGruTrain,
            8,
            1,
        );
        let key = (
            42,
            ForecastScope::Default,
            "gru_train".to_owned(),
            gru_spec.key(),
        );
        assert_eq!(s.forecasts[&key].units, 12);
        assert_eq!(s.forecasts[&key].max_parallelism, 3);
    }

    // Booting local worker uses verified WorkerTargetAbi::current(), not hardcoded defaults.
    let (_, _, boot) = c.scaling_snapshot();
    let boot = boot.expect("local boot candidate expected with forecast demand");
    assert_eq!(boot.capabilities.target_abi, WorkerTargetAbi::current());

    // Clearing with newer seq removes forecast cleanly.
    c.forecast(SupplyForecast {
        task_id: 42,
        run_epoch: 2,
        stage: "gru_train".into(),
        spec: gru_spec,
        seq: 11,
        units: 0,
        max_parallelism: 0,
        expires_at: Instant::now() + Duration::from_secs(60),
    });
    c.end_epoch(43, 1);
    assert!(c.scheduler.lock().unwrap().forecasts.is_empty());
}

#[test]
fn reserve_window_extrapolates_slow_progress_and_opens_near_completion() {
    let (_d, c) = cluster();
    let (n, _rx) = node(1, 16);
    c.nodes.lock().unwrap().insert(1, n);
    let input = Arc::new(Input::new(seeds(1000), None).unwrap());
    c.scheduler
        .lock()
        .unwrap()
        .submit(batch(1, 1, input), TaskPriority::Normal);
    let (a, _reply) = c.allocate(1, None).unwrap().unwrap();
    assert_eq!(a.chunk.estimate, 160.);

    // One completion out of 512 after startup must not imply 81,760 remaining core-seconds.
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.telemetry.report_seq = 1;
        n.telemetry.request_running_ms.insert(a.req_id, 10_000);
        n.telemetry.request_progress.insert(a.req_id, 1. / 512.);
        let (rem, running, waiting) = a.load.remaining(n, a.req_id);
        assert!(running && !waiting);
        assert!((190.8..191.).contains(&rem));
        assert_eq!(a.load.reserve(rem), 160.);
        assert!(n.gap().is_none());
    }
    assert!((190.8..191.).contains(&c.demand_snapshot().in_flight_remaining));

    // 10s elapsed (160 core-secs consumed) at 15% progress implies ~1067 total -> ~907 remaining.
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.telemetry.report_seq = 2;
        n.telemetry.request_progress.insert(a.req_id, 0.15);
        let (rem, running, waiting) = a.load.remaining(n, a.req_id);
        assert!(running && !waiting);
        assert!((rem - (160. / 0.15) * 0.85).abs() < 1e-6);
        assert!(
            n.gap().is_none(),
            "slow chunk must keep reserve window closed"
        );
    }
    let snap = c.demand_snapshot();
    assert!(snap.in_flight_remaining > 900.);

    // At 97% the remaining ~4.95 core-seconds fit below the 16-thread refill threshold.
    {
        let mut nodes = c.nodes.lock().unwrap();
        let n = nodes.get_mut(&1).unwrap();
        n.telemetry.report_seq = 3;
        n.telemetry.request_progress.insert(a.req_id, 0.97);
        assert!(
            n.gap().is_some(),
            "near-complete chunk must open prefetch window"
        );
        n.telemetry.request_progress.insert(a.req_id, 1.);
        assert_eq!(a.load.remaining(n, a.req_id).0, 0.001);
    }
}

#[test]
fn unresolved_overrun_floor_caps_full_worker_at_two_attempts_and_keeps_serial_open() {
    let (mut n, _rx) = node(1, 16);
    let (r1, _rx1) = oneshot::channel();
    let (r2, _rx2) = oneshot::channel();
    let (r3, _rx3) = oneshot::channel();
    let mk = |estimate: f64, threads: usize, serial: bool| Load {
        estimate,
        threads,
        occupancy: if serial {
            Occupancy::Serial
        } else {
            Occupancy::Shared
        },
        report_seq: 0,
    };
    n.telemetry.report_seq = 1;
    // 1st attempt enters at full WINDOW (10s) -> refilling becomes false.
    n.pending.insert(
        10,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SeedRun(1),
            load: Some(mk(160., 16, false)),
            progress_tx: None,
            reply: r1,
        },
    );
    assert!(n.gap().is_none(), "initial full-window chunk closes gap");

    // 1st attempt overruns unresolved -> drops to 2.5s * 16 = 40 core-secs (< 80 REFILL), allowing 1 prefetch.
    n.telemetry.request_running_ms.insert(10, 25_000);
    assert_eq!(n.pending[&10].load.unwrap().remaining(&n, 10).0, 40.);
    assert!(n.gap().is_some(), "single overdue chunk allows 1 prefetch");

    // 2nd attempt starts at full WINDOW (2.5s + 10s = 12.5s >= WINDOW) -> refilling becomes false.
    n.pending.insert(
        11,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SeedRun(1),
            load: Some(mk(160., 16, false)),
            progress_tx: None,
            reply: r2,
        },
    );
    assert!(n.gap().is_none(), "prefetched chunk closes gap");

    // 2nd attempt also overruns unresolved -> total 40 + 40 = 80 == 16 * REFILL -> stays closed.
    n.telemetry.request_running_ms.insert(11, 25_000);
    assert!(
        n.gap().is_none(),
        "two overdue full-worker chunks stay closed"
    );

    // Single-thread serial overrun holds only 2.5 core-secs, keeping remaining cores open.
    n.pending.clear();
    n.telemetry.request_running_ms.clear();
    n.pending.insert(
        12,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::BacktestTask(1),
            load: Some(mk(100., 1, true)),
            progress_tx: None,
            reply: r3,
        },
    );
    n.telemetry.request_running_ms.insert(12, 120_000);
    assert_eq!(n.pending[&12].load.unwrap().remaining(&n, 12).0, 2.5);
    assert!(n.gap().is_some());
}

#[tokio::test]
async fn timeout_bisects_divisible_chunk_and_retains_cancelled_lease() {
    let (_d, c) = cluster();
    let mut w1 = attach(&c, 1);
    let mut backend = backend(&c);
    backend.expire_first_attempt();
    let serve = async {
        let (stale, items) = request(&mut w1).await;
        assert_eq!(items, [0, 1, 2, 3]);
        let mut w2 = attach(&c, 2);
        let Some((_, WsMessage::Binary(cancel))) =
            timeout(Duration::from_secs(2), w1.recv()).await.unwrap()
        else {
            panic!("expected cancel for timed-out chunk");
        };
        assert!(matches!(
            MasterToWorker::decode(&cancel).unwrap(),
            MasterToWorker::Cancel { req_id } if req_id == stale
        ));
        // Lease stays held on w1 (2 threads reserved) until the late reply or disconnect arrives.
        assert_eq!(c.demand_snapshot().available_threads, 2);
        let (sub_a, items_a) = request(&mut w2).await;
        assert!(items_a.len() < items.len(), "timed-out chunk must bisect");
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .pending
            .remove(&stale)
            .unwrap();
        assert!(
            pending
                .reply
                .send((Ok(ComputeResponse::RoundFinalized), Default::default()))
                .is_err()
        );
        assert_eq!(c.demand_snapshot().available_threads, 4);
        reply(&c, 2, sub_a, &items_a, None);
        let mut seen = items_a;
        while seen.len() < items.len() {
            let (next_req, next_items) = request(&mut w2).await;
            reply(&c, 2, next_req, &next_items, None);
            seen.extend(next_items);
        }
        seen.sort_unstable();
        assert_eq!(seen, items);
    };
    let (result, ()) = tokio::join!(backend.compute(seeds(4), None), serve);
    assert!(matches!(result, Ok(ComputeResponse::SeedsEvaluated(_))));
}

#[tokio::test]
async fn out_of_order_completion_flushes_cost_before_head_and_preserves_stream_order() {
    let (_d, c) = cluster();
    let mut one = attach(&c, 1);
    let mut two = attach(&c, 2);
    let cancel_source = CancelSource::default();
    c.pool
        .write_tx(|tx| {
            tx.execute(
                "INSERT OR IGNORE INTO tasks(task_id, kind, title, priority, status, run_epoch, created_at, enqueued_at, updated_at)
                 VALUES(1, 'seed', 'seed-ooo', 2, 'running', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                [],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let mut backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::SeedRun(1),
        cancel_source.subscribe(),
        Arc::default(),
    );
    let (tx, mut rx) = mpsc::unbounded_channel();
    let run = tokio::task::spawn_blocking({
        let stop = cancel_source.flag_arc();
        move || {
            backend.execute_request_stream(
                RequestStream::Request {
                    req: seeds(4),
                    max_chunk_items: Some(2),
                },
                &stop,
                &mut |_, range, out| {
                    let _ = out?;
                    tx.send(range).unwrap();
                    Ok(StreamDecision::Continue)
                },
            )
        }
    });
    let (first, a) = request(&mut one).await;
    let (second, b) = request(&mut two).await;
    assert_eq!(a, [0, 1]);
    assert_eq!(b, [2, 3]);
    // Reply to chunk 1 BEFORE chunk 0 (slow head).
    reply(&c, 2, second, &b, None);
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let mem_count = c
            .scheduler
            .lock()
            .unwrap()
            .costs
            .get("EvalSeeds")
            .map_or(0, |s| s.sample_count);
        let db_count: i64 = c
            .pool
            .read()
            .query_row(
                "SELECT coalesce((SELECT sample_count FROM compute_cost_stats WHERE compute_kind='EvalSeeds' AND cost_version=?1), 0)",
                [VERSION],
                |r| r.get(0),
            )
            .unwrap();
        if mem_count == 1 && db_count == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "cost sample must flush before head chunk returns"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Consumer must NOT receive chunk 1 before chunk 0.
    assert!(rx.try_recv().is_err());
    reply(&c, 1, first, &a, None);
    assert_eq!(
        timeout(Duration::from_secs(3), rx.recv()).await.unwrap(),
        Some(0..2)
    );
    assert_eq!(
        timeout(Duration::from_secs(3), rx.recv()).await.unwrap(),
        Some(2..4)
    );
    timeout(Duration::from_secs(3), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        c.scheduler.lock().unwrap().costs["EvalSeeds"].sample_count,
        2
    );
}

#[test]
fn ordered_combine_shards_enforce_slot_expose_parallelism_and_use_fold_seed_cost() {
    let (_dir, c) = cluster();
    let (mut n1, _rx1) = node(2, 8);
    n1.hello.memory_limit_mb = 8192;
    n1.hello.combine_slots = 1;
    n1.hello.capabilities.lightgbm_available = true;
    n1.hello
        .capabilities
        .compute_kinds
        .push(ComputeKind::RunCombine);
    n1.telemetry.report_seq = 1;
    n1.telemetry.memory_safe_limit_mb = 8192;
    let (mut n2, _rx2) = node(3, 8);
    n2.hello.memory_limit_mb = 8192;
    n2.hello.combine_slots = 1;
    n2.hello.capabilities.lightgbm_available = true;
    n2.hello
        .capabilities
        .compute_kinds
        .push(ComputeKind::RunCombine);
    n2.telemetry.report_seq = 1;
    n2.telemetry.memory_safe_limit_mb = 8192;
    c.nodes.lock().unwrap().insert(2, n1);
    c.nodes.lock().unwrap().insert(3, n2);

    let cfg = qsuite_factor_types::combine::CombineConfig {
        train_window: 10,
        valid_window: 0,
        retrain_every: 2,
        label_horizon: 1,
        ensemble_seeds: Some(vec![42, 1024]),
        ..Default::default()
    };
    let specs: Vec<OrderedItemSpec> = (0..3)
        .map(|_| OrderedItemSpec {
            kind: ComputeKind::RunCombine,
            work_units: 8,
            max_parallelism: 8,
            requires_lightgbm: true,
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        })
        .collect();
    let input = Arc::new(Input::ordered(ComputeKind::RunCombine, specs, None));
    if let Some(ordered) = &input.ordered {
        let mut g = ordered.lock().unwrap();
        for idx in 0..3 {
            let req = ComputeRequest::RunCombineShard(RunCombineShardRequest {
                segment_start: "2024-01-02".parse().unwrap(),
                segment_end: Some("2024-03-01".parse().unwrap()),
                eval_template: qsuite_eval::EvalConfig::new("2024-01-02".parse().unwrap()),
                combine_config: cfg.clone(),
                inputs: vec![
                    WireCombineInputFactor {
                        id: Some(1),
                        name: "f1".into(),
                        expr_toml: "[steps]\noutput = 'close'".into(),
                    },
                    WireCombineInputFactor {
                        id: Some(2),
                        name: "f2".into(),
                        expr_toml: "[steps]\noutput = 'open'".into(),
                    },
                ],
                extra_inputs: vec![],
                factor_set_slices: vec![],
                fold_index_offset: 0,
                fold_start: idx * 4,
                fold_end: (idx + 1) * 4,
                total_folds: 12,
            });
            g.ready
                .insert(idx, crate::cluster::batch::ReadyItem::new(req).unwrap());
        }
        g.enqueued = 3;
        g.closed = true;
    }

    let b = ComputeBatch {
        scan: None,
        forecast_scope: ForecastScope::Default,
        streaming: true,
        backpressure_paused: false,
        buffered_result_bytes: 0,
        buffered_result_count: 0,
        delivered: 0,
        screen_group: None,
        task_id: WorkloadId::CombineRun(99),
        run_epoch: 1,
        batch_id: 99,
        input,
        submitted_at: Instant::now(),
        cursor: 0,
        retries: Vec::new(),
        active: HashMap::new(),
        scope: String::new(),
        affinity: None,
        pinned_worker: None,
        bytes: 3072,
        blocked_reason: None,
        shortage: None,
        wait_started_at: None,
        hard_error: None,
        explicit_demand: None,
        market: Default::default(),
        matrices: Default::default(),
        timeout_failures: Default::default(),
        transient_failures: Default::default(),
        disconnect_failures: Default::default(),
    };
    c.scheduler.lock().unwrap().submit(b, TaskPriority::Normal);

    let (demand, _, _) = c.scaling_snapshot();
    let unassigned_slice = demand
        .work
        .iter()
        .find(|w| w.kind == ComputeKind::RunCombine)
        .expect("combine slice");
    assert_eq!(unassigned_slice.parallelism, 24);

    let (a1, _) = c.allocate(99, None).unwrap().expect("first shard");
    let (a2, _) = c.allocate(99, None).unwrap().expect("second shard");
    assert_ne!(a1.worker, a2.worker);
    assert_eq!(a1.load.threads, 8);
    assert_eq!(a2.load.threads, 8);
    assert_eq!(a1.load.occupancy, Occupancy::Shared);
    // Third shard must block because both 1-slot nodes are occupied.
    assert!(c.allocate(99, None).unwrap().is_none());

    // Cost bucket aligns to RunCombine.FoldSeed with fold_seed unit.
    let bucket = CostBucket::from(ComputeKind::RunCombine);
    assert_eq!(bucket.key(), "RunCombine.FoldSeed");
    assert_eq!(bucket.cold().0, "fold_seed");
}

#[test]
fn linear_combine_routes_without_lightgbm_and_uses_separate_cost_bucket() {
    use qsuite_core::TradeDate;
    use qsuite_eval::EvalConfig;
    use qsuite_factor_types::combine::{CombineConfig, CombineModelKind, LinearTrainParams};
    let no_lgbm = WorkerCapabilities::new(false);
    let with_lgbm = WorkerCapabilities::new(true);
    let day: TradeDate = "2024-01-02".parse().unwrap();

    let linear_cfg = CombineConfig {
        linear: Some(LinearTrainParams::default()),
        ..Default::default()
    };
    let lgbm_cfg = CombineConfig::default();

    let req_linear = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: day,
        segment_end: Some(day),
        eval_template: EvalConfig::new(day),
        combine_config: linear_cfg,
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    });
    let req_lgbm = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: day,
        segment_end: Some(day),
        eval_template: EvalConfig::new(day),
        combine_config: lgbm_cfg,
        inputs: vec![],
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    });
    assert!(!req_linear.requires_lightgbm());
    assert!(req_lgbm.requires_lightgbm());
    assert!(no_lgbm.supports(&req_linear));
    assert!(!no_lgbm.supports(&req_lgbm));
    assert!(with_lgbm.supports(&req_lgbm));

    let eval_linear = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: day,
        segment_end: Some(day),
        eval_template: EvalConfig::new(day),
        factor_expr_hash: String::new(),
        model_kind: CombineModelKind::Linear,
        preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: None,
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![],
        fold_count: Some(4),
        model_sha256: "0".repeat(64),
        model_blob: BlobRef { offset: 0, len: 0 },
        blobs: vec![],
    });
    let eval_lgbm = ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        model_kind: CombineModelKind::Lgbm,
        ..match eval_linear.clone() {
            ComputeRequest::EvalCombine(r) => r,
            _ => unreachable!(),
        }
    });
    assert!(no_lgbm.supports(&eval_linear));
    assert!(!no_lgbm.supports(&eval_lgbm));

    let lin_bucket = CostBucket::from(&req_linear);
    let lgbm_bucket = CostBucket::from(&req_lgbm);
    assert_eq!(lin_bucket, CostBucket::CombineLinearFold);
    assert_eq!(lin_bucket.key(), "RunCombineLinear.Fold");
    assert_eq!(lin_bucket.cold(), ("fold", 1.0));
    assert_eq!(lgbm_bucket, CostBucket::CombineFoldSeed);
}

#[test]
fn open_ended_gru_uses_latest_market_date_blocks_gap_and_sets_worker_wait() {
    let mut s = ComputeScheduler::default();
    let (n, _rx) = node(1, 4);
    let mut nodes = BTreeMap::from([(1, n)]);

    let mut cfg = qsuite_factor_types::gru::GruTrainConfig {
        retrain_every: 120,
        ..Default::default()
    };
    cfg.gru.seeds = vec![42, 1024];
    let eval = qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap());
    let gru_req = ComputeRequest::RunGruTrain(RunGruTrainRequest {
        diagnose_cne5: false,
        eval,
        gru_config: cfg,
        extra_factors: vec![],
        device_preference: qsuite_factor_types::gru::DevicePreference::Auto,
        fingerprint: None,
        factor_set_slices: vec![],
        fold_index_offset: 0,
    });
    let mut gru_batch = batch(1, 1, Arc::new(Input::new(gru_req, None).unwrap()));
    gru_batch.market.latest = Some("2026-12-25".parse().unwrap());

    let gru_key = (
        1,
        ForecastScope::Default,
        "gru_continuation".to_owned(),
        ComputeDemandSpec::for_kind(ComputeKind::RunGruTrain).key(),
    );
    s.forecasts.insert(
        gru_key.clone(),
        SupplyForecast::legacy(
            1,
            gru_batch.run_epoch,
            ComputeKind::RunGruTrain,
            10,
            10,
            Instant::now() + Duration::from_secs(60),
        ),
    );
    s.submit(gru_batch, TaskPriority::Normal);
    assert_eq!(s.forecasts[&gru_key].units, 0);

    let snap = s.snapshot(&nodes, true, Instant::now());
    assert_eq!(snap.unassigned, 10.0 * 60.0);
    assert_eq!(snap.work[0].parallelism, 10);

    let now = Instant::now();
    let c = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(c.estimate, 10.0 * 60.0);
    let a = s.charge(c, &nodes[&1], 1, 10, now);
    assert_eq!(a.load.threads, 4);
    assert_eq!(a.load.occupancy, Occupancy::CpuTraining);
    let (reply, _rx1) = oneshot::channel();
    nodes.get_mut(&1).unwrap().pending.insert(
        10,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SegmentLgbmEval(1, 1, 2),
            load: Some(a.load),
            progress_tx: None,
            reply,
        },
    );

    // Even after an overdue telemetry report without progress, full-worker GRU keeps gap closed.
    {
        let node = nodes.get_mut(&1).unwrap();
        node.telemetry.report_seq = 1;
        node.telemetry.request_running_ms.insert(10, 30_000);
        assert!(node.gap().is_none());
    }

    let eval_req = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
        spec_toml: "[steps]\noutput='close'".into(),
        eval_config: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        params: std::collections::BTreeMap::new(),
        include_series: false,
    }));
    let mut eval_batch = batch(2, 2, Arc::new(Input::new(eval_req, None).unwrap()));
    eval_batch.task_id = WorkloadId::FactorEval(2);
    s.submit(eval_batch, TaskPriority::Normal);
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    assert_eq!(s.batches[&2].blocked_reason(), Some(BlockedReason::Worker));
    assert_eq!(s.batches[&2].shortage, None);
    assert!(s.batches[&2].wait_started_at.is_some());

    // Two 2-thread CPU GRU shards saturate a 4-core worker but leave headroom on a 64-core worker.
    let (mut n4, _) = node(2, 4);
    let (mut n64, _) = node(3, 64);
    for req_id in [20, 21] {
        let (r, _) = oneshot::channel();
        n4.pending.insert(
            req_id,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload: WorkloadId::SegmentLgbmEval(1, 1, 2),
                load: Some(Load {
                    estimate: 10.,
                    threads: 2,
                    occupancy: Occupancy::CpuTraining,
                    report_seq: 0,
                }),
                progress_tx: None,
                reply: r,
            },
        );
    }
    n4.telemetry.report_seq = 1;
    n4.telemetry.request_running_ms.insert(20, 30_000);
    n4.telemetry.request_running_ms.insert(21, 30_000);
    assert!(n4.gap().is_none());

    let (r64, _) = oneshot::channel();
    n64.pending.insert(
        22,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SegmentLgbmEval(1, 1, 2),
            load: Some(Load {
                estimate: 10.,
                threads: 2,
                occupancy: Occupancy::CpuTraining,
                report_seq: 0,
            }),
            progress_tx: None,
            reply: r64,
        },
    );
    assert!(n64.gap().is_some());

    // Non-training saturation also reports BlockedReason::Worker with no resource shortage.
    let mut s_busy = ComputeScheduler::default();
    let (mut n_shared, _) = node(4, 4);
    let (rs, _) = oneshot::channel();
    n_shared.pending.insert(
        30,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SeedRun(1),
            load: Some(Load {
                estimate: 400.,
                threads: 4,
                occupancy: Occupancy::Shared,
                report_seq: 0,
            }),
            progress_tx: None,
            reply: rs,
        },
    );
    let mut shared_nodes = BTreeMap::from([(4, n_shared)]);
    let eval_req2 = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
        spec_toml: "[steps]\noutput='close'".into(),
        eval_config: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        params: std::collections::BTreeMap::new(),
        include_series: false,
    }));
    let mut eval_b2 = batch(3, 3, Arc::new(Input::new(eval_req2, None).unwrap()));
    eval_b2.task_id = WorkloadId::FactorEval(3);
    s_busy.submit(eval_b2, TaskPriority::Normal);
    assert!(s_busy.next(&mut shared_nodes, true, now).unwrap().is_none());
    assert_eq!(
        s_busy.batches[&3].blocked_reason(),
        Some(BlockedReason::Worker)
    );
    assert_eq!(s_busy.batches[&3].shortage, None);
}

#[tokio::test]
async fn saturated_worker_projects_worker_wait_and_preserves_backoff_precedence() {
    let (_d, c) = cluster();
    let (id, mut eval_backend) = task_backend(&c);
    eval_backend.set_test_manifest("test-manifest");
    let (mut w, mut rx) = node(1, 4);
    let (gru_tx, _gru_rx) = oneshot::channel();
    w.pending.insert(
        99,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload: WorkloadId::SegmentLgbmEval(99, 1, 2),
            load: Some(Load {
                estimate: 600.,
                threads: 4,
                occupancy: Occupancy::CpuTraining,
                report_seq: 0,
            }),
            progress_tx: None,
            reply: gru_tx,
        },
    );
    c.nodes.lock().unwrap().insert(1, w);

    let eval_req = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
        spec_toml: "[steps]\noutput='close'".into(),
        eval_config: qsuite_eval::EvalConfig::new("2025-01-02".parse().unwrap()),
        params: std::collections::BTreeMap::new(),
        include_series: false,
    }));
    let release = async {
        loop {
            let wait: Option<String> = c
                .pool
                .read()
                .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
                    r.get(0)
                })
                .unwrap();
            if wait.as_deref() == Some("worker") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            rx.try_recv().is_err(),
            "EvalSingleFactor must not oversubscribe"
        );
        c.nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .complete(99, c.grace);
        c.updates.send_replace(());
        let Some((_, WsMessage::Binary(frame))) =
            timeout(Duration::from_secs(2), rx.recv()).await.unwrap()
        else {
            panic!("expected EvalSingleFactor after GRU finishes");
        };
        let MasterToWorker::Request {
            req_id,
            manifest_id,
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!("expected Request");
        };
        let manifest_id = manifest_id.expect("EvalSingleFactor must carry pinned manifest_id");
        let day: qsuite_core::TradeDate = "2025-01-02".parse().unwrap();
        let req_eval_cfg = qsuite_eval::EvalConfig::new(day);
        let checked_close =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, "[steps]\noutput='close'")
                .unwrap();
        let ic = qsuite_eval::IcSummary {
            periods: 1,
            mean: None,
            std: None,
            ir: None,
            annualized_ir: None,
            t_stat: None,
            win_rate: None,
        };
        let summary_cfg = qsuite_eval::EvalSummaryConfig {
            start_date: day,
            end_date: day,
            data_latest_date: day,
            trading_days: 1,
            warmup_days: 0,
            universe: req_eval_cfg.universe.to_string(),
            benchmark: req_eval_cfg.resolved_benchmark().to_string(),
            min_list_days: req_eval_cfg.min_list_days,
            neutralize: qsuite_eval::NeutralizeMode::default_for(&req_eval_cfg.universe),
            exec_price: req_eval_cfg.exec_price,
            fee_bps: 0.0,
            truncation: 0.08,
            decay: 0,
            booksize: 10_000_000.0,
            ic_horizon: 1,
            quantiles: true,
        };
        let eval_config_hash = qsuite_eval::cross_sectional_eval_config_hash(
            &summary_cfg,
            &std::collections::BTreeMap::new(),
            &manifest_id,
            None,
        )
        .unwrap();
        let report = qsuite_eval::FactorEvalReport {
            scope_coverage: None,
            research: None,
            expr_hash: checked_close.expr_hash,
            eval_config_hash,
            param_overrides_json: "{}".into(),
            config: summary_cfg,
            ic: ic.clone(),
            rank_ic: ic,
            portfolio: qsuite_eval::PortfolioMetrics {
                excess_pnl: 0.0,
                total_excess_return: 0.0,
                ann_excess_return: 0.0,
                ann_raw_return: 0.0,
                ann_excess_vol: None,
                ir: None,
                max_drawdown: 0.0,
                max_dd_days: 0,
                calmar: None,
                win_days_ratio: 0.0,
                fitness: None,
                avg_long_count: 0.0,
                avg_pool_count: 0.0,
                one_sided_turnover: None,
                two_sided_turnover: None,
                margin_bps: None,
            },
            constraints: qsuite_eval::ConstraintStats::default(),
            monthly_breakdown: Vec::new(),
            yearly_breakdown: Vec::new(),
            quantiles: None,
            daily: Vec::new(),
            ic_series: Vec::new(),
        };
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .complete(req_id, c.grace)
            .unwrap();
        pending
            .reply
            .send((
                Ok(ComputeResponse::SingleFactorEvaluated(Box::new(
                    EvalSingleFactorOutput { report },
                ))),
                Default::default(),
            ))
            .unwrap();
    };
    let (out, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(eval_backend.compute(eval_req, None), release)
    })
    .await
    .unwrap();
    assert!(matches!(out, Ok(ComputeResponse::SingleFactorEvaluated(_))));
    let wait: Option<String> = c
        .pool
        .read()
        .query_row("SELECT wait_reason FROM tasks WHERE task_id=?", [id], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(wait, None);

    // Backoff must still win over a stale BlockedReason::Worker.
    assert_eq!(
        eval_backend
            .wait_reason_for_test(Some(BlockedReason::Worker), false, true)
            .await,
        Some(qsuite_storage::tasks::WaitReason::Backoff)
    );
    assert_eq!(
        eval_backend
            .wait_reason_for_test(Some(BlockedReason::Worker), false, false)
            .await,
        Some(qsuite_storage::tasks::WaitReason::Worker)
    );
}

fn backtest_req(mounted_factors: Vec<WireBacktestFactor>) -> ComputeRequest {
    ComputeRequest::RunBacktest(Box::new(RunBacktestRequest {
        plugin_sha256: "0".repeat(64),
        plugin_target_abi: WorkerTargetAbi::current(),
        plugin_blob: None,
        blobs: vec![],
        start_date: "2021-01-04".parse().unwrap(),
        end_date: Some("2025-12-31".parse().unwrap()),
        lookback_days: 60,
        study_universe: qsuite_eval::UniverseSpec::AllStock,
        study_benchmark: None,
        study_min_list_days: 0,
        benchmark: None,
        stamp_duty: "historical".into(),
        dividend_tax: "statutory".into(),
        initial_cash: rust_decimal::Decimal::from(1_000_000),
        subportfolios: Vec::new(),
        future_margin_rate: rust_decimal::Decimal::new(12, 2),
        future_maintenance_margin_rate: rust_decimal::Decimal::new(8, 2),
        future_open_commission_rate: rust_decimal::Decimal::new(23, 6),
        future_close_yesterday_commission_rate: rust_decimal::Decimal::new(23, 6),
        future_close_today_commission_rate: rust_decimal::Decimal::new(23, 5),
        future_slippage_ticks: 1,
        future_product_overrides: std::collections::BTreeMap::new(),
        commission_rate: rust_decimal::Decimal::ZERO,
        min_commission: rust_decimal::Decimal::ZERO,
        etf_min_commission: rust_decimal::Decimal::ZERO,
        transfer_fee_rate: rust_decimal::Decimal::ZERO,
        slippage_bps: rust_decimal::Decimal::ZERO,
        slippage_ticks: 0,
        etf_slippage_bps: None,
        etf_slippage_ticks: None,
        money_market_etf_slippage_bps: None,
        money_market_etf_slippage_ticks: None,
        risk_free_rate: rust_decimal::Decimal::ZERO,
        holdings_attribution: false,
        market_manifest: None,
        max_volume_ratio: rust_decimal::Decimal::ONE,
        mounted_factors,
        params: std::collections::BTreeMap::new(),
    }))
}

fn heavy_mounted_factors() -> Vec<WireBacktestFactor> {
    vec![
        WireBacktestFactor {
            slots: vec!["expr_a".into()],
            source: WireFactorSource::Expr {
                expr_toml: "[steps]\noutput = 'close'".into(),
            },
        },
        WireBacktestFactor {
            slots: vec!["gru_a".into()],
            source: WireFactorSource::Gru {
                spec_hash: "spec".into(),
                train_universe: qsuite_eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 0,
                gru_config: qsuite_factor_types::gru::GruTrainConfig::default(),
                extra_factors: vec![],
                model_sha256: "1".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            },
        },
        WireBacktestFactor {
            slots: vec!["lgbm_a".into()],
            source: WireFactorSource::Combine {
                model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
                preprocess: qsuite_factor_types::combine::FeaturePreprocess::CsRank,
                sampling: None,
                signal_ema_halflife: None,
                post_neutralize: None,
                feature_neutralize: None,
                winsor_clip_sigma: None,
                train_universe: qsuite_eval::UniverseSpec::AllStock,
                train_benchmark: "000300.SH".parse().unwrap(),
                train_min_list_days: 0,
                input_exprs: (0..40).map(|i| format!("close + {i}")).collect(),
                extra_exprs: vec![],
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                leg_sources: vec![],
                model_sha256: "2".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            },
        },
    ]
}

fn attach_pending(node: &mut Node, req_id: u64, workload: WorkloadId, load: Load) {
    let (reply, _rx) = oneshot::channel();
    node.pending.insert(
        req_id,
        Pending {
            cancel_requested: false,
            sampled: false,
            workload,
            load: Some(load),
            progress_tx: None,
            reply,
        },
    );
}

#[test]
fn mounted_backtests_prefer_idle_64c_surplus_over_4c_retained_and_cap_4c_to_one() {
    let make_nodes = |local_threads: usize, local_used_mb: u64| {
        let (mut local, _rx1) = node(1, local_threads);
        local.hello.kind = WorkerKind::Local;
        local.hello.memory_limit_mb = 24_780;
        local.telemetry.memory_safe_limit_mb = 23_756;
        local.telemetry.memory_used_mb = local_used_mb;
        local.telemetry.report_seq = 1;
        local
            .hello
            .capabilities
            .compute_kinds
            .push(ComputeKind::RunBacktest);

        let (mut remote, _rx2) = node(2, 64);
        remote.hello.kind = WorkerKind::Remote;
        remote.hello.memory_limit_mb = 251_904;
        remote.telemetry.memory_safe_limit_mb = 250_880;
        remote.telemetry.report_seq = 1;
        remote
            .hello
            .capabilities
            .compute_kinds
            .push(ComputeKind::RunBacktest);
        BTreeMap::from([(1, local), (2, remote)])
    };

    let mounted_batch = |id: u64, factors: Vec<WireBacktestFactor>| {
        let mut b = batch(
            id as i64,
            id,
            Arc::new(Input::new(backtest_req(factors), None).unwrap()),
        );
        b.task_id = WorkloadId::BacktestTask(id as i64);
        b.market = correlation::MarketShape {
            securities: 5500,
            latest: Some("2025-12-31".parse().unwrap()),
        };
        b
    };

    let mut s = ComputeScheduler {
        security_count_hint: 5500,
        surplus: HashSet::from([2]),
        ..Default::default()
    };
    // Reflect the observed heavy mounted backtest cost (~700 core-secs / ~1212 trading days).
    s.sample(
        ComputeKind::RunBacktest,
        ChunkExecStats {
            compute_core_secs: 700.0,
            completed_units: 1212,
            ..Default::default()
        },
    );
    let mut nodes = make_nodes(4, 0);
    let now = Instant::now();
    for id in 1..=9 {
        s.submit(
            mounted_batch(id, heavy_mounted_factors()),
            TaskPriority::Normal,
        );
    }

    let snap = s.snapshot(&nodes, true, now);
    assert_eq!(snap.work.len(), 9);
    assert!(
        snap.work
            .iter()
            .all(|w| w.parallelism == MOUNTED_BACKTEST_MODEL_PARALLELISM)
    );
    assert!(
        snap.work.iter().all(|w| w.min_memory_mb > 2_000),
        "expected realistic mounted backtest RAM estimate, got {:?}",
        snap.work
            .iter()
            .map(|w| w.min_memory_mb)
            .collect::<Vec<_>>()
    );

    // First 4 mounted backtests pack onto idle 64C surplus worker 2 (16 threads each = 64C).
    for expected_idx in 1..=4 {
        let choice = s.next(&mut nodes, true, now).unwrap().unwrap();
        assert_eq!(
            choice.worker, 2,
            "task {expected_idx} should pick 64C surplus"
        );
        assert!(choice.demand.memory_mb > 2_000);
        let req_id = 100 + expected_idx;
        let a = s.charge(choice, &nodes[&2], expected_idx, req_id, now);
        assert_eq!(a.load.occupancy, Occupancy::CpuTraining);
        assert_eq!(a.load.threads, 16);
        attach_pending(
            nodes.get_mut(&2).unwrap(),
            req_id,
            WorkloadId::BacktestTask(a.batch_id as i64),
            a.load,
        );
    }
    assert!(nodes.get_mut(&2).unwrap().gap().is_none());

    // 5th mounted backtest spills to idle 4C worker 1 (4 threads, full 40 core-sec window).
    let fifth = s.next(&mut nodes, true, now).unwrap().unwrap();
    assert_eq!(fifth.worker, 1);
    let a5 = s.charge(fifth, &nodes[&1], 5, 105, now);
    assert_eq!(a5.load.occupancy, Occupancy::CpuTraining);
    assert_eq!(a5.load.threads, 4);
    attach_pending(
        nodes.get_mut(&1).unwrap(),
        105,
        WorkloadId::BacktestTask(a5.batch_id as i64),
        a5.load,
    );
    assert!(nodes.get_mut(&1).unwrap().gap().is_none());

    // Even after long Phase 1 elapsed time with fraction=0.0, 4C stays closed.
    {
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq = 2;
        t.request_running_ms.insert(105, 300_000);
        t.request_progress.insert(105, 0.0);
    }
    assert!(nodes.get_mut(&1).unwrap().gap().is_none());

    // Remaining 4 tasks cannot stack onto 4C worker 1 or 64C worker 2.
    assert!(s.next(&mut nodes, true, now).unwrap().is_none());
    for b in s.batches.values().filter(|b| b.active.is_empty()) {
        assert_eq!(b.blocked_reason(), Some(BlockedReason::Worker));
    }

    // Once Phase 2 strategy loop reports progress > 0 with 1 busy thread, reservation shrinks to 1.
    {
        let t = &mut nodes.get_mut(&1).unwrap().telemetry;
        t.report_seq = 3;
        t.request_progress.insert(105, 0.2);
        t.busy_threads = 1;
    }
    assert!(nodes.get_mut(&1).unwrap().gap().is_some());

    // High local RAM usage prevents dispatching a mounted backtest onto 4C local worker 1.
    let mut mem_s = ComputeScheduler {
        security_count_hint: 5500,
        surplus: HashSet::from([2]),
        ..Default::default()
    };
    let mut tight_nodes = make_nodes(4, 22_000);
    tight_nodes.get_mut(&2).unwrap().state = WorkerState::Draining;
    mem_s.submit(
        mounted_batch(20, heavy_mounted_factors()),
        TaskPriority::Normal,
    );
    assert!(mem_s.next(&mut tight_nodes, true, now).unwrap().is_none());
    assert_eq!(
        mem_s.batches[&20].blocked_reason(),
        Some(BlockedReason::Memory)
    );

    // Unmounted backtest stays serial (1 thread) and concentrates on retained 4C worker 1.
    let mut unmounted_s = ComputeScheduler {
        security_count_hint: 5500,
        surplus: HashSet::from([2]),
        ..Default::default()
    };
    let mut clean_nodes = make_nodes(4, 0);
    unmounted_s.submit(mounted_batch(30, vec![]), TaskPriority::Normal);
    let c_un = unmounted_s
        .next(&mut clean_nodes, true, now)
        .unwrap()
        .unwrap();
    assert_eq!(c_un.worker, 1);
    let a_un = unmounted_s.charge(c_un, &clean_nodes[&1], 30, 130, now);
    assert_eq!(a_un.load.occupancy, Occupancy::Serial);
    assert_eq!(a_un.load.threads, 1);

    // Retained 16C matches mounted backtest parallelism (16), so surplus 64C stays protected.
    let mut equal_s = ComputeScheduler {
        security_count_hint: 5500,
        surplus: HashSet::from([2]),
        ..Default::default()
    };
    let mut equal_nodes = make_nodes(16, 0);
    equal_s.submit(
        mounted_batch(40, heavy_mounted_factors()),
        TaskPriority::Normal,
    );
    assert_eq!(
        equal_s
            .next(&mut equal_nodes, true, now)
            .unwrap()
            .unwrap()
            .worker,
        1
    );
}
mod screen_adaptive;
