use super::*;
mod unreadable_fingerprint;

struct Provider(usize);

fn packed(ids: &[i64]) -> ScreenRepChunk {
    let date = "2024-01-01".parse().unwrap();
    let mut blobs = Vec::new();
    let reps = ids
        .iter()
        .map(|&factor_id| {
            let fp = qsuite_factor_types::eval::FactorFingerprint {
                fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
                data_latest_date: date,
                start_date: date,
                end_date: date,
                universe: "all-stock".into(),
                neutralize: qsuite_eval::NeutralizeMode::None,
                sample_days: 1,
                security_count: 4,
                coverage_ratio: 1.0,
                data: match factor_id % 3 {
                    1 => vec![1, 3, -3, -1],
                    2 => vec![-1, -4, 4, 1],
                    _ => vec![1, 4, -4, -1],
                },
            };
            WireCurationRep {
                factor_id,
                fingerprint: WireFingerprint::attach(fp, &mut blobs).unwrap(),
            }
        })
        .collect();
    ScreenRepChunk { reps, blobs }
}

impl ScreenShardProvider for Provider {
    fn full_ids(&self, shard: u32, range: Range<usize>) -> Result<Vec<i64>, ProtoError> {
        Ok(range
            .map(|i| 100 * i64::from(shard) + i as i64 + 1)
            .collect())
    }
    fn delta_for(&self, _: u32, base_revision: u64) -> Option<ScreenShardDelta> {
        let added_ids = match base_revision {
            8 => vec![3, 4],
            9 => vec![4],
            _ => return None,
        };
        Some(ScreenShardDelta {
            base_revision,
            added_ids,
            removed_ids: vec![],
        })
    }
    fn load_reps(
        &self,
        ids: &[i64],
        expanded: usize,
        blob: usize,
        _: &AtomicBool,
    ) -> Result<(usize, ScreenRepChunk), ProtoError> {
        // Simulate an indivisible, large attachment. Shrinking either byte
        // limit on a memory rejection would manufacture a protocol error.
        if expanded < SCREEN_BLOB_BUDGET - 1024 || blob < SCREEN_BLOB_BUDGET - 1024 {
            return Err(ProtoError::TooLarge);
        }
        let count = self.0.min(ids.len());
        Ok((count, packed(&ids[..count])))
    }
}

fn request(count: usize, total: u32) -> LogicalScreenRequest {
    let candidates = packed(&[-1, -2]);
    LogicalScreenRequest {
        domain: "history".into(),
        snapshot_ref: None,
        fp_config_hash: "fp".into(),
        expected_dims: Some((4, 1)),
        threshold: 0.5,
        fp: qsuite_eval::FingerprintConfig {
            sample_days: 1,
            coarse_margin: 0.0,
            low_coverage_fallback: 0.0,
        },
        include_intra_candidates: true,
        signed: false,
        shards: (0..total)
            .map(|shard_id| LogicalScreenShard {
                shard_id,
                total_shards: total,
                probe_base_revision: None,
                target_revision: 10 + u64::from(shard_id),
                representative_count: count,
                estimated_bytes: 1024,
            })
            .collect(),
        candidates: candidates.reps,
        candidate_blobs: candidates.blobs,
    }
}

fn kernel() -> ComputeKernel {
    ComputeKernel::new(
        Arc::new(qsuite_data_engine::SharedDataEngine::new(
            qsuite_store::DataStore::new("unused"),
        )),
        Arc::new(qsuite_eval::ComputePool::new(2)),
        Arc::new(qsuite_eval::DedupPanelCache::new(1024 * 1024)),
    )
}

fn compute(kernel: &ComputeKernel, batch: CurateScreenBatch) -> CurateScreenOutput {
    let ComputeResponse::CurationScreened(out) = kernel
        .execute(ComputeRequest::CurateScreen(batch), &AtomicBool::new(false))
        .unwrap()
    else {
        panic!()
    };
    out
}

fn baseline(req: &LogicalScreenRequest, shard: u32) -> CurateScreenOutput {
    let count = req.shards[shard as usize].representative_count;
    let ids = Provider(count).full_ids(shard, 0..count).unwrap();
    let mut reps = packed(&ids);
    let candidates =
        append_candidate_slice(&req.candidates, &req.candidate_blobs, &mut reps.blobs).unwrap();
    compute(
        &kernel(),
        CurateScreenBatch {
            include_intra_candidates: req.include_intra_candidates && shard == 0,
            scope: ScreenScope::Frame,
            threshold: req.threshold,
            fp: req.fp.clone(),
            signed: req.signed,
            representative_count: count,
            added_reps: reps.reps,
            candidates,
            ..screen_batch_with_blobs(reps.blobs)
        },
    )
}

fn assert_same(chunk: &LogicalScreenChunk, expected: CurateScreenOutput) {
    let CurateScreenOutput::Screened {
        comparisons,
        matches,
    } = expected
    else {
        panic!()
    };
    assert_eq!(chunk.comparisons, comparisons);
    let bits = |row: &Vec<CoarseMatchWire>| {
        row.iter()
            .map(|m| (m.id, m.approx_corr.to_bits(), m.approx_abs_corr.to_bits()))
            .collect::<Vec<_>>()
    };
    assert!(!matches[0].is_empty());
    assert!(chunk.matches.iter().map(bits).eq(matches.iter().map(bits)));
}

type Rx = mpsc::UnboundedReceiver<Outbound>;
async fn receive(rx: &mut Rx) -> (u64, CurateScreenBatch) {
    let Some((_, WsMessage::Binary(bytes))) =
        timeout(Duration::from_secs(5), rx.recv()).await.unwrap()
    else {
        panic!()
    };
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::CurateScreen(b),
        ..
    } = MasterToWorker::decode(&bytes).unwrap()
    else {
        panic!()
    };
    (req_id, b)
}

fn respond(
    c: &WorkerCluster,
    worker: u64,
    id: u64,
    result: Result<CurateScreenOutput, ProtoError>,
) {
    let p = c
        .nodes
        .lock()
        .unwrap()
        .get_mut(&worker)
        .unwrap()
        .complete(id, 1)
        .unwrap();
    let stats = ChunkExecStats {
        compute_core_secs: if result.is_ok() { 0.25 } else { 0.0 },
        ..Default::default()
    };
    p.reply
        .send((
            result
                .map(ComputeResponse::CurationScreened)
                .map_err(Into::into),
            stats,
        ))
        .unwrap();
    c.changed();
}

struct Run {
    job: tokio::task::JoinHandle<Result<Vec<LogicalScreenChunk>, ProtoError>>,
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
}
impl Drop for Run {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}
fn start(c: &Arc<WorkerCluster>, req: LogicalScreenRequest, cap: usize) -> Run {
    c.set_local_enabled(false);
    c.pool
        .write_tx(|tx| tx.execute_batch(crate::store::JOBS_MIGRATIONS[16].sql))
        .unwrap();
    let _ = backend(c);
    let drain = Arc::new(AtomicBool::new(false));
    let mut backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::MiningJob(1),
        watch::channel(false).1,
        drain.clone(),
    );
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    let job = tokio::task::spawn_blocking(move || {
        let mut chunks = Vec::new();
        backend.execute_screen_stream(req, &Provider(cap), &flag, &mut |chunk| {
            chunks.push(chunk);
            Ok(StreamDecision::Continue)
        })?;
        chunks.sort_by_key(|ch| ch.shard_id);
        Ok(chunks)
    });
    Run { job, stop, drain }
}

async fn waiting(c: &WorkerCluster, reason: &str) {
    timeout(Duration::from_secs(3), async {
        loop {
            let actual: Option<String> = c.pool.read().query_row(
                "SELECT last_reason FROM task_resource_waits JOIN tasks USING (task_id, run_epoch)
                 WHERE chunk_key='CurateScreen:shards' AND wait_reason=last_reason",[],|r|r.get(0)
            ).optional().unwrap();
            if actual.as_deref() == Some(reason) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let scheduler = c.scheduler.lock().unwrap();
    assert!(scheduler.leases.is_empty() && scheduler.batches.is_empty());
}

fn hint(c: &WorkerCluster, worker: u64, shard: u32, total: u32, rev: u64) {
    c.screen_revisions.lock().unwrap().insert(
        (
            worker,
            format!("session{worker}"),
            "history".into(),
            screen_bucket_key("history", "fp", shard, total),
        ),
        rev,
    );
}

#[tokio::test]
async fn warm_later_shard_wins_before_cold_and_next_round_sends_no_history() {
    let (_dir, c) = cluster();
    let mut first = attach(&c, 2);
    let mut second = attach(&c, 3);
    let (a, b) = (kernel(), kernel());
    let req = request(4, 2);
    let mut uploaded = Vec::new();
    // Start empty, then evict only shard 0. In request order the cold shard
    // would take worker 2, forcing both shards to upload.
    for round in 0..3 {
        if round == 1 {
            c.clear_screen_revisions(3);
        }
        let mut wave = req.clone();
        if round == 0 {
            wave.shards.reverse();
            wave.include_intra_candidates = false;
        }
        let mut run = start(&c, wave.clone(), 4);
        let (ra, ba) = receive(&mut first).await;
        let (rb, bb) = receive(&mut second).await;
        assert_eq!((ba.new_revision, bb.new_revision), (11, 10));
        uploaded.push(ba.added_reps.len() + bb.added_reps.len());
        assert_eq!(
            ba.blobs.len() + bb.blobs.len(),
            req.candidate_blobs.len() * 2 + uploaded[round] * packed(&[1]).blobs.len()
        );
        if round == 1 {
            // Worker 2 can serve both shards now. Only it can serve shard 1.
            assert!(matches!(
                compute(&a, bb.clone()),
                CurateScreenOutput::Screened { .. }
            ));
            hint(&c, 2, 0, 2, 10);
        }
        respond(&c, 3, rb, Ok(compute(&b, bb)));
        respond(&c, 2, ra, Ok(compute(&a, ba)));
        let chunks = (&mut run.job).await.unwrap().unwrap();
        assert_eq!(chunks.len(), 2);
        for ch in chunks {
            assert_same(&ch, baseline(&wave, ch.shard_id));
        }
    }
    assert_eq!(uploaded, [8, 4, 0]);
}

#[tokio::test]
async fn cheapest_delta_then_eviction_falls_back_to_another_warm_session() {
    let (_dir, c) = cluster();
    let mut a = attach(&c, 2);
    let mut b = attach(&c, 3);
    hint(&c, 2, 0, 1, 8);
    hint(&c, 3, 0, 1, 9);
    let mut req = request(4, 1);
    req.shards[0].probe_base_revision = Some(9);
    let mut run = start(&c, req.clone(), 4);
    let (id, delta) = receive(&mut b).await;
    assert_eq!((delta.base_revision, delta.added_reps.len()), (9, 1));
    respond(&c, 3, id, Ok(compute(&kernel(), delta)));
    let (id, delta) = receive(&mut a).await;
    assert_eq!((delta.base_revision, delta.added_reps.len()), (8, 2));
    let worker = kernel();
    let warm = packed(&[1, 2]);
    let warmed = compute(
        &worker,
        CurateScreenBatch {
            bucket_key: delta.bucket_key.clone(),
            new_revision: 8,
            added_reps: warm.reps,
            representative_count: 2,
            ..screen_batch_with_blobs(warm.blobs)
        },
    );
    assert!(matches!(warmed, CurateScreenOutput::Screened { .. }));
    respond(&c, 2, id, Ok(compute(&worker, delta)));
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_same(&chunks[0], baseline(&req, 0));
    assert_eq!(c.screen_revisions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn rejected_tail_shrinks_to_one_waits_and_resumes_without_replaying_prefix() {
    let (_dir, c) = cluster();
    let mut a = attach(&c, 2);
    c.set_retry_backoff_base(Duration::from_secs(30));
    c.set_resource_wait_timeout(Duration::from_millis(5));
    let req = request(64, 1);
    let mut run = start(&c, req.clone(), 32);
    let (id, head) = receive(&mut a).await;
    assert_eq!(head.added_reps.len(), 32);
    assert!(head.include_intra_candidates);
    respond(&c, 2, id, Ok(compute(&kernel(), head)));
    for count in [32, 16, 8, 4, 2, 1] {
        let (id, tail) = receive(&mut a).await;
        assert_eq!(tail.added_reps.len(), count);
        assert_eq!(tail.added_reps[0].factor_id, 33);
        assert!(!tail.include_intra_candidates);
        respond(
            &c,
            2,
            id,
            Err(ProtoError::InsufficientMemory("full".into())),
        );
    }
    waiting(&c, "memory").await;
    timeout(Duration::from_secs(3), async {
        while c.load_resource_wait_ms(1, 1, "CurateScreen:shards") < 5 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(a.is_empty());
    let mut b = attach(&c, 3);
    c.changed();
    let worker = kernel();
    for i in 33..=64 {
        let (id, tail) = receive(&mut b).await;
        assert_eq!(tail.added_reps.len(), 1);
        assert_eq!(tail.added_reps[0].factor_id, i);
        assert_eq!((tail.base_revision, tail.new_revision), (0, 0));
        respond(&c, 3, id, Ok(compute(&worker, tail)));
    }
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_same(&chunks[0], baseline(&req, 0));
    assert!(c.screen_revisions.lock().unwrap().is_empty());
    let (secs, reason, waits): (f64, Option<String>, i64) = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs,wait_reason,(SELECT count(*) FROM task_resource_waits)
         FROM tasks JOIN task_stats USING(task_id) WHERE task_id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(secs.to_bits(), 8.25_f64.to_bits());
    assert_eq!((reason, waits), (None, 0));
}

#[tokio::test]
async fn capacity_update_wakes_single_rep_and_old_reply_cannot_warm_new_session() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    c.set_retry_backoff_base(Duration::from_secs(30));
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .memory_used_mb = 512;
    let req = request(1, 1);
    let mut run = start(&c, req.clone(), 1);
    let (id, _) = receive(&mut rx).await;
    respond(
        &c,
        2,
        id,
        Err(ProtoError::ResourceLimitExceeded("capacity".into())),
    );
    waiting(&c, "memory").await;
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .memory_used_mb = 0;
    c.changed();
    let (id, b) = receive(&mut rx).await;
    assert_eq!(b.added_reps.len(), 1);
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .hello
        .session_id = "replacement".into();
    respond(&c, 2, id, Ok(compute(&kernel(), b)));
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_same(&chunks[0], baseline(&req, 0));
    assert!(c.screen_revisions.lock().unwrap().is_empty());
}

#[tokio::test]
async fn resource_wait_cancels_on_stop_or_drain_and_clears_task_reason() {
    for (error, reason, drain) in [
        (
            ProtoError::InsufficientMemory("full".into()),
            "memory",
            false,
        ),
        (ProtoError::ResourceBusy("busy".into()), "backoff", true),
        (
            ProtoError::InsufficientTemporaryDisk("disk".into()),
            "temporary_disk",
            false,
        ),
    ] {
        let (_dir, c) = cluster();
        let mut rx = attach(&c, 2);
        c.set_retry_backoff_base(Duration::from_secs(30));
        let mut run = start(&c, request(1, 1), 1);
        let (id, _) = receive(&mut rx).await;
        respond(&c, 2, id, Err(error));
        waiting(&c, reason).await;
        if drain {
            run.drain.store(true, Ordering::Release);
        } else {
            run.stop.store(true, Ordering::Release);
        }
        let result = timeout(Duration::from_secs(3), &mut run.job)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(result, Err(ProtoError::Cancelled)));
        let cleared: bool = c
            .pool
            .read()
            .query_row(
                "SELECT wait_reason IS NULL AND wait_started_at IS NULL FROM tasks WHERE task_id=1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(cleared);
        assert!(c.nodes.lock().unwrap()[&2].pending.is_empty());
    }
}

#[tokio::test]
async fn expired_probe_rebuilds_once_and_signed_multiframe_hits_match_full_bucket() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    let mut req = request(5, 1);
    req.signed = true;
    req.shards[0].probe_base_revision = Some(10);
    let mut run = start(&c, req.clone(), 2);
    let worker = kernel();
    let mut base = 0;
    for count in [0, 2, 2, 1] {
        let (id, b) = receive(&mut rx).await;
        assert_eq!(b.added_reps.len(), count);
        if count == 0 {
            assert_eq!(b.scope, ScreenScope::Bucket);
        } else {
            assert_eq!(b.scope, ScreenScope::Frame);
            assert_eq!(b.base_revision, base);
            base = b.new_revision;
        }
        respond(&c, 2, id, Ok(compute(&worker, b)));
    }
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(base, 10);
    assert_eq!(chunks.len(), 1);
    assert_same(&chunks[0], baseline(&req, 0));
    assert_eq!(c.screen_revisions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn invalid_or_oversized_rep_fails_without_waiting_for_capacity() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    let mut oversized = start(&c, request(1, 1), 0);
    assert!(matches!(
        (&mut oversized.job).await.unwrap(),
        Err(ProtoError::TooLarge)
    ));
    let mut damaged = start(&c, request(1, 1), 1);
    let (id, _) = receive(&mut rx).await;
    respond(
        &c,
        2,
        id,
        Err(ProtoError::Invalid("fingerprint blob digest mismatch")),
    );
    assert!(
        matches!((&mut damaged.job).await.unwrap(),Err(ProtoError::Config(msg)) if msg.contains("digest mismatch"))
    );
    assert!(c.scheduler.lock().unwrap().leases.is_empty());
}

#[tokio::test]
async fn candidate_ranges_reuse_revision_and_emit_cross_range_pairs_once() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    let mut req = request(1, 1);
    let width = 1024 * 1024;
    let n = SCREEN_BLOB_BUDGET / 2 / width;
    // Share a single real compressed attachment across candidate descriptors.
    let date = "2024-01-01".parse().unwrap();
    req.candidate_blobs.clear();
    let fp = WireFingerprint::attach(
        qsuite_factor_types::eval::FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp").unwrap(),
            data_latest_date: date,
            start_date: date,
            end_date: date,
            universe: "all-stock".into(),
            neutralize: qsuite_eval::NeutralizeMode::None,
            sample_days: 1,
            security_count: width,
            coverage_ratio: 1.0,
            data: vec![1; width],
        },
        &mut req.candidate_blobs,
    )
    .unwrap();
    req.expected_dims = Some((width, 1));
    req.candidates = (1..=n + 1)
        .map(|i| WireCurationRep {
            factor_id: -(i as i64),
            fingerprint: fp.clone(),
        })
        .collect();
    hint(&c, 2, 0, 1, 10);
    let mut run = start(&c, req, 1);
    for (cnt, history, cross) in [(n, 1, 0), (1, 1, 0), (1, 0, n)] {
        let (id, b) = receive(&mut rx).await;
        assert_eq!(
            (b.base_revision, b.new_revision),
            (10 * history, 10 * history)
        );
        assert_eq!(b.candidates.len(), cnt);
        assert_eq!(b.added_reps.len(), cross);
        assert_eq!(b.include_intra_candidates, cross == 0);
        let comparisons = (cnt * (cnt - 1) / 2 + cnt * (history as usize + cross)) as u64;
        reply_screen(
            &c,
            2,
            id,
            CurateScreenOutput::Screened {
                comparisons,
                matches: vec![vec![]; cnt],
            },
        );
    }
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(
        chunks
            .iter()
            .map(|ch| ch.candidate_range.clone())
            .collect::<Vec<_>>(),
        [0..n, n..n + 1, n..n + 1]
    );
    assert_eq!(
        chunks.iter().map(|ch| ch.comparisons).sum::<u64>(),
        ((n + 1) * (n + 2) / 2) as u64
    );
}

#[tokio::test]
async fn empty_cache_report_skips_stale_probe_and_low_headroom_limits_rejected_frame() {
    let (_dir, c) = cluster();
    let mut rx = attach(&c, 2);
    let mut req = request(6, 1);
    req.shards[0].probe_base_revision = Some(10);
    hint(&c, 2, 0, 1, 10);
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .cache_telemetry_v2 = true;
    let mut run = start(&c, req.clone(), 6);
    let (id, b) = receive(&mut rx).await;
    assert_eq!((b.scope, b.added_reps.len()), (ScreenScope::Frame, 6));
    assert!(c.screen_revisions.lock().unwrap().is_empty());
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .memory_used_mb = 2048;
    respond(
        &c,
        2,
        id,
        Err(ProtoError::InsufficientMemory("full".into())),
    );
    // Even a single fingerprint cannot fit. Check that admission happens
    // before transmission and releases the pinned node while we wait.
    waiting(&c, "memory").await;
    assert!(rx.is_empty());
    c.nodes
        .lock()
        .unwrap()
        .get_mut(&2)
        .unwrap()
        .telemetry
        .memory_used_mb = 0;
    c.changed();
    let worker = kernel();
    for rep in 1..=6 {
        let (id, b) = receive(&mut rx).await;
        assert_eq!(b.added_reps.len(), 1);
        assert_eq!(b.added_reps[0].factor_id, rep);
        let charged = c
            .scheduler
            .lock()
            .unwrap()
            .leases
            .values()
            .find(|lease| lease.req_id == id)
            .unwrap()
            .memory_mb;
        assert_eq!(
            charged,
            b.private_memory_bytes().unwrap().div_ceil(1024 * 1024)
        );
        respond(&c, 2, id, Ok(compute(&worker, b)));
    }
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_same(&chunks[0], baseline(&req, 0));
}

#[tokio::test]
async fn rejected_session_reconnects_during_worker_wait_without_inheriting_cooldown() {
    let (_dir, c) = cluster();
    let mut old = attach(&c, 2);
    c.set_retry_backoff_base(Duration::from_secs(30));
    hint(&c, 2, 0, 1, 10);
    let req = request(1, 1);
    let mut run = start(&c, req.clone(), 1);
    let (id, b) = receive(&mut old).await;
    assert!(b.added_reps.is_empty());
    respond(
        &c,
        2,
        id,
        Err(ProtoError::InsufficientMemory("full".into())),
    );
    waiting(&c, "memory").await;
    c.nodes.lock().unwrap().remove(&2);
    c.changed();
    waiting(&c, "worker").await;
    let (mut replacement, mut rx) = node(2, 2);
    replacement.hello.session_id = "new-session".into();
    c.nodes.lock().unwrap().insert(2, replacement);
    c.changed();
    let (id, b) = receive(&mut rx).await;
    assert_eq!((b.base_revision, b.added_reps.len()), (0, 1));
    respond(&c, 2, id, Ok(compute(&kernel(), b)));
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_eq!(chunks.len(), 1);
    assert_same(&chunks[0], baseline(&req, 0));
}

#[tokio::test]
async fn transient_failure_discards_hint_and_missing_capability_fails_promptly() {
    let (_dir, c) = cluster();
    let mut a = attach(&c, 2);
    let mut b = attach(&c, 3);
    hint(&c, 2, 0, 1, 10);
    let req = request(1, 1);
    let mut run = start(&c, req.clone(), 1);
    let (id, _) = receive(&mut a).await;
    respond(&c, 2, id, Err(ProtoError::Storage("disconnected".into())));
    let (id, batch) = receive(&mut b).await;
    assert_eq!(batch.scope, ScreenScope::Frame);
    respond(&c, 3, id, Ok(compute(&kernel(), batch)));
    let chunks = (&mut run.job).await.unwrap().unwrap();
    assert_same(&chunks[0], baseline(&req, 0));
    assert!(c.screen_revisions.lock().unwrap().keys().all(|k| k.0 == 3));
    for n in c.nodes.lock().unwrap().values_mut() {
        n.hello.capabilities.compute_kinds.clear();
    }
    let mut missing = start(&c, req, 1);
    assert!(matches!(
        (&mut missing.job).await.unwrap(),
        Err(ProtoError::CapabilityUnavailable(_))
    ));
}
