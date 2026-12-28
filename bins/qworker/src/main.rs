mod builder;
mod cas;
mod config;
use builder::StrategyBuilder;
use cas::CasMarketStore;
use clap::Parser;
use config::Config;
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache};
use qsuite_store::{CryptoDataStore, DataStore};
use qsuite_worker_proto::{
    observe::{ReplyState, WorkerSample},
    ws::{WebSocket, WsMessage},
    *,
};
use std::{
    collections::{BTreeMap, HashMap},
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
    time::{Instant, sleep, sleep_until, timeout},
};

#[derive(Parser)]
#[command(subcommand_negates_reqs = true, args_conflicts_with_subcommands = true)]
struct Args {
    #[arg(long, required = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}
#[derive(clap::Subcommand)]
enum Command {
    InspectStrategy {
        strategy: PathBuf,
        #[arg(long, default_value="json",value_parser=["json"])]
        format: String,
    },
}

struct InflightEstimate {
    active_time: Duration,
    last_update: Option<Instant>,
    initial_est_core_secs: f64,
    consumed_core_secs: f64,
    est_core_secs: f64,
    progress_fraction: Option<f64>,
    parallelism: usize,
}

#[allow(
    clippy::float_arithmetic,
    reason = "Estimated remaining core-seconds telemetry"
)]
fn update_remaining(
    estimates: &mut HashMap<u64, InflightEstimate>,
    telemetry: &mut WorkerTelemetry,
) {
    let now = Instant::now();
    let active = estimates
        .iter()
        .filter(|(id, e)| e.last_update.is_some() && !telemetry.memory_waiters.contains(id))
        .count()
        .max(1);
    let share = telemetry.effective_threads.max(1) as f64 / active as f64;
    telemetry.request_progress.clear();
    telemetry.remaining_core_secs = estimates
        .iter_mut()
        .map(|(id, est)| {
            if let Some(frac) = est.progress_fraction.filter(|f| f.is_finite()) {
                telemetry.request_progress.insert(*id, frac);
            }
            if let Some(previous) = est.last_update {
                est.last_update = Some(now);
                if !telemetry.memory_waiters.contains(id) {
                    let interval = now.saturating_duration_since(previous);
                    est.active_time += interval;
                    let elapsed = interval.as_secs_f64();
                    let threads = share.min(est.parallelism.max(1) as f64);
                    est.consumed_core_secs += elapsed * threads;
                    est.est_core_secs = estimate_remaining_core_secs(
                        est.initial_est_core_secs,
                        est.consumed_core_secs,
                        est.progress_fraction,
                        est.parallelism,
                    );
                }
                telemetry
                    .request_running_ms
                    .insert(*id, est.active_time.as_millis() as u64);
            }
            if est.est_core_secs.is_finite() {
                est.est_core_secs.max(0.0)
            } else {
                0.0
            }
        })
        .sum::<f64>();
    if !telemetry.remaining_core_secs.is_finite() {
        telemetry.remaining_core_secs = 0.0;
    }
}

#[test]
fn one_waiting_request_does_not_freeze_its_peer() {
    let mut estimates = HashMap::from([1, 2].map(|id| {
        (
            id,
            InflightEstimate {
                active_time: Duration::ZERO,
                last_update: Some(Instant::now() - Duration::from_secs(2)),
                initial_est_core_secs: 10.,
                consumed_core_secs: 0.,
                est_core_secs: 10.,
                progress_fraction: None,
                parallelism: 1,
            },
        )
    }));
    let mut t = WorkerTelemetry {
        effective_threads: 2,
        wait_reason: Some("memory".into()),
        memory_waiters: vec![1],
        ..Default::default()
    };
    update_remaining(&mut estimates, &mut t);
    assert!(t.remaining_core_secs <= 18. && t.remaining_core_secs > 10.);
    assert_eq!(t.request_running_ms[&1], 0);
    assert!(t.request_running_ms[&2] >= 2000);
    estimates.remove(&2);
    update_remaining(&mut estimates, &mut t);
    assert_eq!(t.remaining_core_secs, 10.);
}

#[test]
fn remaining_core_secs_uses_min_of_time_and_progress_and_freezes_on_memory_wait() {
    let mut estimates = HashMap::from([(
        7,
        InflightEstimate {
            active_time: Duration::ZERO,
            last_update: Some(Instant::now() - Duration::from_secs(1)),
            initial_est_core_secs: 100.,
            consumed_core_secs: 0.,
            est_core_secs: 100.,
            progress_fraction: Some(0.6),
            parallelism: 1,
        },
    )]);
    let mut t = WorkerTelemetry {
        effective_threads: 4,
        ..Default::default()
    };
    update_remaining(&mut estimates, &mut t);
    // Progress implies 40s remaining, time implies ~99s remaining -> min is 40s.
    assert!((t.remaining_core_secs - 40.0).abs() < 1e-6);
    assert_eq!(t.request_progress.get(&7), Some(&0.6));

    // Memory wait freezes remaining_core_secs and active_time even with elapsed time.
    estimates.get_mut(&7).unwrap().last_update = Some(Instant::now() - Duration::from_secs(5));
    let active_before = estimates[&7].active_time;
    t.wait_reason = Some("memory".into());
    t.memory_waiters = vec![7];
    update_remaining(&mut estimates, &mut t);
    assert!((t.remaining_core_secs - 40.0).abs() < 1e-6);
    assert_eq!(estimates[&7].active_time, active_before);

    // Early stop jumps fraction to 1.0 -> drops to floor when active again, 0 on removal.
    t.wait_reason = None;
    t.memory_waiters.clear();
    estimates.get_mut(&7).unwrap().progress_fraction = Some(1.0);
    update_remaining(&mut estimates, &mut t);
    assert!((t.remaining_core_secs - 0.001).abs() < 1e-6);
    estimates.remove(&7);
    update_remaining(&mut estimates, &mut t);
    assert_eq!(t.remaining_core_secs, 0.0);
    assert!(t.request_progress.is_empty());

    // Non-finite initial estimates and consumed times never leak NaN/Inf into telemetry.
    for (bad, consumed) in [
        (f64::NAN, 0.0),
        (f64::INFINITY, 0.0),
        (f64::NEG_INFINITY, 0.0),
        (10.0, f64::INFINITY),
    ] {
        let mut bad_est = HashMap::from([(
            3,
            InflightEstimate {
                active_time: Duration::ZERO,
                last_update: Some(Instant::now() - Duration::from_secs(1)),
                initial_est_core_secs: bad,
                consumed_core_secs: consumed,
                est_core_secs: bad,
                progress_fraction: Some(0.5),
                parallelism: 1,
            },
        )]);
        update_remaining(&mut bad_est, &mut t);
        assert!(t.remaining_core_secs.is_finite());
        assert!(t.remaining_core_secs >= 0.0);
    }
}

#[test]
fn telemetry_preserves_tiny_progress_and_ignores_invalid_fractions() {
    let tiny = f64::from_bits(1);
    let mut estimates = HashMap::from([(
        1,
        InflightEstimate {
            active_time: Duration::from_secs(10),
            last_update: Some(Instant::now()),
            initial_est_core_secs: 160.,
            consumed_core_secs: 160.,
            est_core_secs: 160.,
            progress_fraction: Some(tiny),
            parallelism: 16,
        },
    )]);
    let mut t = WorkerTelemetry {
        effective_threads: 16,
        ..Default::default()
    };
    update_remaining(&mut estimates, &mut t);
    assert_eq!(t.request_progress[&1], tiny);
    assert_eq!(t.remaining_core_secs, 160.);

    estimates.get_mut(&1).unwrap().progress_fraction = Some(f64::NAN);
    update_remaining(&mut estimates, &mut t);
    assert!(t.request_progress.is_empty());
    assert_eq!(t.remaining_core_secs, 40.);
}

#[test]
fn remaining_core_secs_extrapolates_slow_progress_and_holds_overrun_floor() {
    let mut estimates = HashMap::from([(
        1,
        InflightEstimate {
            active_time: Duration::ZERO,
            last_update: Some(Instant::now() - Duration::from_secs(10)),
            initial_est_core_secs: 160.,
            consumed_core_secs: 0.,
            est_core_secs: 160.,
            progress_fraction: Some(0.2),
            parallelism: 16,
        },
    )]);
    let mut t = WorkerTelemetry {
        effective_threads: 16,
        ..Default::default()
    };
    update_remaining(&mut estimates, &mut t);
    // 160 core-secs consumed at 20% implies total ~800 core-secs -> ~640 remaining.
    assert!(t.remaining_core_secs >= 639.0 && t.remaining_core_secs <= 650.0);

    // Unresolved overrun (no progress or 0.0) retains REFILL/2 * parallelism = 40 core-secs.
    for frac in [None, Some(0.0)] {
        let mut unresolved = HashMap::from([(
            2,
            InflightEstimate {
                active_time: Duration::ZERO,
                last_update: Some(Instant::now() - Duration::from_secs(20)),
                initial_est_core_secs: 160.,
                consumed_core_secs: 0.,
                est_core_secs: 160.,
                progress_fraction: frac,
                parallelism: 16,
            },
        )]);
        update_remaining(&mut unresolved, &mut t);
        assert!((t.remaining_core_secs - 40.0).abs() < 1e-6);
    }
}
fn encode_worker_response(
    req_id: u64,
    result: Result<ComputeResponse, ComputeErrorWire>,
    stats: ChunkExecStats,
    telemetry: WorkerTelemetry,
    fallback: &mut bool,
) -> Result<Vec<u8>, ProtoError> {
    WorkerToMaster::Response {
        req_id,
        result,
        stats,
        telemetry: telemetry.clone(),
    }
    .encode()
    .or_else(|error| match error {
        ProtoError::TooLarge | ProtoError::Invalid(_) | ProtoError::Json(_) => {
            *fallback = true;
            WorkerToMaster::Response {
                req_id,
                result: Err(error.into()),
                stats: ChunkExecStats {
                    completed_units: 0,
                    ..stats
                },
                telemetry,
            }
            .encode()
        }
        other => Err(other),
    })
}

fn response_panel_scope(result: &Result<ComputeResponse, ProtoError>) -> Option<&str> {
    match result {
        Ok(ComputeResponse::CombinePrepared(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::CombineShardCompleted(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::CombineCompleted(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::CombineEvaluated(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::CurationPrepared(out)) => {
            out.stock.as_ref().and_then(|s| s.panel_scope.as_deref())
        }
        Ok(ComputeResponse::CurationInspected(out)) => Some(&out.meta.panel_scope),
        Ok(ComputeResponse::SeedEvalPrepared(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::BacktestCompleted(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::FactorScoresExported(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::SeedsEvaluated(out)) => Some(&out.panel_scope),
        Ok(ComputeResponse::CandidatesEvaluated(out)) => Some(&out.meta.panel_scope),
        Ok(ComputeResponse::GpBatchEvaluated(out)) => Some(&out.meta.panel_scope),
        Ok(
            ComputeResponse::FingerprintsComputed(out)
            | ComputeResponse::FingerprintsRefreshed(out),
        ) => Some(&out.meta.panel_scope),
        _ => None,
    }
}

#[test]
fn response_panel_scope_registers_gp_batch_evaluated() {
    let out = ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
        meta: ContextMeta {
            warmup_days: 0,
            fp_config_hash: "h".into(),
            panel_scope: "gp-scope-1".into(),
            expected_dims: (1, 1),
        },
        items: Vec::new(),
        perf: Default::default(),
        batch: Default::default(),
        blobs: Vec::new(),
    });
    assert_eq!(response_panel_scope(&Ok(out)), Some("gp-scope-1"));
}

#[test]
fn encode_worker_response_converts_encode_error_to_per_request_failure() {
    let bad = ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
        meta: ContextMeta {
            warmup_days: 0,
            fp_config_hash: "h".into(),
            panel_scope: "s".into(),
            expected_dims: (1, 1),
        },
        items: vec![EvalGpBatchItemResult {
            key_id: 0,
            metrics: Ok(qsuite_factor_types::gp::GpFastMetrics {
                coverage_ratio: f64::NAN,
                max_tie_ratio: 0.0,
                ic_periods: 0,
                rank_ic_mean: None,
                rank_ic_std: None,
                rank_ic_ann_ir: None,
                pos_subperiod_ratio: 0.0,
                rank_autocorr_1d: None,
                viable: false,
            }),
            fingerprint: None,
        }],
        perf: Default::default(),
        batch: Default::default(),
        blobs: Vec::new(),
    });
    let mut fallback = false;
    let frame = encode_worker_response(
        55,
        Ok(bad),
        ChunkExecStats {
            completed_units: 3,
            ..Default::default()
        },
        WorkerTelemetry::default(),
        &mut fallback,
    )
    .unwrap();
    assert!(fallback);
    let WorkerToMaster::Response {
        req_id,
        result: Err(err),
        stats,
        ..
    } = WorkerToMaster::decode(&frame).unwrap()
    else {
        panic!("expected per-request error response");
    };
    assert_eq!(req_id, 55);
    assert_eq!(stats.completed_units, 0);
    assert_eq!(err.kind, ErrorKind::DeterministicInput);
    assert!(err.message.contains("non-finite GP fast metric"));
}

struct ReportOrder {
    next_seq: u64,
    next_send_seq: u64,
    pending: BTreeMap<u64, Option<WsMessage>>,
}
impl Default for ReportOrder {
    fn default() -> Self {
        Self {
            next_seq: 0,
            next_send_seq: 1,
            pending: BTreeMap::new(),
        }
    }
}
struct PendingSeqGuard<'a> {
    reports: &'a SessionReports,
    seq: Option<u64>,
}
impl Drop for PendingSeqGuard<'_> {
    fn drop(&mut self) {
        if let Some(seq) = self.seq.take() {
            let _ = self.reports.finish_seq(seq, None);
        }
    }
}
struct SessionReports {
    session_id: String,
    order: Mutex<ReportOrder>,
    drain: Arc<AtomicBool>,
    last_degraded: AtomicBool,
    estimates: Mutex<HashMap<u64, InflightEstimate>>,
    output: mpsc::UnboundedSender<WsMessage>,
}
impl SessionReports {
    fn needs_recovery_report(&self) -> bool {
        self.last_degraded.load(Ordering::Acquire)
    }

    fn finish_seq(&self, seq: u64, frame: Option<WsMessage>) -> Result<(), ProtoError> {
        let mut order = self.order.lock().unwrap();
        order.pending.insert(seq, frame);
        let mut closed = false;
        loop {
            let next_seq = order.next_send_seq;
            let Some(next) = order.pending.remove(&next_seq) else {
                break;
            };
            order.next_send_seq += 1;
            if let Some(msg) = next
                && self.output.send(msg).is_err()
            {
                closed = true;
            }
        }
        if closed {
            Err(ProtoError::Invalid("writer closed"))
        } else {
            Ok(())
        }
    }

    fn send_with(
        &self,
        done_id: Option<u64>,
        total_threads: usize,
        snapshot: impl FnOnce() -> WorkerTelemetry,
        encode: impl FnOnce(WorkerTelemetry) -> Result<Vec<u8>, ProtoError>,
    ) -> Result<(), ProtoError> {
        // Hold `order` across snapshot, sequence assignment, estimate update, and
        // `last_degraded` so stale telemetry can never receive a higher `report_seq`,
        // while keeping frame encoding outside the lock.
        let (seq, telemetry) = {
            let mut order = self.order.lock().unwrap();
            let mut telemetry = snapshot();
            telemetry.session_id.clone_from(&self.session_id);
            let mut estimates = self.estimates.lock().unwrap();
            if let Some(id) = done_id {
                estimates.remove(&id);
            }
            telemetry.inflight_chunks = estimates.len();
            if estimates.is_empty() {
                telemetry.busy_threads = 0;
            }
            update_remaining(&mut estimates, &mut telemetry);
            order.next_seq += 1;
            let seq = order.next_seq;
            telemetry.report_seq = seq;
            self.last_degraded.store(
                telemetry.memory_pressure || telemetry.effective_threads < total_threads,
                Ordering::Release,
            );
            (seq, telemetry)
        };
        let mut guard = PendingSeqGuard {
            reports: self,
            seq: Some(seq),
        };
        let frame = encode(telemetry)?;
        guard.seq = None;
        self.finish_seq(seq, Some(WsMessage::Binary(frame)))
    }

    fn send(
        &self,
        worker: &Worker,
        done: Option<(
            u64,
            Result<ComputeResponse, ComputeErrorWire>,
            ChunkExecStats,
        )>,
    ) -> Result<ReplyState, ProtoError> {
        let mut fallback = false;
        let done_id = done.as_ref().map(|(id, _, _)| *id);
        let total_threads = worker.kernel.num_threads();
        self.send_with(
            done_id,
            total_threads,
            || {
                let mut telemetry = worker.kernel.report(&worker.guard);
                telemetry.warm_scopes = worker.warm.lock().unwrap().clone();
                if let Some(cas) = &worker.cas {
                    telemetry.cas_disk_used_mb = cas.used_disk_bytes() / 1048576;
                }
                if let Some(cas) = &worker.crypto_cas {
                    telemetry.cas_disk_used_mb += cas.used_disk_bytes() / 1048576;
                }
                telemetry
            },
            |telemetry| {
                if let Some((req_id, result, stats)) = done {
                    encode_worker_response(req_id, result, stats, telemetry, &mut fallback)
                } else {
                    WorkerToMaster::Telemetry(telemetry).encode()
                }
            },
        )?;
        Ok(if fallback {
            ReplyState::Fallback
        } else {
            ReplyState::Submitted
        })
    }
}

fn apply_rank_corr_error_fallback(
    sample: &mut Option<WorkerSample>,
    result: &Result<ComputeResponse, ProtoError>,
) {
    if let Err(err) = result
        && let Some(rc) = sample.as_mut().and_then(|s| s.probe.rank_corr.as_mut())
    {
        rc.error_kind.get_or_insert_with(|| err.error_kind());
        rc.failed_phase.get_or_insert("panic");
    }
}

struct Worker {
    kernel: ComputeKernel,
    cas: Option<Arc<CasMarketStore>>,
    builder: Option<StrategyBuilder>,
    crypto_cas: Option<Arc<CasMarketStore>>,
    warm: Mutex<Vec<String>>,
    guard: Arc<IncrementalMemoryGuard>,
    capabilities: WorkerCapabilities,
}
impl Worker {
    fn new(cfg: &Config) -> Result<Self, ProtoError> {
        let hello = &cfg.hello;
        let (cas, crypto_cas) = if hello.kind == WorkerKind::Remote {
            let limit = hello.cas_disk_limit_mb.saturating_mul(1048576);
            (
                Some(Arc::new(
                    CasMarketStore::new(
                        cfg.root.clone(),
                        limit,
                        cfg.master.clone(),
                        cfg.token.clone(),
                    )
                    .map_err(|e| ProtoError::Config(e.to_string()))?,
                )),
                Some(Arc::new(
                    CasMarketStore::new_crypto(
                        cfg.root.join("crypto"),
                        limit,
                        cfg.master.clone(),
                        cfg.token.clone(),
                    )
                    .map_err(|e| ProtoError::Config(e.to_string()))?,
                )),
            )
        } else {
            (None, None)
        };
        let store = if let Some(cas) = &cas {
            DataStore::with_resolver(&cfg.root, cas.clone())
        } else {
            DataStore::new(&cfg.root)
        };
        let crypto_store = if let Some(cas) = &crypto_cas {
            CryptoDataStore::with_resolver(cfg.root.join("crypto"), cas.clone())
        } else {
            CryptoDataStore::new(cfg.root.join("crypto"))
        };
        let shared_cache_bytes = (hello
            .field_cache_limit_mb
            .saturating_add(hello.dedup_cache_limit_mb) as usize)
            .saturating_mul(1048576);
        let field_cap = cfg
            .explicit_field_cache_mb
            .map(|mb| (mb.min(hello.field_cache_limit_mb) as usize).saturating_mul(1048576));
        let panel_cap = cfg
            .explicit_dedup_cache_mb
            .map(|mb| (mb.min(hello.dedup_cache_limit_mb) as usize).saturating_mul(1048576));
        let screen_cap = (hello.dedup_cache_limit_mb as usize).saturating_mul(1048576);
        let builder = match &cfg.strategy_builder {
            Some(bc) => Some(
                StrategyBuilder::new(
                    bc.cargo_bin.clone(),
                    std::env::current_exe().unwrap_or_else(|_| "qworker".into()),
                    bc.work_dir.clone(),
                    Duration::from_secs(bc.max_timeout_secs),
                )
                .map_err(|e| ProtoError::Config(format!("invalid strategy_builder config: {e}")))?,
            ),
            None => None,
        };
        let kernel = ComputeKernel::new(
            Arc::new(SharedDataEngine::with_field_cache_bytes(
                store,
                field_cap.unwrap_or(shared_cache_bytes),
            )),
            Arc::new(ComputePool::new(hello.compute_threads)),
            Arc::new(DedupPanelCache::new(
                panel_cap.unwrap_or(shared_cache_bytes),
            )),
        )
        .with_crypto_store(crypto_store)
        .with_shared_cache_budget(shared_cache_bytes)
        .with_explicit_cache_caps(field_cap, panel_cap, Some(screen_cap))
        .with_lgbm_library_path(cfg.lightgbm_library_path.clone())
        .with_plugin_cache_dir(cfg.plugin_cache_dir.clone(), cfg.plugin_cache_limits)?;
        if hello.capabilities.gru_backend == GruBackendCapability::Cpu {
            let candle_threads = qsuite_worker_proto::candle_cpu_threads();
            if candle_threads > 1 {
                eprintln!(
                    "qworker WARN: GRU CPU backend detected candle_core thread count={candle_threads}; set CANDLE_NUM_THREADS=1 RAYON_NUM_THREADS=1 to avoid BarrierPool lock contention"
                );
            }
        }
        Ok(Self {
            guard: kernel.memory_guard(hello),
            capabilities: hello.capabilities.clone(),
            kernel,
            cas,
            builder,
            crypto_cas,
            warm: Mutex::default(),
        })
    }
    fn execute(
        &self,
        req_id: u64,
        manifest: Option<String>,
        payload: ComputeRequest,
        flag: Arc<AtomicBool>,
        reports: &SessionReports,
        queued: Instant,
    ) -> Result<(), ProtoError> {
        let started = Instant::now();
        let mut sample = WorkerSample::begin(
            &reports.session_id,
            req_id,
            &payload,
            queued.into_std(),
            started.into_std(),
        );
        let mut stats = ChunkExecStats {
            queue_wait_ms: started.duration_since(queued).as_millis() as u64,
            ..Default::default()
        };
        let rank_probe_slot = sample
            .as_ref()
            .and_then(|s| s.probe.rank_corr.as_ref())
            .map(|_| {
                Arc::new(Mutex::new((
                    None::<u64>,
                    None::<&'static str>,
                    None::<ErrorKind>,
                )))
            });
        let result = catch_unwind(AssertUnwindSafe(|| {
            if flag.load(Ordering::Acquire) || reports.drain.load(Ordering::Acquire) {
                if let Some(slot) = &rank_probe_slot {
                    *slot.lock().unwrap() = (None, Some("pre_kernel"), Some(ErrorKind::Cancelled));
                }
                return Err(ProtoError::Cancelled);
            }
            if !self.capabilities.supports(&payload) {
                if let Some(slot) = &rank_probe_slot {
                    *slot.lock().unwrap() = (
                        None,
                        Some("pre_kernel"),
                        Some(ErrorKind::CapabilityUnavailable),
                    );
                }
                return Err(ProtoError::CapabilityUnavailable(format!(
                    "unsupported {:?}",
                    payload.kind()
                )));
            }
            if let ComputeRequest::CompileStrategy(req) = payload {
                let Some(builder) = &self.builder else {
                    return Err(ProtoError::CapabilityUnavailable(
                        "strategy compilation is disabled on this worker".into(),
                    ));
                };
                if let Some(entry) = reports.estimates.lock().unwrap().get_mut(&req_id) {
                    entry.last_update = Some(Instant::now());
                }
                return builder
                    .compile(*req, &flag)
                    .map(|out| ComputeResponse::StrategyCompiled(Box::new(out)));
            }
            let fetch = Instant::now();
            let is_crypto = payload.is_crypto();
            let active_cas = if is_crypto {
                &self.crypto_cas
            } else {
                &self.cas
            };
            let _batch = active_cas.as_ref().map(|c| c.pin());
            let resolved_manifest = if let Some(cas) = active_cas {
                let expected = if is_crypto { None } else { manifest.as_deref() };
                match cas.ensure_manifest(expected) {
                    Ok((id, _)) => Some(id),
                    Err(e) => {
                        let proto_err = match e {
                            qsuite_store::StoreError::IntegrityMismatch { .. } => {
                                ProtoError::ManifestMismatch(e.to_string())
                            }
                            _ => ProtoError::Storage(e.to_string()),
                        };
                        if let Some(slot) = &rank_probe_slot {
                            *slot.lock().unwrap() = (
                                Some(observe::us(fetch.elapsed())),
                                Some("manifest"),
                                Some(proto_err.error_kind()),
                            );
                        }
                        return Err(proto_err);
                    }
                }
            } else if is_crypto {
                None
            } else {
                manifest
            };
            let manifest_elapsed = fetch.elapsed();
            stats.data_fetch_ms = manifest_elapsed.as_millis() as u64;
            if let Some(slot) = &rank_probe_slot {
                slot.lock().unwrap().0 = Some(observe::us(manifest_elapsed));
            }
            if let Some(entry) = reports.estimates.lock().unwrap().get_mut(&req_id) {
                entry.last_update = Some(Instant::now());
            }
            self.kernel.execute_chunk_observed(
                payload,
                ChunkContext {
                    req_id,
                    stop: flag.clone(),
                    drain: reports.drain.clone(),
                    manifest: resolved_manifest,
                    guard: self.guard.clone(),
                },
                Some(&mut |KernelProgress {
                               stage,
                               done,
                               total,
                               line,
                               fraction,
                           }| {
                    if let Some(frac) = fraction.filter(|f| f.is_finite()) {
                        let clamped = frac.clamp(0.0, 1.0);
                        if let Some(entry) = reports.estimates.lock().unwrap().get_mut(&req_id) {
                            entry.progress_fraction =
                                Some(entry.progress_fraction.map_or(clamped, |p| p.max(clamped)));
                        }
                    }
                    let frame = WorkerToMaster::Progress {
                        req_id,
                        stage,
                        done,
                        total,
                        line,
                        fraction: fraction.filter(|f| f.is_finite()),
                    }
                    .encode();
                    if !frame.is_ok_and(|data| reports.output.send(WsMessage::Binary(data)).is_ok())
                    {
                        flag.store(true, Ordering::Release);
                    }
                }),
                &mut stats,
                sample.as_mut().map(|s| &mut s.probe),
            )
        }))
        .unwrap_or(Err(ProtoError::Invalid("compute task panicked")));
        if let Some(slot) = rank_probe_slot
            && let Some(rc) = sample.as_mut().and_then(|s| s.probe.rank_corr.as_mut())
        {
            let (manifest_wall_us, failed_phase, error_kind) = *slot.lock().unwrap();
            if manifest_wall_us.is_some() {
                rc.manifest_wall_us = manifest_wall_us;
            }
            if failed_phase.is_some() {
                rc.failed_phase = failed_phase;
            }
            if error_kind.is_some() {
                rc.error_kind = error_kind;
            }
        }
        apply_rank_corr_error_fallback(&mut sample, &result);
        let end = Instant::now();
        stats.worker_elapsed_ms = end.duration_since(started).as_millis() as u64;
        let status = match &result {
            Ok(_) => "ok",
            Err(ProtoError::Cancelled) => "cancelled",
            Err(_) => "error",
        };
        for cas in [&self.cas, &self.crypto_cas].into_iter().flatten() {
            if let Err(error) = cas.check_status() {
                if let Some(sample) = sample {
                    sample.finish(end.into_std(), status, ReplyState::CasFailed, &stats);
                }
                return Err(error);
            }
        }
        {
            let mut warm = self.warm.lock().unwrap();
            if let Some(scope) = response_panel_scope(&result) {
                warm.retain(|s| s != scope);
                warm.insert(0, scope.to_owned());
                warm.truncate(32)
            }
        }
        let sent = reports.send(self, Some((req_id, result.map_err(Into::into), stats)));
        if let Some(sample) = sample {
            sample.finish(
                end.into_std(),
                status,
                sent.as_ref().copied().unwrap_or(ReplyState::SendFailed),
                &stats,
            );
        }
        sent.map(|_| ())
    }
}

#[derive(Default)]
struct Active(HashMap<u64, Arc<AtomicBool>>);
impl Drop for Active {
    fn drop(&mut self) {
        for f in self.0.values() {
            f.store(true, Ordering::Release)
        }
    }
}
async fn connect(cfg: &Config) -> Result<WebSocket<TcpStream>, ProtoError> {
    let socket = TcpStream::connect(&cfg.master).await?;
    socket.set_nodelay(true)?;
    let mut ws = WebSocket::client_with_headers(
        socket,
        &cfg.master,
        "/internal/v1/ws",
        &[
            ("Authorization", &format!("Bearer {}", cfg.token)),
            ("X-QSuite-Build-Id", QSUITE_BUILD_ID),
        ],
    )
    .await?;
    ws.send(WsMessage::Binary(
        WorkerToMaster::Hello(cfg.hello.clone()).encode()?,
    ))
    .await?;
    Ok(ws)
}
async fn session(
    cfg: &Config,
    worker: &Arc<Worker>,
    ws: WebSocket<TcpStream>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<(), ProtoError> {
    // Establish the clock origin before the first blocking request starts.
    observe::enabled();
    let (mut read, mut write) = ws.split();
    let (output, mut frames) = mpsc::unbounded_channel();
    let reports = Arc::new(SessionReports {
        session_id: cfg.hello.session_id.clone(),
        order: Mutex::default(),
        drain: Arc::default(),
        last_degraded: AtomicBool::new(false),
        estimates: Mutex::default(),
        output: output.clone(),
    });
    let writer = async move {
        while let Some(frame) = frames.recv().await {
            let close = matches!(frame, WsMessage::Close(_));
            write.send(frame).await?;
            if close {
                break;
            }
        }
        Ok::<_, ProtoError>(())
    };
    tokio::pin!(writer);
    let (tx, mut rx) = mpsc::unbounded_channel::<(u64, Result<(), ProtoError>)>();
    let mut active = Active::default();
    let mut idle = Instant::now();
    let mut deadline = None;
    let mut refresh = tokio::time::interval(Duration::from_secs(1));
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut recovery_refresh = tokio::time::interval(Duration::from_secs(5));
    recovery_refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut plugin_gc = tokio::time::interval(Duration::from_secs(600));
    plugin_gc.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut incoming = Box::pin(read.recv());
    loop {
        if deadline.is_some_and(|d| active.0.is_empty() || Instant::now() >= d) {
            let _ = output.send(WsMessage::Close(None));
            let _ = timeout(Duration::from_secs(2), writer).await;
            return Ok(());
        }
        let grace = tokio::select! {
            done = &mut writer => return done,
            _ = shutdown.changed(), if deadline.is_none() => 300,
            _ = sleep_until(idle + Duration::from_secs(cfg.idle.min(u32::MAX.into()))),
                if deadline.is_none() && active.0.is_empty() && cfg.idle > 0 => 0,
            _ = sleep_until(deadline.unwrap_or(idle)), if deadline.is_some() => continue,
            _ = refresh.tick(), if !active.0.is_empty() => {
                let reports=reports.clone();
                let worker=worker.clone();
                tokio::task::spawn_blocking(move||{let _=reports.send(&worker,None);});
                continue;
            }
            _ = recovery_refresh.tick(), if active.0.is_empty() && reports.needs_recovery_report() => {
                let reports=reports.clone();
                let worker=worker.clone();
                tokio::task::spawn_blocking(move||{let _=reports.send(&worker,None);});
                continue;
            }
            _ = plugin_gc.tick() => {
                let worker = worker.clone();
                tokio::task::spawn_blocking(move || worker.kernel.plugin_cache.cleanup_expired());
                continue;
            }
            Some((id, result)) = rx.recv() => {
                active.0.remove(&id);
                result?;
                if active.0.is_empty() { idle = Instant::now() }
                continue;
            }
            msg = &mut incoming => {
                drop(incoming);
                incoming = Box::pin(read.recv());
                let bytes = match msg? {
                    WsMessage::Ping(data) => {
                        let _ = output.send(WsMessage::Pong(data));
                        continue;
                    }
                    WsMessage::Close(Some((1008,body)))=>return Err(ProtoError::UpgradeRequired{status:426,body}),
                    WsMessage::Close(_) => return Err(ProtoError::Invalid("master closed connection")),
                    WsMessage::Binary(bytes) => bytes,
                    _ => continue,
                };
                match MasterToWorker::decode(&bytes)? {
                    MasterToWorker::Request { req_id, payload, manifest_id, estimated_core_secs } => {
                        if deadline.is_some() {
                            let rejected = std::time::Instant::now();
                            let mut sample = WorkerSample::begin(&reports.session_id,req_id,&payload,rejected,rejected);
                            if let Some(rc) = sample.as_mut().and_then(|s| s.probe.rank_corr.as_mut()) {
                                rc.failed_phase = Some("draining");
                                rc.error_kind = Some(ErrorKind::DrainingRejected);
                            }
                            let reports = reports.clone();
                            let worker = worker.clone();
                            tokio::task::spawn_blocking(move || {
                                let sent = reports.send(
                                    &worker,
                                    Some((
                                        req_id,
                                        Err(ProtoError::DrainingRejected.into()),
                                        ChunkExecStats::default(),
                                    )),
                                );
                                if let Some(sample) = sample {
                                    sample.finish(rejected,"draining",sent.unwrap_or(ReplyState::SendFailed),&ChunkExecStats::default());
                                }
                            });
                            continue;
                        }
                        if active.0.contains_key(&req_id) {
                            return Err(ProtoError::Invalid("duplicate request"));
                        }
                        let flag = Arc::new(AtomicBool::new(false));
                        active.0.insert(req_id, flag.clone());
                        let worker = worker.clone();
                        let tx = tx.clone();
                        let reports=reports.clone();
                        let queued=Instant::now();
                        if !matches!(payload,ComputeRequest::FinalizeRound(_)) {
                            #[allow(
                                clippy::float_arithmetic,
                                reason = "Fallback estimated core-seconds from work units"
                            )]
                            let est_core_secs = estimated_core_secs
                                .filter(|v| v.is_finite() && *v > 0.0)
                                .unwrap_or_else(|| (payload.estimated_units().max(1) as f64) * 0.1);
                            let parallelism = match &payload {
                                ComputeRequest::RunGruTrain(r) => {
                                    use qsuite_factor_types::gru::DevicePreference;
                                    let gpu = matches!(
                                        r.device_preference,
                                        DevicePreference::Cuda | DevicePreference::Metal
                                    ) || (r.device_preference == DevicePreference::Auto
                                        && worker.capabilities.gru_backend
                                            != GruBackendCapability::Cpu);
                                    if gpu {
                                        1
                                    } else {
                                        gru_train_cpu_threads(
                                            &r.eval,
                                            &r.gru_config,
                                            worker.kernel.num_threads(),
                                        )
                                    }
                                }
                                ComputeRequest::RunGruShard(r) => {
                                    use qsuite_factor_types::gru::DevicePreference;
                                    let gpu = matches!(
                                        r.device_preference,
                                        DevicePreference::Cuda | DevicePreference::Metal
                                    ) || (r.device_preference == DevicePreference::Auto
                                        && worker.capabilities.gru_backend
                                            != GruBackendCapability::Cpu);
                                    if gpu {
                                        1
                                    } else {
                                        gru_shard_cpu_threads(
                                            r.fold_start,
                                            r.fold_end,
                                            &r.gru_config,
                                            worker.kernel.num_threads(),
                                        )
                                    }
                                }
                                ComputeRequest::RunCryptoGru(r) => {
                                    use qsuite_factor_types::gru::DevicePreference;
                                    let gpu = matches!(
                                        r.gru_config.gru.device,
                                        DevicePreference::Cuda | DevicePreference::Metal
                                    ) || (r.gru_config.gru.device == DevicePreference::Auto
                                        && worker.capabilities.gru_backend
                                            != GruBackendCapability::Cpu);
                                    if gpu {
                                        1
                                    } else {
                                        worker.kernel.num_threads().max(1)
                                    }
                                }
                                ComputeRequest::RunBacktest(r) => r
                                    .estimated_parallelism()
                                    .min(worker.kernel.num_threads().max(1)),
                                ComputeRequest::ExportFactorScores(_)
                                | ComputeRequest::EvalSingleFactor(_)
                                | ComputeRequest::PrepareCuration(_)
                                | ComputeRequest::PrepareSeedEval(_) => 1,
                                ComputeRequest::EvalGru(r)
                                    if matches!(r.task, GruEvalTask::Prepare | GruEvalTask::Evaluate(_)) => 1,
                                _ => worker.kernel.num_threads().max(1),
                            };
                            reports.estimates.lock().unwrap().insert(
                                req_id,
                                InflightEstimate {
                                    active_time: Duration::ZERO,
                                    last_update: None,
                                    initial_est_core_secs: est_core_secs,
                                    consumed_core_secs: 0.0,
                                    est_core_secs,
                                    progress_fraction: None,
                                    parallelism,
                                },
                            );
                        }
                        tokio::task::spawn_blocking(move || {
                            let result = worker.execute(req_id, manifest_id, payload, flag,&reports,queued);
                            let _ = tx.send((req_id, result));
                        });
                        continue;
                    }
                    MasterToWorker::Cancel { req_id } => {
                        if let Some(flag) = active.0.get(&req_id) {
                            flag.store(true, Ordering::Release);
                            worker.guard.wake_waiters();
                            worker.kernel.plugin_cache.wake_waiters();
                        }
                        continue;
                    }
                    MasterToWorker::InvalidateFactors { factor_ids } => {
                        worker.kernel.invalidate_factors(&factor_ids);
                        continue;
                    }
                    MasterToWorker::Drain { grace_secs } => grace_secs,
                }
            }
        };
        if deadline.is_none() {
            reports.drain.store(true, Ordering::Release);
            worker.guard.wake_waiters();
            worker.kernel.plugin_cache.wake_waiters();
            deadline = Some(Instant::now() + Duration::from_secs(grace.min(u32::MAX.into())));
            let _ = output.send(WsMessage::Binary(WorkerToMaster::Draining.encode()?));
        }
    }
}
async fn signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM");
        tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}
async fn run(config: PathBuf) -> Result<(), ProtoError> {
    let cfg = Config::load(&config)?;
    let (tx, mut shutdown) = watch::channel(false);
    tokio::spawn(async move {
        signal().await;
        tx.send_replace(true);
    });
    let mut cfg = Arc::new(cfg);
    let init = tokio::task::spawn_blocking({
        let cfg = cfg.clone();
        move || Worker::new(&cfg)
    });
    let worker = tokio::select! {
        _ = shutdown.changed() => return Ok(()),
        result = init => Arc::new(result.map_err(|_|ProtoError::Invalid("worker initialization"))??),
    };
    let mut failures = 0;
    loop {
        let connected = tokio::select! {
            _=shutdown.changed()=>return Ok(()),
            result=timeout(Duration::from_secs(20),connect(&cfg))=>result.unwrap_or(Err(ProtoError::Invalid("connection timeout")))
        };
        let result = match connected {
            Ok(ws) => {
                let since = Instant::now();
                let result = session(&cfg, &worker, ws, &mut shutdown).await;
                if since.elapsed() >= Duration::from_secs(5) {
                    failures = 0
                }
                result
            }
            Err(e) => Err(e),
        };
        match result {
            Err(e @ (ProtoError::UpgradeRequired { .. } | ProtoError::Unauthorized)) => {
                return Err(e);
            }
            Ok(()) => return Ok(()),
            Err(_) if cfg.hello.kind == WorkerKind::Local || *shutdown.borrow() => return Ok(()),
            Err(e) => eprintln!("qworker disconnected: {e}"),
        }
        Arc::get_mut(&mut cfg)
            .expect("worker initialized")
            .hello
            .session_id = config::session_id();
        let delay = [1, 2, 5][failures];
        failures = (failures + 1).min(2);
        tokio::select! {_=shutdown.changed()=>return Ok(()),_=sleep(Duration::from_secs(delay))=>{}}
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if let Some(Command::InspectStrategy { strategy, .. }) = args.command {
        let p = qsuite_plugin_loader::inspect_plugin(&strategy)?;
        let m = p.metadata;
        let param_specs: Vec<serde_json::Value> = p
            .param_specs
            .into_iter()
            .map(|s| {
                let mut obj = serde_json::json!({
                    "key": s.key,
                    "default_value": s.default_value,
                    "description": s.description,
                });
                if let Some(vt) = s.value_type {
                    obj["value_type"] = serde_json::json!(vt);
                }
                if let Some(r) = s.range {
                    obj["range"] = serde_json::json!(r);
                }
                if let Some(c) = s.choices {
                    obj["choices"] = serde_json::json!(c);
                }
                obj
            })
            .collect();
        println!(
            "{}",
            serde_json::json!({
                "path": p.path.to_string_lossy(),
                "sha256": p.sha256,
                "abi_version": p.abi_version,
                "layout_hash": p.layout_hash,
                "metadata": {
                    "name": m.name, "version": m.version, "description": m.description
                },
                "param_specs": param_specs
            })
        );
        return Ok(());
    }
    let code = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(run(args.config.unwrap()))
    {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("qworker: {e}");
            if matches!(e, ProtoError::UpgradeRequired { .. }) {
                EXIT_UPGRADE_REQUIRED
            } else {
                1
            }
        }
    };
    std::process::exit(code)
}

#[cfg(test)]
mod rank_corr_tests;

#[cfg(test)]
mod session_report_tests {
    use super::*;
    use std::sync::Barrier;

    fn make_reports() -> (Arc<SessionReports>, mpsc::UnboundedReceiver<WsMessage>) {
        let (output, rx) = mpsc::unbounded_channel();
        let reports = Arc::new(SessionReports {
            session_id: "sess-1".into(),
            order: Mutex::default(),
            drain: Arc::default(),
            last_degraded: AtomicBool::new(false),
            estimates: Mutex::default(),
            output,
        });
        (reports, rx)
    }

    fn decode_seq_and_blocks(msg: WsMessage) -> (u64, usize, bool) {
        let WsMessage::Binary(bytes) = msg else {
            panic!("expected binary telemetry frame");
        };
        let WorkerToMaster::Telemetry(t) = WorkerToMaster::decode(&bytes).unwrap() else {
            panic!("expected telemetry frame");
        };
        (t.report_seq, t.field_cache_blocks, t.memory_pressure)
    }

    #[test]
    fn session_reports_order_snapshots_last_degraded_and_frames_with_off_lock_encode() {
        let (reports, mut rx) = make_reports();
        let entered_snapshot = Arc::new(Barrier::new(2));
        let release_snapshot = Arc::new(Barrier::new(2));
        let t1_snapshot_done = Arc::new(AtomicBool::new(false));
        let entered_encode = Arc::new(Barrier::new(2));
        let release_encode = Arc::new(Barrier::new(2));

        let t1 = std::thread::spawn({
            let reports = reports.clone();
            let entered_snapshot = entered_snapshot.clone();
            let release_snapshot = release_snapshot.clone();
            let t1_snapshot_done = t1_snapshot_done.clone();
            let entered_encode = entered_encode.clone();
            let release_encode = release_encode.clone();
            move || {
                reports
                    .send_with(
                        None,
                        4,
                        || {
                            entered_snapshot.wait();
                            release_snapshot.wait();
                            t1_snapshot_done.store(true, Ordering::Release);
                            WorkerTelemetry {
                                field_cache_blocks: 0,
                                memory_pressure: true,
                                effective_threads: 2,
                                ..Default::default()
                            }
                        },
                        |t| {
                            entered_encode.wait();
                            release_encode.wait();
                            WorkerToMaster::Telemetry(t).encode()
                        },
                    )
                    .unwrap();
            }
        });

        // Wait until thread 1 holds `order` inside `snapshot`, then start thread 2.
        entered_snapshot.wait();
        let t2_started = Arc::new(AtomicBool::new(false));
        let t2 = std::thread::spawn({
            let reports = reports.clone();
            let t2_started = t2_started.clone();
            let t1_snapshot_done = t1_snapshot_done.clone();
            move || {
                t2_started.store(true, Ordering::Release);
                reports
                    .send_with(
                        None,
                        4,
                        || {
                            assert!(t1_snapshot_done.load(Ordering::Acquire));
                            WorkerTelemetry {
                                field_cache_blocks: 5,
                                memory_pressure: false,
                                effective_threads: 4,
                                ..Default::default()
                            }
                        },
                        |t| WorkerToMaster::Telemetry(t).encode(),
                    )
                    .unwrap();
            }
        });
        while !t2_started.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        std::thread::sleep(Duration::from_millis(20));
        // Thread 2 cannot overtake thread 1's snapshot to steal a lower report_seq.
        release_snapshot.wait();
        // Thread 1 is now encoding off-lock; thread 2 must complete snapshot + encode + return
        // without blocking on thread 1's encode.
        entered_encode.wait();
        t2.join().unwrap();
        assert!(!reports.needs_recovery_report());
        // Thread 2's seq=2 frame must remain buffered until thread 1 finishes seq=1.
        assert!(rx.try_recv().is_err());

        release_encode.wait();
        t1.join().unwrap();
        assert!(!reports.needs_recovery_report());
        assert_eq!(decode_seq_and_blocks(rx.try_recv().unwrap()), (1, 0, true));
        assert_eq!(decode_seq_and_blocks(rx.try_recv().unwrap()), (2, 5, false));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn session_reports_encode_failure_advances_sequence_and_detects_closed_writer() {
        let (reports, mut rx) = make_reports();
        let entered_encode = Arc::new(Barrier::new(2));
        let release_encode = Arc::new(Barrier::new(2));

        let t1 = std::thread::spawn({
            let reports = reports.clone();
            let entered_encode = entered_encode.clone();
            let release_encode = release_encode.clone();
            move || {
                reports.send_with(
                    None,
                    4,
                    || WorkerTelemetry {
                        field_cache_blocks: 1,
                        effective_threads: 4,
                        ..Default::default()
                    },
                    |_| {
                        entered_encode.wait();
                        release_encode.wait();
                        Err(ProtoError::Invalid("encode failed"))
                    },
                )
            }
        });
        entered_encode.wait();
        reports
            .send_with(
                None,
                4,
                || WorkerTelemetry {
                    field_cache_blocks: 9,
                    effective_threads: 4,
                    ..Default::default()
                },
                |t| WorkerToMaster::Telemetry(t).encode(),
            )
            .unwrap();
        assert!(rx.try_recv().is_err());

        release_encode.wait();
        assert!(t1.join().unwrap().is_err());
        assert_eq!(decode_seq_and_blocks(rx.try_recv().unwrap()), (2, 9, false));

        drop(rx);
        let err = reports
            .send_with(
                None,
                4,
                || WorkerTelemetry {
                    effective_threads: 4,
                    ..Default::default()
                },
                |t| WorkerToMaster::Telemetry(t).encode(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("writer closed"));
    }
}
