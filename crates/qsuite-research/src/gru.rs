use super::*;
use GruMiningOutcome as Outcome;
use GruMiningRunStatus as Status;
use qsuite_factor_types::gru::{
    DevicePreference, GruMineCandidate, GruMineConfig, GruTrainConfig, decode_gru_models_blob,
};
use qsuite_storage::blobs::{put_blob, read_blob};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunConfig {
    pub eval: EvalConfig,
    pub train: Option<GruTrainConfig>,
    pub mine: Option<GruMineConfig>,
    pub factor_set_id: Option<i64>,
    pub extra_factors: Vec<GruExtraFactorSnapshot>,
    pub device: DevicePreference,
    pub name: Option<String>,
    pub description: Option<String>,
}

fn inputs(extras: &[GruExtraFactorSnapshot]) -> Vec<WireCombineInputFactor> {
    extras
        .iter()
        .map(|e| WireCombineInputFactor {
            id: e.id,
            name: e.name.clone(),
            expr_toml: e.expr_toml.clone(),
        })
        .collect()
}

fn dispatch(
    backend: &mut dyn KernelBackend,
    eval: &EvalConfig,
    fp: &FingerprintConfig,
    task: GruEvalTask,
    blobs: Vec<u8>,
    stop: &AtomicBool,
) -> Result<EvalGruResponse> {
    check_stop(Some(stop))?;
    let req = EvalGruRequest {
        eval: eval.clone(),
        fp: fp.clone(),
        task,
        blobs,
    };
    let ComputeResponse::EvalGru(out) = compute(backend, ComputeRequest::EvalGru(req), Some(stop))?
    else {
        return Err(invalid("expected EvalGru"));
    };
    check_stop(Some(stop))?;
    Ok(*out)
}

pub fn execute(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
) -> Result<GruMiningRunRecord> {
    execute_with_shutdown(store, run_id, backend, blobs_dir, stop, None)
}

pub fn execute_with_shutdown(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    shutdown: Option<&AtomicBool>,
) -> Result<GruMiningRunRecord> {
    let mut run = store.get_gru_mining_run(run_id)?;
    if !matches!(run.status, Status::Queued | Status::Running) {
        return Ok(run);
    }
    let update = |status, error_message| {
        store.update_gru_mining_run(UpdateGruMiningRunInput {
            run_id,
            status,
            error_message,
        })
    };
    let result = (|| {
        check_stop(Some(stop))?;
        if run.status == Status::Queued {
            run = update(Status::Running, None)?;
        }
        let cfg: RunConfig = toml::from_str(&run.config_toml).map_err(invalid)?;
        let supply = SupplyClear(backend, ComputeKind::RunGruTrain);
        let status = run_trials(store, &run, cfg, supply.0, blobs_dir, stop)?;
        check_stop(Some(stop))?;
        let saved = store.get_gru_mining_run(run_id)?;
        if saved.status == Status::Running {
            update(status, None)
        } else {
            Ok(saved)
        }
    })();
    let Err(error) = result else { return result };
    let current = store.get_gru_mining_run(run_id)?;
    if current.status == Status::Failed {
        return Err(error);
    }
    if !matches!(current.status, Status::Queued | Status::Running) {
        return Ok(current);
    }
    if shutdown.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Ok(current);
    }
    if stop.load(Ordering::Acquire) || matches!(error, FactorStoreError::Interrupted(_)) {
        return update(Status::Cancelled, None);
    }
    update(Status::Failed, Some(error.to_string()))?;
    Err(error)
}

struct Run<'a> {
    store: &'a FactorStore,
    run_id: i64,
    study_id: i64,
    segment_seq: i32,
    blobs_dir: &'a Path,
    stop: &'a AtomicBool,
    cfg: RunConfig,
    meta: ContextMeta,
    universe_avg: f64,
    fp: FingerprintConfig,
    resolved_end: TradeDate,
    latest: TradeDate,
}

struct Trial {
    candidate: GruMineCandidate,
    hash: String,
    duplicate: bool,
}

type Training = std::result::Result<Box<RunGruTrainResponse>, ProtoError>;

fn train(backend: &mut dyn KernelBackend, req: RunGruTrainRequest, stop: &AtomicBool) -> Training {
    match backend.execute_request(ComputeRequest::RunGruTrain(req), stop)? {
        ComputeResponse::RunGruTrain(out) => Ok(out),
        _ => Err(ProtoError::Invalid("expected RunGruTrain")),
    }
}

fn run_trials(
    store: &FactorStore,
    run: &GruMiningRunRecord,
    cfg: RunConfig,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
) -> Result<Status> {
    let study = store.resolve_study(run.study_id.map(|v| v.to_string()).as_deref())?;
    if !study.is_phase_active(PhaseKind::FactorMining)
        || run
            .segment_seq
            .is_some_and(|seq| seq != study.current_segment_seq)
    {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "inactive GRU mining segment".into(),
        ));
    }
    let (candidates, target, fp) = match (&cfg.train, &cfg.mine) {
        (Some(train_config), None) => (
            vec![GruMineCandidate {
                trial_index: 0,
                train_config: train_config.clone(),
            }],
            1,
            FingerprintConfig::default(),
        ),
        (None, Some(mine)) => (
            mine.expand_candidates().map_err(invalid)?,
            mine.search.max_accepted,
            FingerprintConfig {
                sample_days: mine.gate2.sample_days,
                low_coverage_fallback: mine.gate2.low_coverage_fallback,
                coarse_margin: mine.gate2.coarse_margin,
            },
        ),
        _ => {
            return Err(invalid(
                "expected exactly one GRU training or mining configuration",
            ));
        }
    };
    if candidates.len() != run.trials_total {
        return Err(invalid("GRU trial count mismatch"));
    }
    let past = store.list_gru_mining_attempts(run.id)?;
    let done: HashSet<_> = past.iter().map(|a| a.trial_index).collect();
    let mut seen: HashSet<_> = past.iter().map(|a| a.spec_hash.clone()).collect();
    let mut accepted = run.total_accepted;
    if accepted >= target || done.len() == candidates.len() {
        return Ok(Status::Completed);
    }
    let EvalGruResponse::Prepared {
        meta,
        universe_avg,
        resolved_end,
        data_latest_date,
    } = dispatch(backend, &cfg.eval, &fp, GruEvalTask::Prepare, vec![], stop)?
    else {
        return Err(invalid("expected GRU evaluation context"));
    };
    let extra_hashes = cfg
        .extra_factors
        .iter()
        .map(|e| e.expr_hash.as_str())
        .collect::<Vec<_>>();
    let mut trials = Vec::new();
    for mut candidate in candidates {
        check_stop(Some(stop))?;
        if done.contains(&candidate.trial_index) {
            continue;
        }
        candidate.train_config.gru.device = cfg.device;
        let hash = candidate
            .train_config
            .spec_hash(&extra_hashes, &cfg.eval, resolved_end, data_latest_date)
            .map_err(invalid)?;
        let duplicate = !seen.insert(hash.clone());
        trials.push(Trial {
            candidate,
            hash,
            duplicate,
        });
    }
    let hashes = trials.iter().map(|t| t.hash.as_str()).collect::<Vec<_>>();
    let existing = store.lookup_factor_hashes_in_study(study.id, &hashes)?;
    for t in &mut trials {
        t.duplicate |= existing.contains_key(&t.hash);
    }
    let ctx = Run {
        store,
        run_id: run.id,
        study_id: study.id,
        segment_seq: study.current_segment_seq,
        blobs_dir,
        stop,
        cfg,
        meta,
        universe_avg,
        fp,
        resolved_end,
        latest: data_latest_date,
    };
    let mut failures = past
        .iter()
        .filter(|a| a.outcome == Outcome::TrainFailed)
        .count();
    let mut last_failure = None;
    let mut remaining_non_dup = trials.iter().filter(|t| !t.duplicate).count();
    backend.report_supply(
        ComputeKind::RunGruTrain,
        remaining_non_dup,
        remaining_non_dup,
    );
    let can_fork = remaining_non_dup > 1 && backend.fork().is_some();
    let window_cap = if can_fork { 16 } else { 1 };
    if window_cap <= 1 {
        for trial in &trials {
            ctx.running()?;
            let started = Instant::now();
            if trial.duplicate {
                ctx.record(trial, started, Outcome::HashDup, json!({}))?;
                continue;
            }
            let result = train(backend, ctx.request(trial), stop);
            remaining_non_dup = remaining_non_dup.saturating_sub(1);
            backend.report_supply(
                ComputeKind::RunGruTrain,
                remaining_non_dup,
                remaining_non_dup,
            );
            ctx.running()?;
            match result {
                Err(ProtoError::Cancelled) => return Err(proto_error(ProtoError::Cancelled)),
                Err(error) => {
                    let message = error.to_string();
                    ctx.record(
                        trial,
                        started,
                        Outcome::TrainFailed,
                        json!({"error": message}),
                    )?;
                    failures += 1;
                    last_failure = Some(message);
                }
                Ok(output) => {
                    if ctx.decide(backend, trial, started, *output)? {
                        accepted += 1;
                        if accepted >= target {
                            break;
                        }
                    }
                }
            }
        }
    } else {
        let local_stop = AtomicBool::new(false);
        let loop_result: Result<()> = std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel::<(
                usize,
                Instant,
                std::result::Result<Box<RunGruTrainResponse>, ProtoError>,
            )>();
            let mut next_idx = 0usize;
            let mut in_flight = 0usize;
            let mut pending = std::collections::BTreeMap::<
                usize,
                (
                    Instant,
                    std::result::Result<Box<RunGruTrainResponse>, ProtoError>,
                ),
            >::new();
            let mut next_commit = 0usize;

            let run = (|| -> Result<()> {
                let spawn_next = |backend: &mut dyn KernelBackend,
                                  next_idx: &mut usize,
                                  in_flight: &mut usize|
                 -> Result<()> {
                    while *in_flight < window_cap && *next_idx < trials.len() {
                        if stop.load(Ordering::Acquire) || local_stop.load(Ordering::Acquire) {
                            local_stop.store(true, Ordering::Release);
                            break;
                        }
                        let idx = *next_idx;
                        *next_idx += 1;
                        let trial = &trials[idx];
                        let started = Instant::now();
                        if trial.duplicate {
                            continue;
                        }
                        let Some(mut worker) = backend.fork() else {
                            let req = ctx.request(trial);
                            let res = train(backend, req, &local_stop);
                            let _ = tx.send((idx, started, res));
                            *in_flight += 1;
                            continue;
                        };
                        let req = ctx.request(trial);
                        let tx = tx.clone();
                        let stop_ref = &local_stop;
                        scope.spawn(move || {
                            let res = train(worker.as_mut(), req, stop_ref);
                            let _ = tx.send((idx, started, res));
                        });
                        *in_flight += 1;
                    }
                    Ok(())
                };
                spawn_next(backend, &mut next_idx, &mut in_flight)?;
                while next_commit < trials.len() {
                    if stop.load(Ordering::Acquire) {
                        local_stop.store(true, Ordering::Release);
                        return Err(proto_error(ProtoError::Cancelled));
                    }
                    ctx.running()?;
                    while next_commit < next_idx && trials[next_commit].duplicate {
                        let trial = &trials[next_commit];
                        ctx.record(trial, Instant::now(), Outcome::HashDup, json!({}))?;
                        next_commit += 1;
                    }
                    if next_commit >= trials.len() {
                        break;
                    }
                    if let Some((started, result)) = pending.remove(&next_commit) {
                        let trial = &trials[next_commit];
                        next_commit += 1;
                        match result {
                            Err(ProtoError::Cancelled) => {
                                local_stop.store(true, Ordering::Release);
                                return Err(proto_error(ProtoError::Cancelled));
                            }
                            Err(error) => {
                                let message = error.to_string();
                                ctx.record(
                                    trial,
                                    started,
                                    Outcome::TrainFailed,
                                    json!({"error": message}),
                                )?;
                                failures += 1;
                                last_failure = Some(message);
                            }
                            Ok(output) => {
                                if ctx.decide(backend, trial, started, *output)? {
                                    accepted += 1;
                                    if accepted >= target {
                                        local_stop.store(true, Ordering::Release);
                                        break;
                                    }
                                }
                            }
                        }
                        spawn_next(backend, &mut next_idx, &mut in_flight)?;
                        continue;
                    }
                    if in_flight == 0 {
                        spawn_next(backend, &mut next_idx, &mut in_flight)?;
                        if in_flight == 0 && next_commit >= next_idx {
                            break;
                        }
                        continue;
                    }
                    match rx.recv_timeout(std::time::Duration::from_millis(50)) {
                        Ok((idx, started, res)) => {
                            in_flight = in_flight.saturating_sub(1);
                            remaining_non_dup = remaining_non_dup.saturating_sub(1);
                            backend.report_supply(
                                ComputeKind::RunGruTrain,
                                remaining_non_dup,
                                remaining_non_dup,
                            );
                            pending.insert(idx, (started, res));
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                Ok(())
            })();
            local_stop.store(true, Ordering::Release);
            run
        });
        backend.report_supply(ComputeKind::RunGruTrain, 0, 0);
        loop_result?;
    }
    if failures == run.trials_total {
        return Err(invalid(
            last_failure.unwrap_or_else(|| "GRU training failed".into()),
        ));
    }
    Ok(Status::Completed)
}

impl Run<'_> {
    fn request(&self, trial: &Trial) -> RunGruTrainRequest {
        RunGruTrainRequest {
            eval: self.cfg.eval.clone(),
            gru_config: trial.candidate.train_config.clone(),
            extra_factors: inputs(&self.cfg.extra_factors),
            fingerprint: Some(self.fp.clone()),
            device_preference: self.cfg.device,
        }
    }

    fn running(&self) -> Result<()> {
        check_stop(Some(self.stop))?;
        if self.store.get_gru_mining_run(self.run_id)?.status != Status::Running {
            return Err(FactorStoreError::Interrupted("GRU run ended".into()));
        }
        Ok(())
    }

    fn record(
        &self,
        trial: &Trial,
        started: Instant,
        outcome: Outcome,
        diagnostic: Value,
    ) -> Result<()> {
        check_stop(Some(self.stop))?;
        self.store.write_tx(|tx| {
            FactorStore::record_gru_mining_attempt_in(
                tx,
                CreateGruMiningAttemptInput {
                    run_id: self.run_id,
                    trial_index: trial.candidate.trial_index,
                    factor_id: None,
                    spec_hash: &trial.hash,
                    candidate_json: &serde_json::to_string(&trial.candidate)?,
                    outcome,
                    diagnostic_json: &diagnostic.to_string(),
                    elapsed_ms: started.elapsed().as_millis() as u64,
                },
            )?;
            let done: bool = tx.query_row(
                "SELECT trials_completed=trials_total FROM gru_mining_runs WHERE task_id=?",
                [self.run_id],
                |r| r.get(0),
            )?;
            if done {
                let failed = outcome == Outcome::TrainFailed && !tx.prepare(
                    "SELECT 1 FROM gru_mining_attempts WHERE run_id=? AND outcome!='train_failed'",
                )?.exists([self.run_id])?;
                FactorStore::update_gru_mining_run_in(
                    tx,
                    UpdateGruMiningRunInput {
                        run_id: self.run_id,
                        status: if failed {
                            Status::Failed
                        } else {
                            Status::Completed
                        },
                        error_message: diagnostic["error"]
                            .as_str()
                            .filter(|_| failed)
                            .map(str::to_owned),
                    },
                )?;
            }
            check_stop(Some(self.stop))
        })
    }

    fn decide(
        &self,
        backend: &mut dyn KernelBackend,
        trial: &Trial,
        started: Instant,
        output: RunGruTrainResponse,
    ) -> Result<bool> {
        let report = &output.report;
        let c = &report.config;
        let eval = &self.cfg.eval;
        let fp = output
            .fingerprint
            .as_ref()
            .ok_or_else(|| invalid("missing GRU fingerprint"))?;
        if report.expr_hash != trial.hash
            || c.end_date != self.resolved_end
            || c.data_latest_date != self.latest
            || c.start_date < eval.start
            || c.universe != eval.universe.to_string()
            || c.benchmark != eval.resolved_benchmark().to_string()
            || c.min_list_days != eval.min_list_days
            || c.neutralize != eval.validate_mode().map_err(invalid)?
            || c.exec_price != eval.exec_price
            || c.decay != eval.decay
            || c.ic_horizon != eval.ic_horizon
            || c.truncation != eval.truncation
            || c.booksize != eval.booksize
            || c.quantiles != eval.quantiles
            || fp.fp_config_hash != self.meta.fp_config_hash
            || (fp.security_count, fp.sample_days) != self.meta.expected_dims
        {
            return Err(invalid("GRU result does not match the trial context"));
        }
        let fingerprint = fp.clone().unpack(&output.blobs).map_err(proto_error)?;
        let mut diagnostic = json!({"oos_predicted_cells": output.oos_predicted_cells, "rank_ic": report.rank_ic, "portfolio": report.portfolio});
        if let Some(mine) = &self.cfg.mine {
            let verdict = evaluate_quality_gate(report, self.universe_avg, &mine.gate1);
            diagnostic["gate1"] = json!(verdict);
            if !verdict.passed {
                self.record(trial, started, Outcome::Gate1Failed, diagnostic)?;
                return Ok(false);
            }
        }
        let bytes = output
            .model_blob
            .bytes(&output.blobs)
            .map_err(proto_error)?;
        validate_models(trial, &output, bytes)?;
        let sha = format!("{:x}", Sha256::digest(bytes));
        loop {
            self.running()?;
            let mut history = Vec::new();
            if let Some(mine) = &self.cfg.mine {
                history = self.accepted_ids()?;
                if let Some((id, corr)) = self.conflict(
                    backend,
                    trial,
                    &fingerprint,
                    bytes,
                    &history,
                    mine.gate2.max_abs_rank_corr,
                )? {
                    diagnostic["gate2"] = json!({"factor_id":id,"abs_mean_rank_corr":corr});
                    self.record(trial, started, Outcome::Gate2Dup, diagnostic)?;
                    return Ok(false);
                }
            }
            self.running()?;
            let result = self.store.write_tx(|tx| {
                if self.cfg.mine.is_some() {
                    let mut stmt = tx.prepare(ACCEPTED_IDS)?;
                    let mut rows = stmt.query([self.study_id])?;
                    for &expected in &history {
                        if rows.next()?.map(|r| r.get::<_, i64>(0)).transpose()? != Some(expected) {
                            return Ok(None);
                        }
                    }
                    if rows.next()?.is_some() {
                        return Ok(None);
                    }
                }
                let is_new = !tx
                    .prepare("SELECT 1 FROM factors WHERE expr_hash=?")?
                    .exists([&trial.hash])?;
                let generated = self.cfg.mine.as_ref().map(|_| {
                    format!(
                        "{}_{}",
                        self.cfg.name.as_deref().unwrap_or("gru"),
                        &trial.hash[..12]
                    )
                });
                let (factor, _) = FactorStore::create_gru_factor_in(
                    tx,
                    &self.store.blobs_dir(),
                    CreateGruFactorInput {
                        name: generated.as_deref().or(self.cfg.name.as_deref()),
                        description: self.cfg.description.as_deref(),
                        status: if self.cfg.mine.is_some() {
                            FactorStatus::Accepted
                        } else {
                            FactorStatus::Evaluated
                        },
                        source: if self.cfg.mine.is_some() {
                            FactorSource::Gru
                        } else {
                            FactorSource::Manual
                        },
                        study_id: Some(self.study_id),
                        segment_seq: Some(self.segment_seq),
                        model_blob_sha256: &sha,
                        factor_set_id: self.cfg.factor_set_id,
                        gru_config: &trial.candidate.train_config,
                        extra_factors: &self.cfg.extra_factors,
                        folds: &output.folds,
                        oos_predicted_cells: output.oos_predicted_cells,
                        report,
                        fingerprint: Some(&fingerprint),
                    },
                )?;
                FactorStore::record_gru_mining_attempt_in(
                    tx,
                    CreateGruMiningAttemptInput {
                        run_id: self.run_id,
                        trial_index: trial.candidate.trial_index,
                        factor_id: Some(factor.id),
                        spec_hash: &trial.hash,
                        candidate_json: &serde_json::to_string(&trial.candidate)?,
                        outcome: Outcome::Accepted,
                        diagnostic_json: &diagnostic.to_string(),
                        elapsed_ms: started.elapsed().as_millis() as u64,
                    },
                )?;
                check_stop(Some(self.stop))?;
                let target = self
                    .cfg
                    .mine
                    .as_ref()
                    .map_or(1, |mine| mine.search.max_accepted);
                let done: bool = tx.query_row(
                    "SELECT trials_completed=trials_total OR total_accepted>=?
                     FROM gru_mining_runs WHERE task_id=?",
                    (target, self.run_id),
                    |r| r.get(0),
                )?;
                if done {
                    FactorStore::update_gru_mining_run_in(
                        tx,
                        UpdateGruMiningRunInput {
                            run_id: self.run_id,
                            status: Status::Completed,
                            error_message: None,
                        },
                    )?;
                }
                if is_new {
                    put_blob(self.blobs_dir, bytes)?;
                }
                Ok(Some(()))
            });
            match result {
                Ok(None) => continue,
                Ok(Some(())) => return Ok(true),
                Err(FactorStoreError::DuplicateExprHash { existing_id, .. }) => {
                    self.record(
                        trial,
                        started,
                        Outcome::HashDup,
                        json!({"factor_id":existing_id}),
                    )?;
                    return Ok(false);
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn accepted_ids(&self) -> Result<Vec<i64>> {
        self.store.write_tx(|tx| {
            let mut stmt = tx.prepare(ACCEPTED_IDS)?;
            let rows = stmt.query_map([self.study_id], |r| r.get(0))?;
            Ok(rows.collect::<std::result::Result<_, _>>()?)
        })
    }

    fn source(&self, id: i64, blobs: &mut Vec<u8>) -> Result<WireBacktestFactorSource> {
        let target = id.to_string();
        let factor = self
            .store
            .get_factor_in_study(Some(self.study_id), &target)?;
        let detail = || {
            self.store
                .get_factor_detail_in_study(Some(self.study_id), &target)
        };
        match factor.kind {
            FactorKind::Expr => Ok(WireBacktestFactorSource::Expr {
                expr_toml: factor.expr_toml,
            }),
            FactorKind::Lgbm => {
                let spec = detail()?
                    .lgbm_spec
                    .ok_or_else(|| invalid("missing LightGBM specification"))?;
                let bytes = read_blob(self.blobs_dir, &spec.model_blob_sha256)?;
                Ok(WireBacktestFactorSource::Lgbm {
                    preprocess: spec.combine_config.preprocess,
                    train_universe: parse_stored(spec.train_universe)?,
                    train_benchmark: parse_stored(spec.train_benchmark)?,
                    train_min_list_days: spec.train_min_list_days,
                    input_exprs: spec
                        .input_factors
                        .into_iter()
                        .map(|s| s.expr_toml)
                        .collect(),
                    fold_models: qsuite_combine::decode_fold_models_blob(&bytes)
                        .map_err(invalid)?,
                })
            }
            FactorKind::Gru => {
                let spec = detail()?
                    .gru_spec
                    .ok_or_else(|| invalid("missing GRU specification"))?;
                archived_source(spec, factor.expr_hash, self.blobs_dir, blobs)
            }
        }
    }

    fn conflict(
        &self,
        backend: &mut dyn KernelBackend,
        trial: &Trial,
        fp: &FactorFingerprint,
        model: &[u8],
        ids: &[i64],
        threshold: f64,
    ) -> Result<Option<(i64, f64)>> {
        let mut suspects = Vec::new();
        let width = (SCREEN_BLOB_BUDGET / fp.data.len().max(1))
            .saturating_sub(1)
            .clamp(1, 256);
        for chunk in ids.chunks(width) {
            self.running()?;
            let mut cached = HashMap::new();
            for raw in self
                .store
                .load_raw_fingerprint_rows(&fp.fp_config_hash, chunk)?
            {
                if (raw.security_count, raw.sample_days) == self.meta.expected_dims {
                    cached.insert(raw.factor_id, raw);
                }
            }
            let mut remaining = chunk;
            while !remaining.is_empty() {
                let mut blobs = Vec::new();
                let candidate =
                    WireFingerprint::attach(fp.clone(), &mut blobs).map_err(proto_error)?;
                let mut history = Vec::new();
                let mut json_bytes = 0;
                for &id in remaining {
                    check_stop(Some(self.stop))?;
                    let offset = blobs.len();
                    let item = if let Some(other) = cached.get(&id) {
                        if !history.is_empty()
                            && blobs.len() + other.compressed_blob.len() + json_bytes
                                > SCREEN_BLOB_BUDGET
                        {
                            break;
                        }
                        GruReference::Cached(attach_stored(
                            cached.remove(&id).unwrap(),
                            &mut blobs,
                        )?)
                    } else {
                        let source = self.source(id, &mut blobs)?;
                        json_bytes += serde_json::to_vec(&source)?.len();
                        GruReference::Source(Box::new(source))
                    };
                    if !history.is_empty() && blobs.len() + json_bytes > SCREEN_BLOB_BUDGET {
                        blobs.truncate(offset);
                        break;
                    }
                    history.push((id, item));
                }
                let (sent, tail) = remaining.split_at(history.len());
                remaining = tail;
                let task = GruEvalTask::Screen {
                    candidate,
                    threshold,
                    history,
                };
                let EvalGruResponse::Screened(hits) =
                    dispatch(backend, &self.cfg.eval, &self.fp, task, blobs, self.stop)?
                else {
                    return Err(invalid("expected GRU coarse matches"));
                };
                if hits.iter().any(|id| sent.binary_search(id).is_err()) {
                    return Err(invalid("unexpected GRU coarse match"));
                }
                suspects.extend(hits);
            }
        }
        let mut remaining = suspects.as_slice();
        while !remaining.is_empty() {
            self.running()?;
            let mut blobs = Vec::new();
            let candidate = Box::new(WireBacktestFactorSource::Gru {
                spec_hash: trial.hash.clone(),
                train_universe: self.cfg.eval.universe.clone(),
                train_benchmark: self.cfg.eval.resolved_benchmark(),
                train_min_list_days: self.cfg.eval.min_list_days,
                gru_config: trial.candidate.train_config.clone(),
                extra_factors: inputs(&self.cfg.extra_factors),
                model_blob: attach(model, &mut blobs)?,
            });
            let mut json_bytes = serde_json::to_vec(&candidate)?.len();
            let mut history = Vec::new();
            for &id in remaining.iter().take(64) {
                check_stop(Some(self.stop))?;
                let offset = blobs.len();
                let source = self.source(id, &mut blobs)?;
                json_bytes += serde_json::to_vec(&source)?.len();
                if !history.is_empty() && blobs.len() + json_bytes > SCREEN_BLOB_BUDGET {
                    blobs.truncate(offset);
                    break;
                }
                history.push((id, source));
            }
            let (sent, tail) = remaining.split_at(history.len());
            remaining = tail;
            let task = GruEvalTask::Exact { candidate, history };
            let EvalGruResponse::Exact(rows) =
                dispatch(backend, &self.cfg.eval, &self.fp, task, blobs, self.stop)?
            else {
                return Err(invalid("expected GRU exact correlations"));
            };
            if rows.len() != sent.len()
                || rows
                    .iter()
                    .zip(sent)
                    .any(|((id, corr), expected)| id != expected || !corr.is_finite())
            {
                return Err(invalid("GRU exact result mismatch"));
            }
            if let Some(hit) = rows.into_iter().find(|(_, corr)| *corr >= threshold) {
                return Ok(Some(hit));
            }
        }
        Ok(None)
    }
}

const ACCEPTED_IDS: &str =
    "SELECT factor_id FROM study_factors WHERE study_id=? AND status='accepted' ORDER BY factor_id";

pub fn archived_source(
    spec: FactorGruSpec,
    spec_hash: String,
    blobs_dir: &Path,
    blobs: &mut Vec<u8>,
) -> Result<WireBacktestFactorSource> {
    let bytes = read_blob(blobs_dir, &spec.model_blob_sha256)?;
    Ok(WireBacktestFactorSource::Gru {
        spec_hash,
        train_universe: parse_stored(spec.train_universe)?,
        train_benchmark: parse_stored(spec.train_benchmark)?,
        train_min_list_days: spec.train_min_list_days,
        gru_config: spec.gru_config,
        extra_factors: inputs(&spec.extra_factors),
        model_blob: attach(&bytes, blobs)?,
    })
}

fn attach(bytes: &[u8], blobs: &mut Vec<u8>) -> Result<BlobRef> {
    let offset = blobs.len().try_into().map_err(invalid)?;
    let len = bytes.len().try_into().map_err(invalid)?;
    blobs.extend_from_slice(bytes);
    Ok(BlobRef { offset, len })
}

fn validate_models(trial: &Trial, out: &RunGruTrainResponse, bytes: &[u8]) -> Result<()> {
    let models = decode_gru_models_blob(bytes).map_err(invalid)?;
    let seeds = &trial.candidate.train_config.gru.seeds;
    if out.folds.len().checked_mul(seeds.len()) != Some(models.len())
        || out
            .folds
            .iter()
            .try_fold(0usize, |sum, f| sum.checked_add(f.pred_samples))
            != Some(out.oos_predicted_cells)
    {
        return Err(invalid("inconsistent GRU model count or predictions"));
    }
    for (idx, fold) in out.folds.iter().enumerate() {
        if fold.fold_index != idx
            || fold.pred_start > fold.pred_end
            || fold.seeds.len() != seeds.len()
        {
            return Err(invalid("invalid GRU fold"));
        }
        for (i, seed) in fold.seeds.iter().enumerate() {
            let model = &models[idx * seeds.len() + i];
            if seed.seed != seeds[i]
                || model.fold_index != idx
                || model.seed != seed.seed
                || model.best_epoch != seed.best_epoch
                || model.pred_start != fold.pred_start
                || model.pred_end != fold.pred_end
                || model.safetensors_bytes.is_empty()
            {
                return Err(invalid("invalid GRU fold model"));
            }
        }
    }
    Ok(())
}
