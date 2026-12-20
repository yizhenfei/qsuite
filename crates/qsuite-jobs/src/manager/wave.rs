use super::*;
use qsuite_mining::{
    LlmError, MINING_CANDIDATES_JSON_SCHEMA, MineConfig, MineOrchestrator, RoundSummary,
};
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    sync::atomic::{AtomicBool, Ordering},
};

struct Control {
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
    cancel: watch::Sender<bool>,
    abort: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl Default for Control {
    fn default() -> Self {
        Self {
            stop: Default::default(),
            drain: Default::default(),
            cancel: watch::channel(false).0,
            abort: Default::default(),
        }
    }
}
impl Control {
    fn cancel(&self) {
        self.stop.store(true, Ordering::Release);
        self.cancel.send_replace(true);
        if let Some(abort) = self.abort.lock().unwrap().take() {
            abort();
        }
    }
}
struct CancelOnDrop(Arc<Control>);
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel()
    }
}

impl JobManager {
    pub(super) async fn run_wave(
        &self,
        job: &Job,
        wave: &WaveCommand,
        log: &RollingLog,
        mut shutdown: watch::Receiver<bool>,
        mut cancellation: watch::Receiver<()>,
        ctx: &TaskContext,
    ) -> Result<WaveExit> {
        let start = Instant::now();
        let id = job.id;
        let _workers = self.inner.cluster.track_wave(id);
        let control = Arc::new(Control::default());
        let _guard = CancelOnDrop(control.clone());
        self.blocking(move |m| m.store().set_pid(id, Some(std::process::id())))
            .await?;
        if self.execution_state(id).await?.stop_reason.is_some() {
            control.cancel();
        }
        let mut task = tokio::task::spawn_blocking({
            let m = self.clone();
            let (wave, job, log, ctrl) = (wave.clone(), job.clone(), log.clone(), control.clone());
            let ctx = ctx.clone();
            move || m.mine(&job, wave, log, ctrl, start, ctx)
        });
        let mut deadline = None;
        let result = loop {
            tokio::select! {
                result = &mut task => break match result {
                    Ok(result) => result,
                    Err(_) => {
                        write_wave_log(log, wave, "mining wave panicked").await?;
                        Ok(WaveExit { code: 3, interrupted: false })
                    }
                },
                _ = shutdown_requested(&mut shutdown), if deadline.is_none() => {
                    control.drain.store(true, Ordering::Release);
                    self.inner.cluster.changed();
                    deadline = Some(Instant::now() + Duration::from_secs(self.inner.cfg.shutdown_grace_secs));
                    write_wave_log(log, wave, "daemon shutting down").await?;
                }
                _ = wait_deadline(deadline), if deadline.is_some() && !control.stop.load(Ordering::Acquire) => control.cancel(),
                _ = self.wait_cancelled(id, &mut cancellation), if !control.stop.load(Ordering::Acquire) => control.cancel()
            }
        };
        let active_ms = elapsed_active_ms(job, start, Instant::now());
        self.blocking(move |m| m.store().finish_child(id, active_ms))
            .await?;
        result
    }

    fn mine(
        &self,
        job: &Job,
        wave: WaveCommand,
        log: RollingLog,
        control: Arc<Control>,
        start: Instant,
        ctx: TaskContext,
    ) -> Result<WaveExit> {
        let write = {
            let wave = wave.clone();
            move |line: String| {
                let text = wave.scrub(line);
                log.write_if(
                    format!("{}\n", text.trim_end_matches('\n')).as_bytes(),
                    || Ok(true),
                )
            }
        };
        let failure = RefCell::new(None);
        let progress = |value: Value| {
            let result = write(value.to_string()).and_then(|()| {
                self.on_progress(
                    job,
                    &wave.api_model,
                    value,
                    elapsed_active_ms(job, start, Instant::now()),
                )
            });
            match result {
                Ok(false) => {}
                Ok(true) => control.cancel(),
                Err(e) => {
                    *failure.borrow_mut() = Some(e);
                    control.cancel();
                }
            }
        };
        let logger = {
            let write = write.clone();
            move |line| {
                let _ = write(line);
            }
        };
        let run = || -> std::result::Result<String, LlmError> {
            let raw = job.config_toml.clone();
            let mut config = MineConfig::deserialize_toml(&raw)?;
            config.llm.protocol.clone_from(&wave.protocol);
            config.llm.model.clone_from(&wave.api_model);
            config.llm.endpoint.clone_from(&wave.endpoint);
            if !wave.supports_temperature {
                config.llm.temperature = None;
            }
            if !wave.supports_json_object {
                config.llm.supports_json_object = false;
            }
            config.llm.api_key = Some(wave.api_key.clone());
            config.validate()?;
            let pending = Arc::new(Mutex::new(None));
            let request_guard = guard(
                ctx.clone(),
                wave.provider_id.clone(),
                control.clone(),
                pending.clone(),
            );
            let client: Box<dyn LlmProvider> = if wave.protocol == "codex_cli" {
                let mut client =
                    CodexCliClient::from_config(config.llm.clone())?.with_log(logger.clone());
                if config.llm.supports_json_object {
                    client = client.with_output_schema(MINING_CANDIDATES_JSON_SCHEMA);
                }
                *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
                Box::new(client.with_request_guard(request_guard))
            } else {
                let client =
                    OpenAiCompatClient::from_config(config.llm.clone())?.with_log(logger.clone());
                *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
                Box::new(client.with_request_guard(request_guard))
            };
            let client = LimitedClient {
                manager: self,
                id: job.id,
                pending,
                client: client.as_ref(),
                control: &control,
            };
            let store = self.factor_store();
            let backend = crate::cluster::ClusterComputeBackend::new(
                self.inner.cluster.clone(),
                crate::cluster::WorkloadId::MiningJob(job.id),
                control.cancel.subscribe(),
                control.drain.clone(),
            );
            let mut miner = MineOrchestrator::new(
                self.inner.engine.new_session(),
                &store,
                config,
                raw,
                control.stop.clone(),
            )
            .with_compute_backend(backend)
            .with_shared_fingerprint_index(&self.inner.fingerprint_index)
            .with_optional_study_id(job.study_id)
            .with_drain_flag(control.drain.clone())
            .with_log(&logger);
            let run_id = Cell::new(0);
            let mut started = |id| {
                run_id.set(id);
                progress(
                    json!({"event":"run_started","run_id":id,"model":wave.api_model,"timestamp":Utc::now()}),
                );
            };
            let mut completed = |round: &RoundSummary| {
                progress(json!({
                    "event":"round_completed","run_id":run_id.get(),"round_no":round.round_no,"timestamp":Utc::now(),
                    "generated":round.generated,"accepted":round.accepted,"quality_failed":round.quality_failed,
                    "too_correlated":round.too_correlated,"hash_dup":round.hash_dup,"rejected_syntax":round.rejected_syntax,
                    "input_cache_hit_tokens":round.usage.cached_tokens,
                    "input_cache_miss_tokens":round.usage.input_cache_miss_tokens(),
                    "output_tokens":round.usage.completion_tokens,"reported_cost":round.usage.reported_cost,"timing":round.timing
                }));
            };
            Ok(miner
                .run_with_hooks(
                    &client,
                    job.current_run_id,
                    Some(&mut started),
                    Some(&mut completed),
                )?
                .stop_reason)
        };
        let exit = if let Some(hook) = &self.inner.cfg.wave_hook {
            let code = hook(crate::config::WaveContext {
                job,
                protocol: &wave.protocol,
                endpoint: &wave.endpoint,
                api_key: &wave.api_key,
                model: &wave.api_model,
                supports_temperature: wave.supports_temperature,
                supports_json_object: wave.supports_json_object,
                progress: &progress,
                log: &logger,
                stop: &control.stop,
                drain: &control.drain,
            });
            WaveExit {
                code,
                interrupted: control.stop.load(Ordering::Acquire)
                    || control.drain.load(Ordering::Acquire),
            }
        } else {
            match run() {
                Ok(reason) => WaveExit {
                    code: 0,
                    interrupted: matches!(reason.as_str(), "stop_requested" | "drain_requested"),
                },
                Err(err) => {
                    write(err.to_string())?;
                    let code = match err {
                        LlmError::Config(_) | LlmError::Quota(_) => 1,
                        LlmError::Eval(_) | LlmError::Factor(_) => 2,
                        _ => 3,
                    };
                    WaveExit {
                        code,
                        interrupted: false,
                    }
                }
            }
        };
        failure.into_inner().map_or(Ok(exit), Err)
    }
    fn on_progress(
        &self,
        job: &Job,
        api_model: &str,
        value: serde_json::Value,
        active_ms: u64,
    ) -> Result<bool> {
        match serde_json::from_value(value)
            .map_err(|_| JobsError::Invalid("invalid mining progress event".into()))?
        {
            Progress::RunStarted { run_id, model } => {
                if model.is_some_and(|model| model != api_model) {
                    return Err(JobsError::Invalid(
                        "mining reported an unexpected model".into(),
                    ));
                }
                let id = job.id;
                self.store().set_run(id, run_id)?;
            }
            Progress::RoundCompleted(round) => {
                let metrics = RoundMetrics {
                    id: 0,
                    job_id: job.id,
                    wave_no: job.waves_completed + 1,
                    run_id: round.run_id,
                    round_no: round.round_no,
                    recorded_at: timestamp(round.timestamp),
                    generated: round.generated,
                    accepted: round.accepted,
                    quality_failed: round.quality_failed,
                    too_correlated: round.too_correlated,
                    hash_dup: round.hash_dup,
                    rejected_syntax: round.rejected_syntax,
                    input_cache_hit_tokens: round.input_cache_hit_tokens,
                    input_cache_miss_tokens: round.input_cache_miss_tokens,
                    output_tokens: round.output_tokens,
                    pricing_tier: String::new(),
                    round_cost: Decimal::ZERO,
                    currency: job.currency.clone(),
                    active_ms,
                    timing: round.timing,
                };
                let reported_cost = round.reported_cost;
                let time = round.timestamp;
                let holiday = self.is_cn_holiday(time);
                let stop = self
                    .store()
                    .record_round(metrics, move |schedule, metrics| {
                        price_round(schedule, metrics, time, holiday, reported_cost)
                    })?;
                return Ok(stop.is_some());
            }
        }
        Ok(false)
    }
}

use qsuite_llm_client::{ChatMessage, CompletionResponse, LlmError as ClientError};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
struct LimitedClient<'a> {
    manager: &'a JobManager,
    id: i64,
    pending: PendingRequest,
    client: &'a dyn LlmProvider,
    control: &'a Control,
}
fn journal_error(e: impl std::fmt::Display) -> ClientError {
    ClientError::Config(format!("LLM journal: {e}"))
}
impl LlmProvider for LimitedClient<'_> {
    fn complete(
        &self,
        system: &str,
        user: &str,
    ) -> std::result::Result<CompletionResponse, ClientError> {
        self.complete_messages(&[ChatMessage::system(system), ChatMessage::user(user)])
    }
    fn complete_messages(
        &self,
        messages: &[ChatMessage],
    ) -> std::result::Result<CompletionResponse, ClientError> {
        let db = self.manager.db_pool();
        let id = self.id;
        let digest = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(messages).map_err(journal_error)?)
        );
        let (run,round):(i64,i64)=db.read().query_row("SELECT r.id,r.rounds_completed+1 FROM mining_runs r JOIN jobs j ON j.current_run_id=r.id WHERE j.task_id=?",[id],|r|Ok((r.get(0)?,r.get(1)?))).map_err(journal_error)?;
        let saved=db.read().query_row("SELECT digest,response_json,reconcile_status FROM mining_requests WHERE task_id=? AND run_id=? AND round_no=?",[id,run,round],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?,r.get::<_,String>(2)?))).optional().map_err(journal_error)?;
        if let Some((prior, response, reconcile_status)) = saved
            && reconcile_status != "discarded"
        {
            if prior != digest {
                return Err(journal_error("input changed during recovery"));
            }
            return serde_json::from_str(&response.ok_or_else(|| {
                journal_error("unconfirmed request requires manual reconciliation")
            })?)
            .map_err(journal_error);
        }
        *self.pending.lock().unwrap() = Some((run, round, digest));
        let response = self.client.complete_messages(messages);
        let stamp = timestamp(Utc::now());
        match &response {
            Ok(value) => {
                let json = serde_json::to_string(value).map_err(journal_error)?;
                db.write_tx_finalizing(|tx| {
                    tx.execute(
                        "UPDATE mining_requests SET response_json=?, reconcile_status='confirmed', updated_at=? WHERE task_id=? AND run_id=? AND round_no=?",
                        params![json, stamp, id, run, round],
                    )
                })
                .map_err(journal_error)?;
            }
            Err(_) if self.control.stop.load(Ordering::Acquire) => {}
            Err(_) => {
                db.write_tx_finalizing(|tx| {
                    tx.execute(
                        "DELETE FROM mining_requests WHERE task_id=? AND run_id=? AND round_no=?",
                        [id, run, round],
                    )
                })
                .map_err(journal_error)?;
            }
        }
        response
    }
}

type PendingRequest = Arc<Mutex<Option<(i64, i64, String)>>>;
fn guard(
    ctx: TaskContext,
    provider: String,
    control: Arc<Control>,
    pending: PendingRequest,
) -> qsuite_llm_client::client::RequestGuard {
    Box::new(move || {
        let mut cancel = control.cancel.subscribe();
        ctx.set_wait_reason(Some("provider"))
            .map_err(journal_error)?;
        let acquired = tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                _=cancel.wait_for(|stop|*stop)=>Err(ClientError::Http("cancelled".into())),
                p=ctx.acquire_llm_permit(&provider)=>p.map_err(journal_error),
            }
        });
        ctx.set_wait_reason(None).map_err(journal_error)?;
        let permit = acquired?;
        if let Some((run, round, digest)) = pending.lock().unwrap().take() {
            let stamp = timestamp(Utc::now());
            ctx.manager
                .db_pool()
                .write_tx(|tx| {
                    tx.execute(
                "INSERT INTO mining_requests(task_id,run_id,round_no,digest,reconcile_status,updated_at) VALUES(?,?,?,?,'pending',?)
                 ON CONFLICT(task_id,run_id,round_no) DO UPDATE SET digest=excluded.digest,response_json=NULL,reconcile_status='pending',updated_at=excluded.updated_at",
                params![ctx.task.task_id, run, round, digest, stamp],
            )
                })
                .map_err(journal_error)?;
        }
        Ok(Box::new(permit))
    })
}
