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
            move || m.mine(&job, wave, log, ctrl, start)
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
            let raw = std::fs::read_to_string(&job.config_toml_path)?;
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
            let client: Box<dyn LlmProvider> = if wave.protocol == "codex_cli" {
                let mut client =
                    CodexCliClient::from_config(config.llm.clone())?.with_log(logger.clone());
                if config.llm.supports_json_object {
                    client = client.with_output_schema(MINING_CANDIDATES_JSON_SCHEMA);
                }
                *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
                Box::new(client)
            } else {
                let client =
                    OpenAiCompatClient::from_config(config.llm.clone())?.with_log(logger.clone());
                *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
                Box::new(client)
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
            .with_store_write_lock(&self.inner.factor_write_lock)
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
                    client.as_ref(),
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
