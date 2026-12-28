use super::*;
use qsuite_mining::{
    LlmError, MINING_CANDIDATES_JSON_SCHEMA, MineConfig, MineOrchestrator, RoundSummary,
};
use qsuite_storage::tasks::WaitReason;
use serde_json::{Value, json};
use std::{
    cell::{Cell, RefCell},
    collections::HashSet,
    sync::atomic::{AtomicBool, Ordering},
};

struct Control {
    db: SqlitePool,
    task_id: i64,
    epoch: i64,
    reset_parse_errors: bool,
    waits: Mutex<ModelWaits>,
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
    cancel: watch::Sender<bool>,
    abort: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl Control {
    fn new(db: SqlitePool, task_id: i64, epoch: i64, reset_parse_errors: bool) -> Self {
        Self {
            db,
            task_id,
            epoch,
            reset_parse_errors,
            waits: Mutex::default(),
            stop: Default::default(),
            drain: Default::default(),
            cancel: watch::channel(false).0,
            abort: Default::default(),
        }
    }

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
        ctx: &TaskContext,
        reset_parse_errors: bool,
    ) -> Result<WaveExit> {
        let start = Instant::now();
        let id = job.id;
        let _workers = self.inner.cluster.track_wave(id);
        let control = Arc::new(Control::new(
            ctx.manager.db_pool().clone(),
            id,
            ctx.task.run_epoch,
            reset_parse_errors,
        ));
        let _guard = CancelOnDrop(control.clone());
        let mut signal = ctx.control_signal();
        if *signal.borrow() != super::ControlSignal::Run
            || self.execution_state(id).await?.stop_reason.is_some()
        {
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
                        Ok(WaveExit {
                            code: 3,
                            interrupted: false,
                            stop_reason: None,
                        })
                    }
                },
                _ = shutdown_requested(&mut shutdown), if deadline.is_none() => {
                    control.drain.store(true, Ordering::Release);
                    self.inner.cluster.changed();
                    deadline = Some(Instant::now() + Duration::from_secs(self.inner.cfg.shutdown_grace_secs));
                    write_wave_log(log, wave, "daemon shutting down").await?;
                }
                refreshed = async {
                    sleep(Duration::from_secs(300)).await;
                    let ctrl = control.clone();
                    self.blocking(move |_| ctrl.heartbeat()).await
                }, if !control.stop.load(Ordering::Acquire) => {
                    if let Err(error) = refreshed {
                        tracing::warn!(id, %error, "could not refresh model wait");
                    }
                }
                _ = wait_deadline(deadline), if deadline.is_some() && !control.stop.load(Ordering::Acquire) => control.cancel(),
                _ = super::control_requested(&mut signal), if !control.stop.load(Ordering::Acquire) => control.cancel()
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
        if self.reconcile_unbilled_completed_rounds(
            job,
            elapsed_active_ms(job, start, Instant::now()),
            false,
        )? {
            control.cancel();
            return Ok(WaveExit {
                code: 0,
                interrupted: true,
                stop_reason: None,
            });
        }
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
                    &ctx.task,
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
            let arena_market = self
                .factor_service()
                .get_mining_arena(&job.mining_arena_id.to_string())
                .map_err(|e| LlmError::Config(e.to_string()))?
                .arena
                .market
                .parse::<qsuite_core::MarketDomain>()
                .map_err(|e| LlmError::Config(e.to_string()))?;
            config.validate_for_market(arena_market)?;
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
            let store = self.factor_service();
            let create_run = |input: qsuite_factor_service::CreateMiningRunInput<'_>| {
                self.store()
                    .create_mining_run_for_job(&ctx.task, job, input)
                    .map_err(|err| {
                        // Preserve the original writer error, as for a rejected
                        // run_started. A stale cursor must never retry a wave.
                        *failure.borrow_mut() = Some(err);
                        FactorServiceError::Conflict("mining run registration failed".into())
                    })
            };
            let backend = crate::cluster::ClusterComputeBackend::new(
                self.inner.cluster.clone(),
                crate::cluster::WorkloadId::MiningJob(job.id),
                control.cancel.subscribe(),
                control.drain.clone(),
            );
            let mut miner =
                MineOrchestrator::new(&store, config, raw, control.stop.clone(), backend)
                    .with_mining_arena_id(job.mining_arena_id)
                    .with_job(job.id, &create_run)
                    .with_preserve_legacy_ic_horizon(true)
                    .with_drain_flag(control.drain.clone())
                    .with_reset_parse_errors(control.reset_parse_errors)
                    .with_log(&logger);
            let run_id = Cell::new(0);
            let mut started = |id| {
                run_id.set(id);
                progress(
                    json!({"event":"run_started","run_id":id,"model":wave.api_model,"timestamp":Utc::now()}),
                );
            };
            let mut completed = |round: &RoundSummary| {
                let recovered_usage = self
                    .db_pool()
                    .read()
                    .query_row(
                        "SELECT response_json FROM mining_requests
                         WHERE task_id = ?1 AND run_id = ?2 AND round_no = ?3
                           AND reconcile_status != 'discarded' AND response_json IS NOT NULL",
                        params![job.id, run_id.get(), round.round_no as i64],
                        |r| r.get::<_, String>(0),
                    )
                    .optional()
                    .ok()
                    .flatten()
                    .and_then(|raw| serde_json::from_str::<CompletionResponse>(&raw).ok())
                    .map(|resp| resp.usage);
                let usage = recovered_usage.unwrap_or(round.usage);
                progress(json!({
                    "event":"round_completed","run_id":run_id.get(),"round_no":round.round_no,"timestamp":Utc::now(),
                    "generated":round.generated,"accepted":round.accepted,"quality_failed":round.quality_failed,
                    "too_correlated":round.too_correlated,"hash_dup":round.hash_dup,"rejected_syntax":round.rejected_syntax,
                    "input_cache_hit_tokens":usage.cached_tokens,
                    "input_cache_miss_tokens":usage.input_cache_miss_tokens(),
                    "output_tokens":usage.completion_tokens,"reported_cost":usage.reported_cost,"timing":round.timing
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
                stop_reason: None,
            }
        } else {
            match run() {
                Ok(reason) => {
                    let interrupted =
                        matches!(reason.as_str(), "stop_requested" | "drain_requested");
                    WaveExit {
                        code: 0,
                        interrupted,
                        stop_reason: (!interrupted && !reason.is_empty()).then_some(reason),
                    }
                }
                // Cancellation has already closed this run in the parent's
                // transaction. A late save through the ordinary task fence
                // cannot write again, and is not a failed wave.
                Err(LlmError::Store(_))
                    if ctx.manager.task(job.id).is_ok_and(|t| {
                        t.run_epoch == control.epoch
                            && t.status == qsuite_storage::tasks::TaskStatus::Cancelling
                    }) =>
                {
                    WaveExit {
                        code: 0,
                        interrupted: true,
                        stop_reason: None,
                    }
                }
                Err(LlmError::Compute(error)) => {
                    use qsuite_worker_proto::ProtoError;
                    tracing::warn!(job_id = job.id, %error, "mining wave compute error");
                    // Pre-dispatch failures must not retry a whole wave. Do
                    // not expose a store path or a raw worker payload.
                    let message = match *error {
                        ProtoError::MarketLockTimeout(_) => error.to_string(),
                        ProtoError::Storage(_) => "mining storage error".into(),
                        ProtoError::ManifestMismatch(_) => "mining market manifest mismatch".into(),
                        ProtoError::Cancelled => "mining compute cancelled".into(),
                        _ => "mining compute error".into(),
                    };
                    write(message.clone())?;
                    return Err(JobsError::External(message));
                }
                Err(err) => {
                    write(err.to_string())?;
                    let code = match err {
                        LlmError::Config(_) | LlmError::Quota(_) | LlmError::Parse(_) => 1,
                        LlmError::Eval(_) | LlmError::Factor(_) => 2,
                        _ => 3,
                    };
                    WaveExit {
                        code,
                        interrupted: false,
                        stop_reason: None,
                    }
                }
            }
        };
        failure.into_inner().map_or(Ok(exit), Err)
    }

    pub(super) fn reconcile_unbilled_completed_rounds(
        &self,
        job: &Job,
        active_ms: u64,
        force_finalize_run: bool,
    ) -> Result<bool> {
        let Some(run_id) = job.current_run_id else {
            return Ok(false);
        };
        struct PendingRoundLedger {
            round_no: u64,
            generated: u64,
            accepted: u64,
            quality_failed: u64,
            too_correlated: u64,
            hash_dup: u64,
            rejected_syntax: u64,
            usage: qsuite_mining::TokenUsage,
            llm_ms: u64,
            timestamp: DateTime<Utc>,
        }
        let unbilled = {
            let conn = self.db_pool().read();
            let rounds_completed: i64 = conn
                .query_row(
                    "SELECT rounds_completed FROM mining_runs WHERE id = ?1",
                    [run_id],
                    |r| r.get(0),
                )
                .optional()?
                .unwrap_or(0);
            let mut items = Vec::new();
            if rounds_completed > 0 {
                let mut stmt = conn.prepare(
                    "SELECT round_no FROM mining_round_metrics
                     WHERE job_id = ?1 AND run_id = ?2",
                )?;
                let billed: HashSet<i64> = stmt
                    .query_map(params![job.id, run_id], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                for round_no in 1..=rounds_completed {
                    if billed.contains(&round_no) {
                        continue;
                    }
                    let req_row: Option<(String, String)> = conn
                        .query_row(
                            "SELECT response_json, updated_at FROM mining_requests
                             WHERE task_id = ?1 AND run_id = ?2 AND round_no = ?3
                               AND reconcile_status != 'discarded' AND response_json IS NOT NULL",
                            params![job.id, run_id, round_no],
                            |r| Ok((r.get(0)?, r.get(1)?)),
                        )
                        .optional()?;
                    let (req_usage, req_time) = match req_row {
                        Some((raw, updated_at)) => (
                            serde_json::from_str::<CompletionResponse>(&raw)
                                .ok()
                                .map(|resp| resp.usage),
                            DateTime::parse_from_rfc3339(&updated_at)
                                .ok()
                                .map(|dt| dt.with_timezone(&Utc)),
                        ),
                        None => (None, None),
                    };
                    struct AssistantMsgRow {
                        prompt: Option<i64>,
                        cached: Option<i64>,
                        completion: Option<i64>,
                        llm_ms: Option<i64>,
                        created_at: String,
                    }
                    let msg_row: Option<AssistantMsgRow> = conn
                        .query_row(
                            "SELECT prompt_tokens, cached_tokens, completion_tokens, llm_ms, created_at
                             FROM mining_messages
                             WHERE run_id = ?1 AND round_no = ?2 AND role = 'assistant'
                             ORDER BY seq DESC, id DESC LIMIT 1",
                            params![run_id, round_no],
                            |r| {
                                Ok(AssistantMsgRow {
                                    prompt: r.get(0)?,
                                    cached: r.get(1)?,
                                    completion: r.get(2)?,
                                    llm_ms: r.get(3)?,
                                    created_at: r.get(4)?,
                                })
                            },
                        )
                        .optional()?;
                    let (msg_usage, msg_llm_ms, msg_time) = match msg_row {
                        Some(row) => (
                            Some(qsuite_mining::TokenUsage {
                                prompt_tokens: row.prompt.unwrap_or(0).max(0) as u64,
                                cached_tokens: row.cached.unwrap_or(0).max(0) as u64,
                                prompt_cache_miss_tokens: None,
                                completion_tokens: row.completion.unwrap_or(0).max(0) as u64,
                                reported_cost: None,
                            }),
                            row.llm_ms.unwrap_or(0).max(0) as u64,
                            DateTime::parse_from_rfc3339(&row.created_at)
                                .ok()
                                .map(|dt| dt.with_timezone(&Utc)),
                        ),
                        None => (None, 0, None),
                    };
                    let (
                        generated,
                        accepted,
                        quality_failed,
                        too_correlated,
                        hash_dup,
                        rejected_syntax,
                    ): (i64, i64, i64, i64, i64, i64) = conn.query_row(
                        "SELECT
                            COUNT(*),
                            COALESCE(SUM(CASE WHEN outcome = 'accepted' THEN 1 ELSE 0 END), 0),
                            COALESCE(SUM(CASE WHEN outcome = 'quality_failed' THEN 1 ELSE 0 END), 0),
                            COALESCE(SUM(CASE WHEN outcome = 'too_correlated' THEN 1 ELSE 0 END), 0),
                            COALESCE(SUM(CASE WHEN outcome = 'hash_dup' THEN 1 ELSE 0 END), 0),
                            COALESCE(SUM(CASE WHEN outcome NOT IN ('accepted', 'quality_failed', 'too_correlated', 'hash_dup') THEN 1 ELSE 0 END), 0)
                         FROM mining_attempts
                         WHERE run_id = ?1 AND round_no = ?2",
                        params![run_id, round_no],
                        |r| {
                            Ok((
                                r.get(0)?,
                                r.get(1)?,
                                r.get(2)?,
                                r.get(3)?,
                                r.get(4)?,
                                r.get(5)?,
                            ))
                        },
                    )?;
                    if req_usage.is_none() && msg_usage.is_none() && generated == 0 {
                        continue;
                    }
                    items.push(PendingRoundLedger {
                        round_no: round_no as u64,
                        generated: generated.max(0) as u64,
                        accepted: accepted.max(0) as u64,
                        quality_failed: quality_failed.max(0) as u64,
                        too_correlated: too_correlated.max(0) as u64,
                        hash_dup: hash_dup.max(0) as u64,
                        rejected_syntax: rejected_syntax.max(0) as u64,
                        usage: req_usage.or(msg_usage).unwrap_or_default(),
                        llm_ms: msg_llm_ms,
                        timestamp: req_time.or(msg_time).unwrap_or_else(Utc::now),
                    });
                }
            }
            items
        };
        let mut should_stop = false;
        for item in unbilled {
            let reported_cost = item.usage.reported_cost;
            let time = item.timestamp;
            let holiday = self.is_cn_holiday(time);
            let metrics = RoundMetrics {
                id: 0,
                job_id: job.id,
                wave_no: job.waves_completed + 1,
                run_id,
                round_no: item.round_no,
                recorded_at: timestamp(time),
                generated: item.generated,
                accepted: item.accepted,
                quality_failed: item.quality_failed,
                too_correlated: item.too_correlated,
                hash_dup: item.hash_dup,
                rejected_syntax: item.rejected_syntax,
                input_cache_hit_tokens: item.usage.cached_tokens,
                input_cache_miss_tokens: item.usage.input_cache_miss_tokens(),
                output_tokens: item.usage.completion_tokens,
                pricing_tier: String::new(),
                round_cost: Decimal::ZERO,
                currency: job.currency.clone(),
                active_ms,
                timing: json!({ "llm_ms": item.llm_ms }),
            };
            let stop = self
                .store()
                .record_round(metrics, move |schedule, metrics| {
                    price_round(schedule, metrics, time, holiday, reported_cost)
                })?;
            if stop.is_some() {
                should_stop = true;
            }
        }
        let stop_now = force_finalize_run
            || should_stop
            || self.store().get_job(job.id)?.stop_reason.is_some();
        if stop_now {
            let fs = self.factor_service();
            if let Ok(run) = fs.get_mining_run(run_id)
                && matches!(
                    run.status,
                    qsuite_factor_service::MiningRunStatus::Running
                        | qsuite_factor_service::MiningRunStatus::Stopped
                )
            {
                let (persisted_attempts, persisted_accepted) = fs.count_mining_attempts(run_id)?;
                let (persisted_prompt_tokens, persisted_completion_tokens) =
                    fs.sum_mining_message_tokens(run_id)?;
                if run.status == qsuite_factor_service::MiningRunStatus::Running
                    || run.total_generated != persisted_attempts
                    || run.total_accepted != persisted_accepted
                    || run.prompt_tokens != persisted_prompt_tokens
                    || run.completion_tokens != persisted_completion_tokens
                {
                    fs.update_mining_run(qsuite_factor_service::UpdateMiningRunInput {
                        run_id,
                        status: qsuite_factor_service::MiningRunStatus::Stopped,
                        rounds_completed: run.rounds_completed,
                        total_generated: persisted_attempts,
                        total_accepted: persisted_accepted,
                        prompt_tokens: persisted_prompt_tokens,
                        completion_tokens: persisted_completion_tokens,
                    })?;
                }
            }
        }
        Ok(stop_now)
    }

    fn on_progress(
        &self,
        task: &qsuite_storage::tasks::TaskRecord,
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
                self.store()
                    .set_run(task, job, run_id, self.inner.cfg.wave_hook.is_some())?;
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
    Box::new(move || control.request(&pending, ctx.acquire_llm_permit(&provider)))
}

// Only the newest live request is visible. Keep older requests until they
// finish so out-of-order releases cannot clear a concurrent wait.
#[derive(Default)]
struct ModelWaits {
    next_id: u64,
    active: BTreeMap<u64, WaitReason>,
    displayed: Option<(WaitReason, String)>,
}

struct ModelWait {
    control: Arc<Control>,
    id: u64,
}

impl Control {
    fn request(
        self: &Arc<Self>,
        pending: &PendingRequest,
        acquire: impl Future<Output = Result<crate::LlmPermit>>,
    ) -> std::result::Result<Box<dyn Send>, ClientError> {
        let mut cancel = self.cancel.subscribe();
        let id = {
            let mut waits = self.waits.lock().unwrap();
            waits.next_id += 1;
            waits.next_id
        };
        let wait = ModelWait {
            control: self.clone(),
            id,
        };
        wait.set(Some(WaitReason::Provider), None)
            .map_err(journal_error)?;
        let permit = tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                _ = cancel.wait_for(|stop| *stop) => Err(ClientError::Http("cancelled".into())),
                p = acquire => p.map_err(journal_error),
            }
        })?;
        let journal = pending.lock().unwrap().take();
        wait.set(Some(WaitReason::ProviderResponse), journal)
            .map_err(journal_error)?;
        Ok(Box::new((wait, permit)))
    }

    // The stall detector uses updated_at. Leave the start of this wait and
    // the last committed round untouched during slow calls.
    fn heartbeat(&self) -> Result<()> {
        let waits = self.waits.lock().unwrap();
        if let Some((reason, since)) = &waits.displayed {
            self.db.write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET updated_at=?1 WHERE task_id=?2 AND run_epoch=?3
                     AND status='running' AND wait_reason=?4 AND wait_started_at=?5",
                    params![
                        timestamp(Utc::now()),
                        self.task_id,
                        self.epoch,
                        reason,
                        since
                    ],
                )
            })?;
        }
        Ok(())
    }
}

impl ModelWait {
    fn set(
        &self,
        reason: Option<WaitReason>,
        journal: Option<(i64, i64, String)>,
    ) -> rusqlite::Result<()> {
        let ctrl = &self.control;
        let mut waits = ctrl.waits.lock().unwrap();
        if let Some(reason) = reason {
            waits.active.insert(self.id, reason);
        } else {
            waits.active.remove(&self.id);
        }
        let next = waits.active.last_key_value().map(|(_, reason)| *reason);
        let previous = waits.displayed.as_ref().map(|(reason, _)| *reason);
        if previous == next && journal.is_none() {
            return Ok(());
        }
        let since = waits.displayed.as_ref().map(|(_, stamp)| stamp);
        let changed = ctrl.db.write_tx(|tx| {
            let stamp = timestamp(Utc::now());
            if let Some((run, round, digest)) = journal {
                tx.execute(
                    "INSERT INTO mining_requests(task_id,run_id,round_no,digest,reconcile_status,updated_at)
                     VALUES(?,?,?,?,'pending',?)
                     ON CONFLICT(task_id,run_id,round_no) DO UPDATE SET digest=excluded.digest,
                     response_json=NULL,reconcile_status='pending',updated_at=excluded.updated_at",
                    params![ctrl.task_id, run, round, digest, stamp],
                )?;
            }
            // Another producer can replace the wait even during this epoch.
            // Match both the reason and its start to protect a later identical wait.
            let changed = previous != next && tx.execute(
                "UPDATE tasks SET wait_reason=?1,wait_started_at=?2,updated_at=?3
                 WHERE task_id=?4 AND run_epoch=?5 AND status='running'
                 AND wait_reason IS ?6 AND wait_started_at IS ?7",
                params![next, next.map(|_| &stamp), stamp, ctrl.task_id, ctrl.epoch, previous, since],
            )? == 1;
            Ok::<_, rusqlite::Error>(changed.then_some(stamp))
        })?;
        if previous != next {
            waits.displayed = next.zip(changed);
        }
        Ok(())
    }
}

impl Drop for ModelWait {
    fn drop(&mut self) {
        // The scoped pool rejects an expired epoch or a cancelled task before
        // running our SQL. The status transition already cleared that wait.
        if let Err(error) = self.set(None, None)
            && !matches!(error, rusqlite::Error::QueryReturnedNoRows)
        {
            tracing::warn!(task_id = self.control.task_id, %error, "could not clear model wait");
        }
    }
}

#[cfg(test)]
mod tests;
