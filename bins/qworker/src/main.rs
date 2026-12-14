use clap::Parser;
use qsuite_core::TradeDate;
use qsuite_data_engine::SharedDataEngine;
use qsuite_eval::{ComputePool, DedupPanelCache, default_compute_threads};
use qsuite_factor_store::{
    CurateOptions, CurationRunMode, FactorStore, FactorStoreError, StudyCombineExecutionOutcome,
    StudySeedExecutionOutcome,
};
use qsuite_llm::{
    CodexCliClient, LlmError, LlmProvider, MINING_CANDIDATES_JSON_SCHEMA, MineConfig,
    MineOrchestrator, MiningMemory, OpenAiCompatClient, RoundSummary,
};
use qsuite_storage::{config, sqlite::SqliteConfig};
use qsuite_store::DataStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    cell::Cell,
    collections::HashMap,
    io::{self, BufRead, BufWriter, Write},
    panic::{AssertUnwindSafe, catch_unwind},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
}

enum Command {
    StartMiningWave(Wave),
    RunCuration(CurationWave),
    RunStudySeed(StudySeedWave),
    RunStudyCombine(StudyCombineWave),
    RunStudySegmentLgbmEval(StudySegmentLgbmEvalWave),
    CancelTask { task_id: u64 },
    Drain { grace_secs: u64 },
}

fn parse_command(line: &str) -> Result<Command, (Option<u64>, String)> {
    let value: Value = serde_json::from_str(line).map_err(|e| (None, e.to_string()))?;
    let task_id = value.get("task_id").and_then(Value::as_u64);
    let cmd = value
        .get("cmd")
        .and_then(Value::as_str)
        .ok_or_else(|| (task_id, "missing cmd".to_string()))?;
    let parsed: Result<Command, serde_json::Error> = match cmd {
        "start_mining_wave" => serde_json::from_value(value).map(Command::StartMiningWave),
        "run_curation" => serde_json::from_value(value).map(Command::RunCuration),
        "run_study_seed" => serde_json::from_value(value).map(Command::RunStudySeed),
        "run_study_combine" => serde_json::from_value(value).map(Command::RunStudyCombine),
        "run_study_segment_lgbm_eval" => {
            serde_json::from_value(value).map(Command::RunStudySegmentLgbmEval)
        }
        "cancel_task" => value
            .get("task_id")
            .and_then(Value::as_u64)
            .map(|task_id| Command::CancelTask { task_id })
            .ok_or_else(|| serde::de::Error::custom("missing task_id")),
        "drain" => value
            .get("grace_secs")
            .and_then(Value::as_u64)
            .map(|grace_secs| Command::Drain { grace_secs })
            .ok_or_else(|| serde::de::Error::custom("missing grace_secs")),
        other => Err(serde::de::Error::custom(format!("unknown cmd {other}"))),
    };
    parsed.map_err(|e| (task_id, e.to_string()))
}

fn optional_date<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<TradeDate>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|s| s.parse().map_err(serde::de::Error::custom))
        .transpose()
}

#[derive(Deserialize)]
struct CurationWave {
    task_id: u64,
    run_id: i64,
    mode: CurationRunMode,
    #[serde(default, deserialize_with = "optional_date")]
    stock_anchor_start: Option<TradeDate>,
    #[serde(default, deserialize_with = "optional_date")]
    stock_anchor_end: Option<TradeDate>,
    #[serde(default, deserialize_with = "optional_date")]
    etf_anchor_start: Option<TradeDate>,
    #[serde(default, deserialize_with = "optional_date")]
    etf_anchor_end: Option<TradeDate>,
}

#[derive(Deserialize)]
struct StudySeedWave {
    task_id: u64,
    run_id: i64,
}

#[derive(Deserialize)]
struct StudyCombineWave {
    task_id: u64,
    run_id: i64,
}

#[derive(Deserialize)]
struct StudySegmentLgbmEvalWave {
    task_id: u64,
    study_id: i64,
    segment_seq: i32,
}

fn default_protocol() -> String {
    "openai_compat".into()
}

#[derive(Deserialize)]
struct Wave {
    #[serde(default)]
    study_id: Option<i64>,
    #[serde(default = "default_protocol")]
    protocol: String,
    task_id: u64,
    job_id: i64,
    mine_config: String,
    model: String,
    endpoint: String,
    #[serde(default)]
    api_key: String,
    resume_run_id: Option<i64>,
    supports_temperature: bool,
    supports_json_object: bool,
}

struct Worker {
    engine: Arc<SharedDataEngine>,
    pool: Arc<ComputePool>,
    memory: MiningMemory,
    panel_cache: Arc<DedupPanelCache>,
    db: PathBuf,
    models_dir: PathBuf,
    lgbm_library_path: Option<PathBuf>,
    compute_threads: usize,
    sqlite: SqliteConfig,
    write_lock: Arc<Mutex<()>>,
    out: Mutex<BufWriter<io::Stdout>>,
}

#[derive(Default)]
struct Control {
    seed_stop: AtomicBool,
    stop: Arc<AtomicBool>,
    drain: Arc<AtomicBool>,
    abort: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Control {
    fn interruption_reason(&self) -> &'static str {
        if self.stop.load(Ordering::Acquire) || !self.drain.load(Ordering::Acquire) {
            "cancelled"
        } else {
            "drain_requested"
        }
    }

    fn cancel(&self) {
        self.stop.store(true, Ordering::Release);
        self.seed_stop.store(true, Ordering::Release);
        if let Some(abort) = self.abort.lock().unwrap().take() {
            abort();
        }
    }
}

impl Worker {
    fn emit(&self, value: Value) {
        let mut out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        if writeln!(out, "{value}").and_then(|_| out.flush()).is_err() {
            std::process::exit(0)
        }
    }

    fn run(self: &Arc<Self>, wave: &Wave, control: &Control) -> Result<String, LlmError> {
        let task_id = wave.task_id;
        let raw =
            if wave.mine_config.contains('\n') || wave.mine_config.trim_start().starts_with('[') {
                wave.mine_config.clone()
            } else {
                std::fs::read_to_string(&wave.mine_config)?
            };
        let mut config = MineConfig::deserialize_toml(&raw)?;
        config.llm.protocol.clone_from(&wave.protocol);
        config.llm.model.clone_from(&wave.model);
        config.llm.endpoint.clone_from(&wave.endpoint);
        if !wave.supports_temperature {
            config.llm.temperature = None;
        }
        if !wave.supports_json_object {
            config.llm.supports_json_object = false;
        }
        config.llm.api_key = Some(wave.api_key.clone());
        config.validate()?;
        let worker = self.clone();
        let key = wave.api_key.clone();
        if wave.protocol != "codex_cli" && key.trim().is_empty() {
            return Err(LlmError::Config("API key is empty".into()));
        }
        let log = move |line: String| {
            let line = if key.is_empty() {
                line
            } else {
                line.replace(&key, "***")
            };
            worker.emit(json!({"event":"task_log","task_id":task_id,"line":line}))
        };
        let client: Box<dyn LlmProvider> = if wave.protocol == "codex_cli" {
            let mut client = CodexCliClient::from_config(config.llm.clone())?.with_log(log.clone());
            if config.llm.supports_json_object {
                client = client.with_output_schema(MINING_CANDIDATES_JSON_SCHEMA);
            }
            *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
            Box::new(client)
        } else {
            let client = OpenAiCompatClient::from_config(config.llm.clone())?.with_log(log.clone());
            *control.abort.lock().unwrap() = Some(Box::new(client.cancel_handle()));
            Box::new(client)
        };
        let store = FactorStore::with_config(&self.db, &self.sqlite);
        let mut miner = MineOrchestrator::new(
            self.engine.new_session(),
            &store,
            config,
            raw,
            control.stop.clone(),
        )
        .with_optional_study_id(wave.study_id)
        .with_compute_pool(&self.pool)
        .with_memory_budget(&self.memory)
        .with_dedup_panel_cache(&self.panel_cache)
        .with_store_write_lock(&self.write_lock)
        .with_drain_flag(control.drain.clone())
        .with_log(&log);
        let progress = |progress: Value| {
            self.emit(json!({"event":"task_progress","task_id":task_id,"progress":progress}))
        };
        let run_id = Cell::new(0);
        let mut started = |id: i64| {
            #[cfg(test)]
            if wave.job_id == 0 {
                self.pool
                    .evaluate(vec![()], |()| panic!("injected factor panic"));
            }
            run_id.set(id);
            progress(
                json!({"event":"run_started","run_id":id,"model":wave.model,"timestamp":chrono::Utc::now().to_rfc3339()}),
            );
        };
        let mut completed = |round: &RoundSummary| {
            progress(json!({
                "event": "round_completed",
                "run_id": run_id.get(),
                "round_no": round.round_no,
                "timestamp": chrono::Utc::now().to_rfc3339(),
                "generated": round.generated,
                "accepted": round.accepted,
                "quality_failed": round.quality_failed,
                "too_correlated": round.too_correlated,
                "hash_dup": round.hash_dup,
                "rejected_syntax": round.rejected_syntax,
                "input_cache_hit_tokens": round.usage.cached_tokens,
                "input_cache_miss_tokens": round.usage.input_cache_miss_tokens(),
                "output_tokens": round.usage.completion_tokens,
                "reported_cost": round.usage.reported_cost,
                "timing": round.timing,
            }));
        };
        let summary = miner.run_with_hooks(
            client.as_ref(),
            wave.resume_run_id,
            Some(&mut started),
            Some(&mut completed),
        )?;
        Ok(summary.stop_reason)
    }

    fn factor_task(
        &self,
        task_id: u64,
        run_id: Option<i64>,
        work: impl FnOnce(&FactorStore) -> Result<Value, FactorStoreError>,
    ) {
        let store = FactorStore::with_config(&self.db, &self.sqlite);
        let outcome = catch_unwind(AssertUnwindSafe(|| work(&store)));
        let (error, kind) = match outcome {
            Ok(Ok(progress)) => {
                self.emit(json!({"event":"task_progress","task_id":task_id,"progress":progress}));
                (None, None)
            }
            Ok(Err(err)) => {
                let kind = match err {
                    FactorStoreError::Conflict(_) | FactorStoreError::StudyBoundaryViolation(_) => {
                        "conflict"
                    }
                    FactorStoreError::StudyNotFound(_) | FactorStoreError::NotFound(_) => {
                        "not_found"
                    }
                    FactorStoreError::InvalidInput(_) | FactorStoreError::Factor(_) => "invalid",
                    _ => "internal",
                };
                (Some(err.to_string()), Some(kind))
            }
            Err(payload) => (Some(panic_message(payload)), Some("internal")),
        };
        if let (Some(id), Some(message)) = (run_id, &error) {
            let _ = store.fail_curation_run(id, message);
        }
        self.emit(json!({"event":"task_finished","task_id":task_id,"exit_code":i32::from(error.is_some()),"interrupted":false,"error":error,"error_kind":kind}));
    }

    fn curate(&self, wave: CurationWave) {
        self.factor_task(wave.task_id, Some(wave.run_id), |store| {
            let options = CurateOptions {
                mode: wave.mode,
                existing_run_id: Some(wave.run_id),
                stock_anchor_start: wave.stock_anchor_start,
                stock_anchor_end: wave.stock_anchor_end,
                etf_anchor_start: wave.etf_anchor_start,
                etf_anchor_end: wave.etf_anchor_end,
                ..Default::default()
            };
            let mut session = self.engine.new_session().into();
            let run = store.curate_factors(&mut session, Some(&self.pool), &options)?;
            Ok(json!({"event":"curation_completed","run":run}))
        });
    }

    fn seed(&self, wave: StudySeedWave, control: &Control) {
        let id = wave.task_id;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let store = FactorStore::with_config(&self.db, &self.sqlite);
            let mut session = self.engine.new_session().into();
            store.execute_study_seed_run(
                wave.run_id,
                &mut session,
                Some(&self.pool),
                Some(&control.seed_stop),
            )
        }));
        let (stop_reason, error) = match result {
            Ok(Ok(StudySeedExecutionOutcome::Completed(run))) => {
                self.emit(json!({"event":"study_seed_completed","task_id":id,"run":run}));
                (None, None)
            }
            Ok(Ok(StudySeedExecutionOutcome::Interrupted)) => {
                (Some(control.interruption_reason()), None)
            }
            Ok(Err(err)) => (None, Some(err.to_string())),
            Err(payload) => (None, Some(panic_message(payload))),
        };
        self.emit(
            json!({"event":"task_finished","task_id":id,"exit_code":i32::from(error.is_some()),
            "interrupted":stop_reason.is_some(),"stop_reason":stop_reason,"error":error}),
        );
    }

    fn combine(&self, wave: StudyCombineWave, control: &Control) {
        let id = wave.task_id;
        let result = catch_unwind(AssertUnwindSafe(|| {
            let store = FactorStore::with_config(&self.db, &self.sqlite);
            let mut session = self.engine.new_session().into();
            store.execute_study_combine_run(
                wave.run_id,
                &mut session,
                &self.models_dir,
                self.lgbm_library_path.as_deref(),
                Some(self.compute_threads),
                Some(&control.seed_stop),
            )
        }));
        let (stop_reason, error, kind) = match result {
            Ok(Ok(StudyCombineExecutionOutcome::Completed(detail))) => {
                self.emit(json!({"event":"study_combine_completed","task_id":id,"run":detail.run}));
                (None, None, None)
            }
            Ok(Ok(StudyCombineExecutionOutcome::Interrupted)) => {
                (Some(control.interruption_reason()), None, None)
            }
            Ok(Err(err)) => {
                let message = err.to_string();
                let kind = match err {
                    FactorStoreError::Conflict(_) | FactorStoreError::DuplicateName { .. } => {
                        "conflict"
                    }
                    FactorStoreError::NotFound(_) | FactorStoreError::StudyNotFound(_) => {
                        "not_found"
                    }
                    FactorStoreError::InvalidInput(_)
                    | FactorStoreError::Factor(_)
                    | FactorStoreError::StudyBoundaryViolation(_) => "invalid",
                    _ => combine_error_kind(&message),
                };
                (None, Some(message), Some(kind))
            }
            Err(payload) => {
                let message = panic_message(payload);
                let kind = combine_error_kind(&message);
                (None, Some(message), Some(kind))
            }
        };
        self.emit(json!({"event":"task_finished","task_id":id,"exit_code":i32::from(error.is_some()),
            "interrupted":stop_reason.is_some(),"stop_reason":stop_reason,"error":error,"error_kind":kind}));
    }

    fn evaluate_segment(&self, wave: StudySegmentLgbmEvalWave, control: &Control) {
        self.factor_task(wave.task_id, None, |store| {
            let mut session = self.engine.new_session().into();
            let evaluated_count = store.evaluate_accepted_lgbm_on_segment(
                wave.study_id,
                wave.segment_seq,
                &mut session,
                &self.models_dir,
                self.lgbm_library_path.as_deref(),
                Some(&control.seed_stop),
            )?;
            Ok(json!({"evaluated_count":evaluated_count}))
        });
    }

    fn execute(self: &Arc<Self>, wave: Wave, control: &Control) {
        let task_id = wave.task_id;
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            self.emit(json!({"event":"task_log","task_id":task_id,"line":format!("Starting mining job {}",wave.job_id)}));
            self.run(&wave, control)
        }));
        let (exit_code, stop_reason, error) = match outcome {
            Ok(Ok(reason)) => (0, Some(reason), None),
            Ok(Err(err)) => {
                let code = match err {
                    LlmError::Config(_) | LlmError::Quota(_) => 1,
                    LlmError::Eval(_) | LlmError::Factor(_) => 2,
                    _ => 3,
                };
                (code, None, Some(err.to_string()))
            }
            Err(payload) => (3, None, Some(panic_message(payload))),
        };
        let error = error.map(|text| {
            if wave.api_key.is_empty() {
                text
            } else {
                text.replace(&wave.api_key, "***")
            }
        });
        let interrupted = matches!(
            stop_reason.as_deref(),
            Some("stop_requested" | "drain_requested")
        );
        self.emit(json!({
            "event":"task_finished", "task_id":task_id, "exit_code":exit_code,
            "interrupted":interrupted, "stop_reason":stop_reason, "error":error
        }));
    }
}

fn combine_error_kind(message: &str) -> &'static str {
    if message.contains("insufficient history")
        || message.contains("invalid combination configuration")
        || message.contains("LightGBM")
    {
        "invalid"
    } else {
        "internal"
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    let detail = payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("unknown panic");
    format!("task panicked: {detail}")
}

enum Input {
    Command(Command),
    Done(u64),
    Eof,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    serve(Args::parse().config)
}
fn serve(path: PathBuf) -> Result<(), Box<dyn std::error::Error>> {
    let (file, location) = config::load(Some(path))?;
    let layout = config::resolve_layout(location, file.paths)?;
    let settings = file.storage;
    let config = file.worker;
    let eof_grace = file.scheduler.shutdown_grace_secs.unwrap_or(300);
    let threads = config
        .compute_threads
        .unwrap_or_else(default_compute_threads);
    let worker = Arc::new(Worker {
        engine: Arc::new(SharedDataEngine::with_field_cache_bytes(
            DataStore::new(layout.market_dir()),
            config.field_cache_mb.saturating_mul(1024 * 1024),
        )),
        pool: Arc::new(ComputePool::new(threads)),
        memory: MiningMemory::new(threads),
        panel_cache: Arc::new(DedupPanelCache::new(
            config.dedup_panel_cache_mb.saturating_mul(1024 * 1024),
        )),
        db: layout.db_path(),
        models_dir: layout.models_artifacts_dir(),
        lgbm_library_path: file.lightgbm.library_path,
        compute_threads: threads,
        sqlite: SqliteConfig::from(&settings),
        write_lock: Arc::default(),
        out: Mutex::new(BufWriter::new(io::stdout())),
    });
    let (tx, rx) = mpsc::channel();
    let input = tx.clone();
    let err_worker = worker.clone();
    thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            match parse_command(&line) {
                Ok(command) => {
                    if input.send(Input::Command(command)).is_err() {
                        return;
                    }
                }
                Err((task_id, err)) => {
                    eprintln!("invalid qworker command: {err}");
                    if let Some(id) = task_id {
                        err_worker.emit(json!({
                            "event": "task_finished",
                            "task_id": id,
                            "exit_code": 1,
                            "interrupted": false,
                            "error": format!("invalid qworker command: {err}"),
                            "error_kind": "invalid",
                        }));
                    }
                }
            }
        }
        let _ = input.send(Input::Eof);
    });
    worker.emit(json!({
        "event":"worker_ready", "pid":std::process::id(), "compute_threads":threads,
        "dedup_panel_cache_mb":config.dedup_panel_cache_mb,
        "field_cache_mb":config.field_cache_mb
    }));
    let mut active = HashMap::<u64, Arc<Control>>::new();
    let mut deadline: Option<Instant> = None;
    let mut next_sample = Instant::now();
    loop {
        if cfg!(target_os = "linux") && Instant::now() >= next_sample {
            worker
                .memory
                .refresh(&worker.engine, &worker.panel_cache, &worker.pool);
            next_sample = Instant::now() + Duration::from_secs(1);
        }
        if deadline.is_some_and(|end| active.is_empty() || Instant::now() >= end) {
            break;
        }
        let next = if cfg!(target_os = "linux") && !active.is_empty() {
            let until = deadline.map_or(next_sample, |end| end.min(next_sample));
            match rx.recv_timeout(until.saturating_duration_since(Instant::now())) {
                Ok(input) => Some(input),
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => None,
            }
        } else if let Some(end) = deadline {
            rx.recv_timeout(end.saturating_duration_since(Instant::now()))
                .ok()
        } else if active.is_empty() && config.idle_timeout_secs > 0 {
            rx.recv_timeout(Duration::from_secs(config.idle_timeout_secs))
                .ok()
        } else {
            rx.recv().ok()
        };
        match next {
            None => break,
            Some(Input::Done(id)) => {
                active.remove(&id);
            }
            Some(Input::Command(Command::CancelTask { task_id })) => {
                if let Some(control) = active.get(&task_id) {
                    control.cancel();
                }
            }
            Some(Input::Command(
                task @ (Command::StartMiningWave(Wave { task_id: id, .. })
                | Command::RunCuration(CurationWave { task_id: id, .. })
                | Command::RunStudyCombine(StudyCombineWave { task_id: id, .. })
                | Command::RunStudySegmentLgbmEval(StudySegmentLgbmEvalWave {
                    task_id: id,
                    ..
                })
                | Command::RunStudySeed(StudySeedWave { task_id: id, .. })),
            )) => {
                if active.contains_key(&id) {
                    continue;
                }
                if deadline.is_some() {
                    worker.emit(json!({"event":"task_finished","task_id":id,"exit_code":0,"interrupted":true,"stop_reason":"drain_requested","error":null}));
                    continue;
                }
                let control = Arc::new(Control::default());
                active.insert(id, control.clone());
                let worker = worker.clone();
                let tx = tx.clone();
                thread::spawn(move || {
                    match task {
                        Command::StartMiningWave(wave) => worker.execute(wave, &control),
                        Command::RunCuration(wave) => worker.curate(wave),
                        Command::RunStudySeed(wave) => worker.seed(wave, &control),
                        Command::RunStudyCombine(wave) => worker.combine(wave, &control),
                        Command::RunStudySegmentLgbmEval(wave) => {
                            worker.evaluate_segment(wave, &control)
                        }
                        _ => unreachable!(),
                    }
                    let _ = tx.send(Input::Done(id));
                });
            }
            Some(event @ (Input::Eof | Input::Command(Command::Drain { .. }))) => {
                let secs = match event {
                    Input::Command(Command::Drain { grace_secs }) => grace_secs,
                    _ => eof_grace,
                };
                deadline.get_or_insert_with(|| {
                    Instant::now() + Duration::from_secs(secs.min(u32::MAX.into()))
                });
                for task in active.values() {
                    task.drain.store(true, Ordering::Relaxed);
                    task.seed_stop.store(true, Ordering::Release);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[cfg(test)]
#[tokio::test]
async fn worker_panic_isolation() {
    use common::{Server, Worker, respond};
    const CHILD: &str = "QWORKER_TEST_CHILD_CONFIG";
    if let Some(path) = std::env::var_os(CHILD) {
        serve(path.into()).unwrap();
        return;
    }
    let server = Server::new(0).await;
    common::seed_study(
        &FactorStore::new(server.dir.path().join("home/db/qsuite.db")),
        "default",
    );
    let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([
            "--exact",
            "worker_panic_isolation",
            "--nocapture",
            "--format",
            "terse",
        ])
        .env(CHILD, &server.path);
    let mut child = Worker::launch(command).await;
    let mut wave = server.wave(1);
    wave["mine_config"] = json!(common::CONFIG.replace("max_rounds = 2", "max_rounds = 1"));
    child.send(wave).await;
    assert_eq!(child.event().await["task_id"], 1);
    let (request, _) = server.request().await;
    child.send(server.wave(0)).await;
    let failed = child.event().await;
    assert_eq!(failed["task_id"], 0);
    assert_eq!(failed["exit_code"], 3);
    assert_eq!(failed["error"], "task panicked: injected factor panic");
    respond(request, &["to_raw_number(volume)"]).await;
    assert_eq!(child.event().await["progress"]["round_no"], 1);
    let event = child.event().await;
    assert_eq!(event["task_id"], 1);
    assert_eq!(event["exit_code"], 0);
    child.exit().await;
    assert!(server.dir.path().join("home/db/qsuite.db").exists());
}
