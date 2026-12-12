use crate::{
    Failure,
    report::{self, Align},
};
use clap::Args;
use qsuite_data_engine::DataEngine;
use qsuite_factor_store::FactorStore;
use qsuite_llm::{LlmError, MineConfig, MineOrchestrator, OpenAiCompatClient, RoundSummary};
use qsuite_storage::config::FactorConfig;
use serde_json::json;
use std::{
    cell::{Cell, RefCell},
    fs,
    io::Write,
    num::NonZeroUsize,
    path::PathBuf,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
};

#[derive(Args)]
#[command(about = "Mine factors with a configured language model")]
pub(super) struct MineArgs {
    #[arg(long, value_name = "PATH")]
    mine_config: PathBuf,
    #[arg(
        long,
        help = "Print the sanitized prompts without contacting the model"
    )]
    dry_run: bool,
    #[arg(long)]
    max_rounds: Option<usize>,
    #[arg(long, value_name = "N")]
    eval_concurrency: Option<NonZeroUsize>,
    #[arg(long, value_name = "RUN_ID")]
    resume: Option<i64>,
    #[arg(long)]
    json: bool,
    #[arg(long, value_name = "KEY")]
    api_key: Option<String>,
    #[arg(long, value_name = "MODEL")]
    model: Option<String>,
    #[arg(long, value_name = "URL")]
    endpoint: Option<String>,
    #[arg(long)]
    no_temperature: bool,
    #[arg(long)]
    no_json_object: bool,
    #[arg(long, value_name = "LEVEL")]
    reasoning_effort: Option<String>,
    #[arg(long)]
    progress_json: bool,
}

impl From<LlmError> for Failure {
    fn from(error: LlmError) -> Self {
        let code = match error {
            LlmError::Config(_) => 1,
            LlmError::Factor(_) | LlmError::Eval(_) => 2,
            LlmError::Parse(_) | LlmError::Store(_) | LlmError::Http(_) | LlmError::Io(_) => 3,
        };
        Self(code, error.to_string())
    }
}

fn fmt_sec(ms: u64) -> String {
    format!("{}.{}s", ms / 1000, (ms % 1000) / 100)
}

const ROUND_HEADER: &str = "ROUND | GEN | ACC | REP |     IN | CACHED |    OUT |  TOTAL |   TIME |   LLM | REPAIR |   CTX |  EVAL | DEDUP\n\
------+-----+-----+-----+--------+--------+--------+--------+--------+-------+--------+-------+-------+------";

fn bind_stop_signals(flag: &Arc<AtomicBool>) -> Result<(), Failure> {
    static FLAGS: Mutex<Vec<Weak<AtomicBool>>> = Mutex::new(Vec::new());
    static HANDLER: OnceLock<Result<(), String>> = OnceLock::new();
    let mut flags = FLAGS.lock().expect("stop flags");
    HANDLER
        .get_or_init(|| {
            ctrlc::set_handler(|| {
                FLAGS.lock().expect("stop flags").retain(|entry| {
                    if let Some(flag) = entry.upgrade() {
                        flag.store(true, Ordering::Relaxed);
                        true
                    } else {
                        false
                    }
                });
            })
            .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| Failure(3, error.clone()))?;
    flags.retain(|entry| entry.strong_count() > 0);
    flags.push(Arc::downgrade(flag));
    Ok(())
}

#[cfg(unix)]
struct DrainGuard(signal_hook::SigId);

#[cfg(unix)]
impl Drop for DrainGuard {
    fn drop(&mut self) {
        signal_hook::low_level::unregister(self.0);
    }
}

#[cfg(unix)]
fn bind_drain_signal(flag: &Arc<AtomicBool>) -> Result<DrainGuard, Failure> {
    signal_hook::flag::register(signal_hook::consts::SIGUSR1, Arc::clone(flag))
        .map(DrainGuard)
        .map_err(|error| Failure(3, error.to_string()))
}

#[cfg(not(unix))]
fn bind_drain_signal(_flag: &Arc<AtomicBool>) -> Result<(), Failure> {
    Ok(())
}

pub(super) fn run(
    args: MineArgs,
    data_store: DataEngine,
    factor_store: &FactorStore,
    factor_config: FactorConfig,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let raw = fs::read_to_string(&args.mine_config)
        .map_err(|error| Failure(1, format!("{}: {error}", args.mine_config.display())))?;
    let mut config = MineConfig::deserialize_toml(&raw)?;
    if let Some(model) = args.model {
        config.llm.model = model;
    }
    if let Some(endpoint) = args.endpoint {
        config.llm.endpoint = endpoint;
    }
    if args.no_temperature {
        config.llm.temperature = None;
    }
    if args.no_json_object {
        config.llm.supports_json_object = false;
    }
    if let Some(effort) = args.reasoning_effort {
        config.llm.reasoning_effort = Some(effort);
    }
    if args.api_key.is_some() {
        config.llm.api_key = Some(
            args.api_key
                .filter(|key| !key.trim().is_empty())
                .ok_or_else(|| Failure(1, "API key is empty".into()))?,
        );
    }
    if let Some(max_rounds) = args.max_rounds {
        config.budget.max_rounds = max_rounds;
    }
    config.validate()?;

    let llm_cfg = config.llm.clone();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let drain_flag = Arc::new(AtomicBool::new(false));
    let mut orchestrator =
        MineOrchestrator::new(data_store, factor_store, config, raw, stop_flag.clone())
            .with_drain_flag(drain_flag.clone());
    if let Some(n) = args
        .eval_concurrency
        .map(NonZeroUsize::get)
        .or(factor_config.max_eval_concurrency)
    {
        orchestrator = orchestrator.with_max_eval_concurrency(n);
    }
    if args.dry_run {
        let (system, user) = orchestrator.build_dry_run_prompt()?;
        if args.json {
            report::json(out, &json!({"system": system, "user": user}))?;
        } else {
            writeln!(
                out,
                "=== SYSTEM PROMPT ===\n{}\n\n=== USER PROMPT ===\n{}",
                system, user
            )?;
        }
        return Ok(());
    }

    let model = llm_cfg.model.clone();
    let client = OpenAiCompatClient::from_config(llm_cfg)?;
    bind_stop_signals(&stop_flag)?;
    let _drain_sig = bind_drain_signal(&drain_flag)?;
    let err = RefCell::new(&mut *err);
    let run_id = Cell::new(0);
    let mut on_start = |id: i64| {
        run_id.set(id);
        let _ = writeln!(
            err.borrow_mut(),
            "{}",
            json!({
                "event": "run_started",
                "run_id": id,
                "model": model,
                "timestamp": chrono::Utc::now().to_rfc3339(),
            })
        );
    };
    let mut header_printed = false;
    let mut on_round = |round: &RoundSummary| {
        let mut err = err.borrow_mut();
        if args.progress_json {
            let _ = writeln!(
                err,
                "{}",
                json!({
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
                })
            );
            return;
        }
        if !header_printed {
            let _ = writeln!(err, "{ROUND_HEADER}");
            header_printed = true;
        }
        let t = &round.timing;
        let _ = writeln!(
            err,
            "{:>5} | {:>3} | {:>3} | {:>3} | {:>6} | {:>6} | {:>6} | {:>6} | {:>6} | {:>5} | {:>6} | {:>5} | {:>5} | {:>5}",
            round.round_no,
            round.generated,
            round.accepted,
            t.repairs,
            round.usage.prompt_tokens,
            round.usage.cached_tokens,
            round.usage.completion_tokens,
            round.usage.total(),
            fmt_sec(t.total_ms),
            fmt_sec(t.llm_ms),
            fmt_sec(t.repair_ms),
            fmt_sec(t.ctx_ms),
            fmt_sec(t.eval_ms),
            fmt_sec(t.dedup_ms),
        );
    };
    let summary = orchestrator.run_with_hooks(
        &client,
        args.resume,
        args.progress_json
            .then_some(&mut on_start as &mut dyn FnMut(i64)),
        Some(&mut on_round),
    )?;
    let err = err.into_inner();
    if args.json {
        report::json(
            out,
            &json!({
                "run_id": summary.run_id,
                "status": summary.status,
                "rounds_completed": summary.rounds_completed,
                "total_generated": summary.total_generated,
                "total_accepted": summary.total_accepted,
                "usage": summary.usage,
                "timing": summary.timing,
                "stop_reason": summary.stop_reason,
            }),
        )?;
    } else {
        let t = &summary.timing;
        if header_printed {
            let _ = writeln!(err);
        }
        report::write_table(
            out,
            &[
                ("RUN ID", Align::Right),
                ("STATUS", Align::Left),
                ("ROUNDS", Align::Right),
                ("GEN", Align::Right),
                ("ACC", Align::Right),
                ("REP", Align::Right),
                ("IN", Align::Right),
                ("CACHED", Align::Right),
                ("OUT", Align::Right),
                ("TOTAL", Align::Right),
                ("TIME", Align::Right),
                ("LLM", Align::Right),
                ("REPAIR", Align::Right),
                ("CTX", Align::Right),
                ("EVAL", Align::Right),
                ("DEDUP", Align::Right),
                ("STOP REASON", Align::Left),
            ],
            &[vec![
                summary.run_id.to_string(),
                summary.status.to_string(),
                summary.rounds_completed.to_string(),
                summary.total_generated.to_string(),
                summary.total_accepted.to_string(),
                t.repairs.to_string(),
                summary.usage.prompt_tokens.to_string(),
                summary.usage.cached_tokens.to_string(),
                summary.usage.completion_tokens.to_string(),
                summary.usage.total().to_string(),
                fmt_sec(t.total_ms),
                fmt_sec(t.llm_ms),
                fmt_sec(t.repair_ms),
                fmt_sec(t.ctx_ms),
                fmt_sec(t.eval_ms),
                fmt_sec(t.dedup_ms),
                summary.stop_reason,
            ]],
        )?;
    }
    Ok(())
}
