use crate::{
    Failure,
    report::{self, Align},
};
use clap::Args;
use qsuite_factor_store::FactorStore;
use qsuite_llm::{LlmError, MineConfig, MineOrchestrator, OpenAiCompatClient, RoundSummary};
use qsuite_store::DataStore;
use serde_json::json;
use std::{
    fs,
    io::Write,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};

#[derive(Args)]
#[command(about = "Mine factors with a configured language model")]
pub(super) struct MineArgs {
    #[arg(long, value_name = "PATH")]
    config: PathBuf,
    #[arg(
        long,
        help = "Print the sanitized prompts without contacting the model"
    )]
    dry_run: bool,
    #[arg(long)]
    max_rounds: Option<usize>,
    #[arg(long)]
    max_accepted: Option<usize>,
    #[arg(long, value_name = "RUN_ID")]
    resume: Option<i64>,
    #[arg(long)]
    json: bool,
}

impl From<LlmError> for Failure {
    fn from(error: LlmError) -> Self {
        let code = match error {
            LlmError::Config(_) | LlmError::Parse(_) => 1,
            LlmError::Factor(_) | LlmError::Eval(_) => 2,
            LlmError::Store(_) | LlmError::Http(_) | LlmError::Io(_) => 3,
        };
        Self(code, error.to_string())
    }
}

fn fmt_sec(ms: u64) -> String {
    format!("{}.{}s", ms / 1000, (ms % 1000) / 100)
}

const ROUND_HEADER: &str = "ROUND | GEN | ACC | REP |     IN | CACHED |    OUT |  TOTAL |   TIME |   LLM | REPAIR |   CTX |  EVAL | DEDUP\n\
------+-----+-----+-----+--------+--------+--------+--------+--------+-------+--------+-------+-------+------";

pub(super) fn run(
    args: MineArgs,
    data_store: &DataStore,
    factor_store: &FactorStore,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> Result<(), Failure> {
    let raw = fs::read_to_string(&args.config)
        .map_err(|error| Failure(3, format!("{}: {error}", args.config.display())))?;
    let mut config = MineConfig::parse_toml(&raw)?;
    if let Some(max_rounds) = args.max_rounds {
        config.budget.max_rounds = max_rounds;
    }
    if let Some(max_accepted) = args.max_accepted {
        config.budget.max_accepted = max_accepted;
    }
    config.validate()?;

    let llm_cfg = config.llm.clone();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let orchestrator = MineOrchestrator::new(data_store, factor_store, config, raw, stop_flag);
    if args.dry_run {
        let prompt = orchestrator.build_dry_run_prompt()?;
        if args.json {
            report::json(out, &json!({"system": prompt.system, "user": prompt.user}))?;
        } else {
            writeln!(
                out,
                "=== SYSTEM PROMPT ===\n{}\n\n=== USER PROMPT ===\n{}",
                prompt.system, prompt.user
            )?;
        }
        return Ok(());
    }

    let client = OpenAiCompatClient::from_config(llm_cfg)?;
    let mut header_printed = false;
    let mut on_round = |round: &RoundSummary| {
        if !header_printed {
            let _ = writeln!(err, "{ROUND_HEADER}");
            header_printed = true;
        }
        let t = round.timing;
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
    let summary = orchestrator.run(&client, args.resume, Some(&mut on_round))?;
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
        let t = summary.timing;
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
