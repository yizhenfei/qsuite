use crate::{Failure, report};
use clap::Args;
use qsuite_factor_store::FactorStore;
use qsuite_llm::{
    LlmError, MineConfig, MineOrchestrator, OpenAiCompatClient, RoundSummary, RoundTiming,
};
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

#[rustfmt::skip]
fn timing_breakdown(t: RoundTiming) -> String {
    format!("llm={} repair={}[{}] ctx={} eval={} dedup={}",
        fmt_sec(t.llm_ms), fmt_sec(t.repair_ms), t.repairs,
        fmt_sec(t.ctx_ms), fmt_sec(t.eval_ms), fmt_sec(t.dedup_ms))
}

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
    let mut on_round = |round: &RoundSummary| {
        let _ = writeln!(
            err,
            "round {}: {} generated, {} accepted | tokens in={} (cached={}) out={} total={} | time {} ({})",
            round.round_no,
            round.generated,
            round.accepted,
            round.usage.prompt_tokens,
            round.usage.cached_tokens,
            round.usage.completion_tokens,
            round.usage.total(),
            fmt_sec(round.timing.total_ms),
            timing_breakdown(round.timing)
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
        writeln!(
            out,
            "RUN ID\tSTATUS\tROUNDS\tGENERATED\tACCEPTED\tIN\tCACHED\tOUT\tTOTAL\tTIME\tSTOP REASON"
        )?;
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            summary.run_id,
            summary.status,
            summary.rounds_completed,
            summary.total_generated,
            summary.total_accepted,
            summary.usage.prompt_tokens,
            summary.usage.cached_tokens,
            summary.usage.completion_tokens,
            summary.usage.total(),
            fmt_sec(summary.timing.total_ms),
            summary.stop_reason
        )?;
        let breakdown = timing_breakdown(summary.timing);
        writeln!(err, "timing breakdown: {breakdown}")?;
    }
    Ok(())
}
