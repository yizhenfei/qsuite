use super::{Failure, report};
use clap::{Args, Subcommand, ValueEnum};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataEngine;
use qsuite_factor_store::*;
use qsuite_research::FactorResearchExt;
use qsuite_store::DataStore;
use report::Align::{Left, Right};
use std::io::{self, Write};

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub(super) struct CurateArgs {
    #[command(subcommand)]
    command: Option<Command>,
    #[arg(long)]
    full: bool,
    #[arg(long, value_name = "YYYY-MM-DD")]
    anchor_start: Option<TradeDate>,
    #[arg(long, value_name = "YYYY-MM-DD")]
    anchor_end: Option<TradeDate>,
    #[arg(long, value_name = "YYYY-MM-DD")]
    etf_anchor_start: Option<TradeDate>,
    #[arg(long, value_name = "YYYY-MM-DD")]
    etf_anchor_end: Option<TradeDate>,
    #[arg(long)]
    dry_run: bool,
    #[arg(long)]
    json: bool,
}

#[derive(Subcommand)]
enum Command {
    Stats {
        #[arg(long)]
        json: bool,
    },
    Inspect {
        factor: String,
        #[arg(long)]
        json: bool,
    },
    Override {
        factor: String,
        action: Action,
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Action {
    Keep,
    Skip,
    Clear,
}

fn summary(out: &mut dyn Write, record: &FactorCurationRecord) -> io::Result<()> {
    report::write_table(
        out,
        &[
            ("ID", Right),
            ("Verdict", Left),
            ("Override", Left),
            ("Scope", Left),
            ("Canonical", Right),
            ("Folded", Right),
        ],
        &[vec![
            record.factor_id.to_string(),
            record.verdict.to_string(),
            record
                .manual_override
                .map_or_else(|| "-".into(), |v| v.to_string()),
            record.asset_scope.to_string(),
            record
                .canonical_factor_id
                .map_or_else(|| "-".into(), |v| v.to_string()),
            record.folded_dup_count.to_string(),
        ]],
    )
}

pub(super) fn execute(
    args: CurateArgs,
    store: &FactorStore,
    market: impl FnOnce() -> DataStore,
    compute_threads: Option<usize>,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    match args.command {
        Some(Command::Stats { json }) => {
            let stats = store.curation_stats()?;
            if json {
                report::json(out, &stats)?;
            } else {
                report::write_table(
                    out,
                    &[
                        ("Total", Right),
                        ("Curated", Right),
                        ("Pending", Right),
                        ("Kept", Right),
                        ("Duplicates", Right),
                        ("Low quality", Right),
                    ],
                    &[vec![
                        stats.total_expr_factors.to_string(),
                        stats.curated_factors.to_string(),
                        stats.pending_factors.to_string(),
                        stats.kept_count.to_string(),
                        stats.dup_count.to_string(),
                        stats.low_quality_count.to_string(),
                    ]],
                )?;
            }
        }
        Some(Command::Inspect { factor, json }) => {
            let detail = store.get_factor_curation_detail(&factor)?;
            if json {
                report::json(out, &detail)?;
            } else {
                summary(out, &detail.curation)?;
                if let Some(expr) = detail.canonical_expr_toml {
                    writeln!(out, "{expr}")?;
                }
                for v in detail.folded_variants {
                    writeln!(
                        out,
                        "#{} {}  {}",
                        v.factor_id,
                        v.name.as_deref().unwrap_or("-"),
                        v.verdict
                    )?;
                }
            }
        }
        Some(Command::Override {
            factor,
            action,
            json,
        }) => {
            let value = match action {
                Action::Keep => Some(CurationOverride::ForceKeep),
                Action::Skip => Some(CurationOverride::ForceSkip),
                Action::Clear => None,
            };
            let record = store.set_curation_override(&factor, value)?;
            if json {
                report::json(out, &record)?;
            } else {
                summary(out, &record)?;
            }
        }
        None => {
            let options = CurateOptions {
                mode: if args.full {
                    CurationRunMode::FullRebuild
                } else {
                    CurationRunMode::Incremental
                },
                stock_anchor_start: args.anchor_start,
                stock_anchor_end: args.anchor_end,
                etf_anchor_start: args.etf_anchor_start,
                etf_anchor_end: args.etf_anchor_end,
                dry_run: args.dry_run,
                compute_threads,
                ..Default::default()
            };
            let run = store.curate_factors(&mut DataEngine::new(market()), None, &options)?;
            if args.json {
                report::json(out, &run)?;
            } else {
                report::write_table(
                    out,
                    &[
                        ("Run", Left),
                        ("Mode", Left),
                        ("Scanned", Right),
                        ("Kept", Right),
                        ("Duplicates", Right),
                        ("Low quality", Right),
                        ("ms", Right),
                    ],
                    &[vec![
                        if args.dry_run {
                            "dry run".into()
                        } else {
                            run.id.to_string()
                        },
                        run.mode.to_string(),
                        run.scanned_count.to_string(),
                        run.kept_count.to_string(),
                        run.dup_count.to_string(),
                        run.low_quality_count.to_string(),
                        run.elapsed_ms.to_string(),
                    ]],
                )?;
            }
        }
    }
    Ok(())
}
