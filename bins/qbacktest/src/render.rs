use std::io::{self, Write};

use qsuite_backtest::{
    BacktestResult,
    report::{render_text_report, report_summary},
};
use qsuite_backtest_store::{BacktestRunSummary, StoredBacktestRun};
use qsuite_plugin_loader::PluginInspection;
use serde::Serialize;
use serde_json::json;

use crate::cli::Format;

fn write_json(out: &mut impl Write, data: &(impl Serialize + ?Sized)) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, data)?;
    writeln!(out)
}

fn optional(value: Option<&str>) -> &str {
    value.unwrap_or("—")
}

pub(crate) fn inspection(
    out: &mut impl Write,
    format: Format,
    plugin: &PluginInspection,
) -> io::Result<()> {
    let meta = &plugin.metadata;
    match format {
        Format::Json => write_json(
            out,
            &json!({
                "path": plugin.path.to_string_lossy(),
                "sha256": plugin.sha256,
                "abi_version": plugin.abi_version,
                "layout_hash": plugin.layout_hash,
                "metadata": {
                    "name": meta.name,
                    "version": meta.version,
                    "description": meta.description,
                },
            }),
        ),
        Format::Text => writeln!(
            out,
            "{} v{}\n{}\nPath         {}\nABI version  {}\nLayout hash  {:#018x}\nSHA-256      {}",
            meta.name,
            meta.version,
            meta.description,
            plugin.path.display(),
            plugin.abi_version,
            plugin.layout_hash,
            plugin.sha256,
        ),
    }
}

pub(crate) fn result(
    out: &mut impl Write,
    format: Format,
    result: &BacktestResult,
    sha: &str,
    saved: Option<&BacktestRunSummary>,
) -> io::Result<()> {
    match format {
        Format::Json => {
            let mut summary = report_summary(result);
            summary["plugin_sha256"] = json!(sha);
            if let Some(run) = saved {
                summary["saved_run"] = json!({ "id": run.id, "name": run.name });
            }
            write_json(out, &summary)
        }
        Format::Text => {
            write!(out, "{}", render_text_report(result))?;
            if let Some(run) = saved {
                writeln!(out, "\nSaved run {}", run.id)?;
            }
            Ok(())
        }
    }
}

pub(crate) fn list(
    out: &mut impl Write,
    format: Format,
    runs: &[BacktestRunSummary],
) -> io::Result<()> {
    match format {
        Format::Json => write_json(out, runs),
        Format::Text => {
            writeln!(
                out,
                "ID\tNAME\tSTRATEGY\tSTART\tEND\tFINAL EQUITY\tTOTAL RETURN"
            )?;
            for run in runs {
                writeln!(
                    out,
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    run.id,
                    optional(run.name.as_deref()),
                    run.strategy_name,
                    run.start_date,
                    run.end_date,
                    run.final_equity,
                    metric(run.metrics.total_return),
                )?;
            }
            Ok(())
        }
    }
}

pub(crate) fn show(
    out: &mut impl Write,
    format: Format,
    run: &StoredBacktestRun,
) -> io::Result<()> {
    let s = &run.summary;
    match format {
        Format::Json => write_json(out, run),
        Format::Text => {
            writeln!(
                out,
                "Run {}  {}\n{} v{}\n{}\nTrading range  {} to {}\nData through   {}\nBenchmark      {}\nSHA-256        {}\nCreated at     {}",
                s.id,
                optional(s.name.as_deref()),
                s.strategy_name,
                s.strategy_version,
                s.strategy_description,
                s.start_date,
                s.end_date,
                s.data_latest_date,
                optional(s.benchmark.as_deref()),
                s.plugin_sha256,
                s.created_at,
            )?;
            for (key, value) in &s.params {
                writeln!(out, "Parameter      {key} = {value}")?;
            }
            writeln!(
                out,
                "Initial cash   {}\nFinal equity   {}\nTotal return   {}\nMax drawdown   {}\nEquity rows    {}\nTrades         {}",
                s.initial_cash,
                s.final_equity,
                metric(s.metrics.total_return),
                metric(Some(s.metrics.max_drawdown)),
                run.equity_curve.len(),
                run.trades.len(),
            )
        }
    }
}

pub(crate) fn compare(
    out: &mut impl Write,
    format: Format,
    runs: &[BacktestRunSummary; 2],
) -> io::Result<()> {
    let [a, b] = runs;
    match format {
        Format::Json => write_json(out, &json!({ "run_a": a, "run_b": b })),
        Format::Text => {
            writeln!(
                out,
                "{:<21} {:>18} {:>18}",
                "Metric",
                format!("Run {}", a.id),
                format!("Run {}", b.id)
            )?;
            for (label, va, vb) in [
                (
                    "Name",
                    optional(a.name.as_deref()).into(),
                    optional(b.name.as_deref()).into(),
                ),
                ("Strategy", a.strategy_name.clone(), b.strategy_name.clone()),
                ("Start", a.start_date.clone(), b.start_date.clone()),
                ("End", a.end_date.clone(), b.end_date.clone()),
                (
                    "Benchmark",
                    optional(a.benchmark.as_deref()).into(),
                    optional(b.benchmark.as_deref()).into(),
                ),
                (
                    "Initial cash",
                    a.initial_cash.clone(),
                    b.initial_cash.clone(),
                ),
                (
                    "Final equity",
                    a.final_equity.clone(),
                    b.final_equity.clone(),
                ),
                (
                    "Total return",
                    metric(a.metrics.total_return),
                    metric(b.metrics.total_return),
                ),
                (
                    "Annualized return",
                    metric(a.metrics.annualized_return),
                    metric(b.metrics.annualized_return),
                ),
                (
                    "Max drawdown",
                    metric(Some(a.metrics.max_drawdown)),
                    metric(Some(b.metrics.max_drawdown)),
                ),
                (
                    "Sharpe ratio",
                    metric(a.metrics.sharpe_ratio),
                    metric(b.metrics.sharpe_ratio),
                ),
                (
                    "Trades",
                    a.metrics.total_fills.to_string(),
                    b.metrics.total_fills.to_string(),
                ),
            ] {
                writeln!(out, "{label:<21} {va:>18} {vb:>18}")?;
            }
            Ok(())
        }
    }
}

fn metric(value: Option<f64>) -> String {
    value.map_or_else(|| "—".into(), |value| format!("{value:.6}"))
}
