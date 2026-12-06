use qsuite_eval::{FactorEvalReport, PortfolioMetrics};
use qsuite_factor::{FactorSpec, ParamValue};
use qsuite_factor_store::{FactorDetail, FactorEvalSummary, FactorListItem, FactorRecord};
use std::{
    fs,
    io::{self, BufWriter, Write},
    path::PathBuf,
};

pub fn json(out: &mut dyn Write, v: &impl serde::Serialize) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, v)?;
    writeln!(out)
}
fn number(v: Option<f64>) -> String {
    v.map_or_else(|| "N/A".into(), |x| format!("{x:.4}"))
}
fn export(path: PathBuf, write: impl FnOnce(&mut dyn Write) -> io::Result<()>) -> io::Result<()> {
    let save = || {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let mut out = BufWriter::new(fs::File::create(&path)?);
        write(&mut out)?;
        out.flush()
    };
    save().map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", path.display())))
}
pub fn exports(
    r: &FactorEvalReport,
    report: Option<PathBuf>,
    daily: Option<PathBuf>,
    ic: Option<PathBuf>,
) -> io::Result<()> {
    if let Some(path) = report {
        export(path, |out| json(out, r))?;
    }
    if let Some(path) = daily {
        export(path, |out| {
            writeln!(
                out,
                "date,excess_pnl,cum_excess_pnl,raw_pnl,one_sided_turnover,long_count,pool_count"
            )?;
            for d in &r.daily {
                writeln!(
                    out,
                    "{},{},{},{},{},{},{}",
                    d.date,
                    d.excess_pnl,
                    d.cum_excess_pnl,
                    d.raw_pnl,
                    d.one_sided_turnover,
                    d.long_count,
                    d.pool_count
                )?;
            }
            Ok(())
        })?;
    }
    if let Some(path) = ic {
        export(path, |out| {
            writeln!(out, "obs_date,sample_count,ic,rank_ic")?;
            for d in &r.ic_series {
                writeln!(
                    out,
                    "{},{},{},{}",
                    d.obs_date, d.sample_count, d.ic, d.rank_ic
                )?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn performance(
    out: &mut dyn Write,
    period: &str,
    days: usize,
    m: &PortfolioMetrics,
) -> io::Result<()> {
    writeln!(
        out,
        "{period} | {days} | {:.2}/{:.2} | {:.2} | {:.4} | {} | {}/{} | {:.4} | {} | {}",
        m.avg_long_count,
        m.avg_pool_count,
        m.excess_pnl,
        m.ann_excess_return,
        number(m.ir),
        number(m.one_sided_turnover),
        number(m.two_sided_turnover),
        m.max_drawdown,
        number(m.margin_bps),
        number(m.fitness)
    )
}
pub fn evaluation(
    out: &mut dyn Write,
    r: &FactorEvalReport,
    label: &str,
    spec: &FactorSpec,
) -> io::Result<()> {
    let c = &r.config;
    writeln!(
        out,
        "[1] Simulation Config\nfactor: {label} ({})\neffective params:",
        &r.expr_hash[..16]
    )?;
    for (k, v) in &spec.effective_params {
        let value = match v {
            ParamValue::Int(v) => v.to_string(),
            ParamValue::Float(v) => v.as_f64().to_string(),
        };
        writeln!(out, "  {k}={value}")?;
    }
    writeln!(
        out,
        "period: {}..{}\ntrading_days: {}\nwarmup_days: {}\nuniverse: {}\nexec_price: {}\nneutralize: {}\ntruncation: {}\ndecay: {}\nbooksize: {}",
        c.start_date,
        c.end_date,
        c.trading_days,
        c.warmup_days,
        c.universe,
        c.exec_price,
        c.neutralize,
        c.truncation,
        c.decay,
        c.booksize
    )?;
    writeln!(
        out,
        "[2] IC & Rank IC Summary\nic_horizon: {}\nSeries | periods | mean | std | ir | annualized_ir | t_stat | win_rate",
        c.ic_horizon
    )?;
    for (name, s) in [("IC", &r.ic), ("Rank IC", &r.rank_ic)] {
        writeln!(
            out,
            "{name} | {} | {} | {} | {} | {} | {} | {}",
            s.periods,
            number(s.mean),
            number(s.std),
            number(s.ir),
            number(s.annualized_ir),
            number(s.t_stat),
            number(s.win_rate)
        )?;
    }
    let m = &r.portfolio;
    writeln!(
        out,
        "[3] Long-Only Excess Performance & Yearly Breakdown\nann_raw_return: {:.4}\nann_excess_vol: {}\nmax_dd_days: {}\ncalmar: {}\nwin_days_ratio: {:.4}\ntotal_excess_return: {:.4}",
        m.ann_raw_return,
        number(m.ann_excess_vol),
        m.max_dd_days,
        number(m.calmar),
        m.win_days_ratio,
        m.total_excess_return
    )?;
    writeln!(
        out,
        "Year | Days | Long/Pool | Excess PnL | Returns | Sharpe(IR) | Turnover(1S/2S) | Drawdown | Margin(bps) | Fitness"
    )?;
    performance(out, "All", c.trading_days, m)?;
    for y in &r.yearly_breakdown {
        performance(out, &y.year.to_string(), y.trading_days, &y.metrics)?;
    }
    if let Some(q) = &r.quantiles {
        writeln!(
            out,
            "[4] Quantile Monotonicity (Q1-Q5)\nQuantile | ann_excess_return | ir"
        )?;
        for b in &q.buckets {
            writeln!(
                out,
                "{} | {:.4} | {}",
                b.label,
                b.ann_excess_return,
                number(b.ir)
            )?;
        }
        writeln!(
            out,
            "top_bottom_spread_ann: {:.4}\nmonotonicity_corr: {}",
            q.top_bottom_spread_ann,
            number(q.monotonicity_corr)
        )?;
    }
    let s = &r.constraints;
    writeln!(
        out,
        "[5] Execution Constraints\nlimit_up_blocked_count: {}\nlimit_up_blocked_ratio: {:.4}\nlimit_down_blocked_count: {}\nsuspended_blocked_count: {}",
        s.limit_up_blocked_count,
        s.limit_up_blocked_ratio,
        s.limit_down_blocked_count,
        s.suspended_blocked_count
    )
}

pub fn record(out: &mut dyn Write, f: &FactorRecord) -> io::Result<()> {
    writeln!(
        out,
        "#{} {} | {} | expr_hash: {}",
        f.id,
        f.name.as_deref().unwrap_or("-"),
        f.status,
        f.expr_hash
    )
}
const METRICS: &str = "Universe | Period | RankIC | ICIR(Ann) | Returns | Sharpe(IR) | Turnover | Drawdown | Margin | Fitness";
fn scores(out: &mut dyn Write, e: Option<&FactorEvalSummary>) -> io::Result<()> {
    if let Some(e) = e {
        writeln!(
            out,
            "{} | {}..{} | {} | {} | {:.4} | {} | {} | {:.4} | {} | {}",
            e.universe,
            e.start_date,
            e.end_date,
            number(e.rank_ic_mean),
            number(e.rank_ic_ann_ir),
            e.ann_excess_return,
            number(e.ir),
            number(e.one_sided_turnover),
            e.max_drawdown,
            number(e.margin_bps),
            number(e.fitness)
        )
    } else {
        writeln!(out, "- | - | N/A | N/A | N/A | N/A | N/A | N/A | N/A | N/A")
    }
}
pub fn list(out: &mut dyn Write, items: &[FactorListItem]) -> io::Result<()> {
    writeln!(out, "ID | Name | Status | Parents | {METRICS}")?;
    for item in items {
        let f = &item.factor;
        write!(
            out,
            "{} | {} | {} | {:?} | ",
            f.id,
            f.name.as_deref().unwrap_or("-"),
            f.status,
            f.parent_ids
        )?;
        scores(out, item.eval.as_ref())?;
    }
    Ok(())
}
pub fn detail(out: &mut dyn Write, d: &FactorDetail) -> io::Result<()> {
    let f = &d.factor;
    record(out, f)?;
    writeln!(
        out,
        "source: {}\ncreated_at: {}\nupdated_at: {}\nstatus_note: {}\ndescription: {}\nexpr_toml:\n{}",
        f.source,
        f.created_at,
        f.updated_at,
        f.status_note.as_deref().unwrap_or("-"),
        f.description.as_deref().unwrap_or("-"),
        f.expr_toml
    )?;
    for (label, rows) in [("Parents", &d.parents), ("Children", &d.children)] {
        writeln!(out, "{label}\nID | Name | Status | IR | Fitness")?;
        for f in rows {
            writeln!(
                out,
                "{} | {} | {} | {} | {}",
                f.id,
                f.name.as_deref().unwrap_or("-"),
                f.status,
                number(f.ir),
                number(f.fitness)
            )?;
        }
    }
    writeln!(
        out,
        "Evaluations\nData date | Min list days | Neutralize | Exec price | Truncation | Decay | Booksize | IC horizon | Overrides | {METRICS}"
    )?;
    for e in &d.evals {
        write!(
            out,
            "{} | {} | {} | {} | {} | {} | {} | {} | {} | ",
            e.data_latest_date,
            e.min_list_days,
            e.neutralize,
            e.exec_price,
            e.truncation,
            e.decay,
            e.booksize,
            e.ic_horizon,
            e.param_overrides_json
        )?;
        scores(out, Some(e))?;
    }
    Ok(())
}
