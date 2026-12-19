use qsuite_eval::{
    ContextLoadTiming, EvalSummaryConfig, EvalTiming, FactorEvalReport, FactorEvalRunTiming,
    PortfolioMetrics,
};
use qsuite_factor::{FactorSpec, ParamValue};
use qsuite_factor_store::{FactorDetail, FactorEvalSummary, FactorListItem, FactorRecord};
use std::{
    fs,
    io::{self, BufWriter, Write},
    path::PathBuf,
    time::Instant,
};

#[derive(Clone, Copy)]
pub(super) enum Align {
    Left,
    Right,
}
use Align::{Left, Right};

fn display_width(s: &str) -> usize {
    s.chars()
        .map(|c| match c {
            '\u{1100}'..='\u{115f}'
            | '\u{231a}'..='\u{231b}'
            | '\u{2329}'..='\u{232a}'
            | '\u{23e9}'..='\u{23ec}'
            | '\u{23f0}'
            | '\u{23f3}'
            | '\u{25fd}'..='\u{25fe}'
            | '\u{2614}'..='\u{2615}'
            | '\u{2630}'..='\u{2637}'
            | '\u{2648}'..='\u{2653}'
            | '\u{267f}'
            | '\u{268a}'..='\u{268f}'
            | '\u{2693}'
            | '\u{26a1}'
            | '\u{26aa}'..='\u{26ab}'
            | '\u{26bd}'..='\u{26be}'
            | '\u{26c4}'..='\u{26c5}'
            | '\u{26ce}'
            | '\u{26d4}'
            | '\u{26ea}'
            | '\u{26f2}'..='\u{26f3}'
            | '\u{26f5}'
            | '\u{26fa}'
            | '\u{26fd}'
            | '\u{2705}'
            | '\u{270a}'..='\u{270b}'
            | '\u{2728}'
            | '\u{274c}'
            | '\u{274e}'
            | '\u{2753}'..='\u{2755}'
            | '\u{2757}'
            | '\u{2795}'..='\u{2797}'
            | '\u{27b0}'
            | '\u{27bf}'
            | '\u{2b1b}'..='\u{2b1c}'
            | '\u{2b50}'
            | '\u{2b55}'
            | '\u{2e80}'..='\u{2e99}'
            | '\u{2e9b}'..='\u{2ef3}'
            | '\u{2f00}'..='\u{2fd5}'
            | '\u{2ff0}'..='\u{303e}'
            | '\u{3041}'..='\u{3096}'
            | '\u{3099}'..='\u{30ff}'
            | '\u{3105}'..='\u{312f}'
            | '\u{3131}'..='\u{318e}'
            | '\u{3190}'..='\u{31e5}'
            | '\u{31ef}'..='\u{321e}'
            | '\u{3220}'..='\u{3247}'
            | '\u{3250}'..='\u{a48c}'
            | '\u{a490}'..='\u{a4c6}'
            | '\u{a960}'..='\u{a97c}'
            | '\u{ac00}'..='\u{d7a3}'
            | '\u{f900}'..='\u{faff}'
            | '\u{fe10}'..='\u{fe19}'
            | '\u{fe30}'..='\u{fe52}'
            | '\u{fe54}'..='\u{fe66}'
            | '\u{fe68}'..='\u{fe6b}'
            | '\u{ff01}'..='\u{ff60}'
            | '\u{ffe0}'..='\u{ffe6}'
            | '\u{16fe0}'..='\u{16fe4}'
            | '\u{16ff0}'..='\u{16ff6}'
            | '\u{17000}'..='\u{18cd5}'
            | '\u{18cff}'..='\u{18d1e}'
            | '\u{18d80}'..='\u{18df2}'
            | '\u{1aff0}'..='\u{1aff3}'
            | '\u{1aff5}'..='\u{1affb}'
            | '\u{1affd}'..='\u{1affe}'
            | '\u{1b000}'..='\u{1b122}'
            | '\u{1b132}'
            | '\u{1b150}'..='\u{1b152}'
            | '\u{1b155}'
            | '\u{1b164}'..='\u{1b167}'
            | '\u{1b170}'..='\u{1b2fb}'
            | '\u{1d300}'..='\u{1d356}'
            | '\u{1d360}'..='\u{1d376}'
            | '\u{1f004}'
            | '\u{1f0cf}'
            | '\u{1f18e}'
            | '\u{1f191}'..='\u{1f19a}'
            | '\u{1f200}'..='\u{1f202}'
            | '\u{1f210}'..='\u{1f23b}'
            | '\u{1f240}'..='\u{1f248}'
            | '\u{1f250}'..='\u{1f251}'
            | '\u{1f260}'..='\u{1f265}'
            | '\u{1f300}'..='\u{1f320}'
            | '\u{1f32d}'..='\u{1f335}'
            | '\u{1f337}'..='\u{1f37c}'
            | '\u{1f37e}'..='\u{1f393}'
            | '\u{1f3a0}'..='\u{1f3ca}'
            | '\u{1f3cf}'..='\u{1f3d3}'
            | '\u{1f3e0}'..='\u{1f3f0}'
            | '\u{1f3f4}'
            | '\u{1f3f8}'..='\u{1f43e}'
            | '\u{1f440}'
            | '\u{1f442}'..='\u{1f4fc}'
            | '\u{1f4ff}'..='\u{1f53d}'
            | '\u{1f54b}'..='\u{1f54e}'
            | '\u{1f550}'..='\u{1f567}'
            | '\u{1f57a}'
            | '\u{1f595}'..='\u{1f596}'
            | '\u{1f5a4}'
            | '\u{1f5fb}'..='\u{1f64f}'
            | '\u{1f680}'..='\u{1f6c5}'
            | '\u{1f6cc}'
            | '\u{1f6d0}'..='\u{1f6d2}'
            | '\u{1f6d5}'..='\u{1f6d8}'
            | '\u{1f6dc}'..='\u{1f6df}'
            | '\u{1f6eb}'..='\u{1f6ec}'
            | '\u{1f6f4}'..='\u{1f6fc}'
            | '\u{1f7e0}'..='\u{1f7eb}'
            | '\u{1f7f0}'
            | '\u{1f90c}'..='\u{1f93a}'
            | '\u{1f93c}'..='\u{1f945}'
            | '\u{1f947}'..='\u{1f9ff}'
            | '\u{1fa70}'..='\u{1fa7c}'
            | '\u{1fa80}'..='\u{1fa8a}'
            | '\u{1fa8e}'..='\u{1fac6}'
            | '\u{1fac8}'
            | '\u{1facd}'..='\u{1fadc}'
            | '\u{1fadf}'..='\u{1faea}'
            | '\u{1faef}'..='\u{1faf8}'
            | '\u{20000}'..='\u{2fffd}'
            | '\u{30000}'..='\u{3fffd}' => 2,
            _ => 1,
        })
        .sum()
}

pub(super) fn write_table(
    out: &mut dyn Write,
    headers: &[(&str, Align)],
    rows: &[Vec<String>],
) -> io::Result<()> {
    let mut widths: Vec<_> = headers
        .iter()
        .map(|(label, _)| display_width(label))
        .collect();
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(display_width(cell));
        }
    }
    let write_row = |out: &mut dyn Write, cells: &[String]| {
        for (i, ((&width, &(_, align)), cell)) in widths.iter().zip(headers).zip(cells).enumerate()
        {
            let last = i + 1 == headers.len();
            let cell = if last { cell.trim_end() } else { cell.as_str() };
            if last && cell.is_empty() {
                if i > 0 {
                    write!(out, " |")?;
                }
                break;
            }
            if i > 0 {
                write!(out, " | ")?;
            }
            let pad = width - display_width(cell);
            match align {
                Left if last => write!(out, "{cell}")?,
                Left => write!(out, "{cell}{:pad$}", "")?,
                Right => write!(out, "{:pad$}{cell}", "")?,
            }
        }
        writeln!(out)
    };
    let header: Vec<_> = headers.iter().map(|(label, _)| label.to_string()).collect();
    write_row(out, &header)?;
    let separator: Vec<_> = widths.iter().map(|&width| "-".repeat(width)).collect();
    writeln!(out, "{}", separator.join("-+-"))?;
    for row in rows {
        write_row(out, row)?;
    }
    Ok(())
}

pub fn json(out: &mut dyn Write, v: &impl serde::Serialize) -> io::Result<()> {
    serde_json::to_writer_pretty(&mut *out, v)?;
    writeln!(out)
}
pub(super) fn number(v: Option<f64>) -> String {
    v.map_or_else(|| "N/A".into(), |x| format!("{x:.4}"))
}
pub(super) fn export(
    path: PathBuf,
    write: impl FnOnce(&mut dyn Write) -> io::Result<()>,
) -> io::Result<()> {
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

#[derive(serde::Serialize)]
pub struct CliTiming {
    pub total_us: u64,
    pub load_spec_us: u64,
    pub eval: EvalTiming,
    pub save_db_us: u64,
    pub export_files_us: u64,
}

pub fn elapsed_us(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub fn export_timing(path: PathBuf, timing: &impl serde::Serialize) -> io::Result<()> {
    export(path, |out| json(out, timing))
}

fn milliseconds(us: u64) -> String {
    format!("{}.{:03} ms", us / 1_000, us % 1_000)
}

fn share(us: u64, total_us: u64) -> String {
    let tenths = (u128::from(us) * 1_000)
        .checked_div(u128::from(total_us))
        .unwrap_or(0);
    format!("{}.{}%", tenths / 10, tenths % 10)
}

pub fn timing(out: &mut dyn Write, t: &CliTiming) -> io::Result<()> {
    let e = &t.eval;
    let p = &e.panel_load;
    let expr = &e.expr_eval;
    let sample = &e.sample_build;
    let sim = &e.simulate;
    writeln!(out, "[6] Execution Timing")?;
    let stages = [
        ("Total", t.total_us),
        ("Load factor specification", t.load_spec_us),
        ("Evaluate factor", e.total_us),
        ("  Check factor", e.check_factor_us),
        ("  Load metadata", e.load_metadata_us),
        ("  Load market panel", p.total_us),
        ("    Initialize panel and metadata", p.init_and_meta_us),
        ("    Read corporate actions", p.read_corporate_action_us),
        ("    Read daily bars", p.read_daily_bar_us),
        ("    Read index bars", p.read_index_bar_us),
        ("    Populate matrix", p.populate_matrix_us),
        ("  Build universe mask", e.build_universe_mask_us),
        ("  Evaluate expression", expr.total_us),
        ("    Compile", expr.compile_us),
        ("    Execute", expr.execute_us),
        ("    Slice output", expr.slice_output_us),
        ("  Build sample", sample.total_us),
        ("    Read industries", sample.read_industry_us),
        ("    Build observations", sample.build_observations_us),
        ("    Build prices and limits", sample.build_prices_limits_us),
        ("  Simulate", sim.total_us),
        ("    Weight and neutralize", sim.weights_and_neutralize_us),
        ("    Compute IC", sim.ic_us),
        ("    Execute portfolio", sim.portfolio_exec_us),
        ("    Compute daily quantiles", sim.quantiles_us),
        ("  Compute report metrics", e.compute_metrics_us),
        ("Save to database", t.save_db_us),
        ("Export report files", t.export_files_us),
    ]
    .into_iter()
    .map(|(stage, us)| vec![stage.into(), milliseconds(us), share(us, t.total_us)])
    .collect::<Vec<_>>();
    write_table(
        out,
        &[("Stage", Left), ("Time (ms)", Right), ("Share", Right)],
        &stages,
    )?;
    writeln!(
        out,
        "Panel: {} x {} ({} daily bars)\nExecuted nodes: {}\nObservation days: {}",
        p.rows, p.cols, p.daily_bar_rows, expr.executed_nodes, sim.observation_days,
    )?;
    let ops = expr
        .op_timings
        .iter()
        .map(|op| {
            vec![
                op.op.to_string(),
                op.calls.to_string(),
                milliseconds(op.duration_us),
                share(op.duration_us, expr.total_us),
            ]
        })
        .collect::<Vec<_>>();
    write_table(
        out,
        &[
            ("Op", Left),
            ("Calls", Right),
            ("Time (ms)", Right),
            ("Share of Expr", Right),
        ],
        &ops,
    )
}

#[derive(serde::Serialize)]
pub struct BatchFactorTiming {
    pub id: i64,
    pub name: Option<String>,
    pub run: FactorEvalRunTiming,
    pub save_db_us: u64,
}

#[derive(serde::Serialize)]
pub struct BatchCliTiming {
    pub total_us: u64,
    pub load_spec_us: u64,
    pub context_load: ContextLoadTiming,
    pub factors: Vec<BatchFactorTiming>,
}

pub fn batch_evaluation(
    out: &mut dyn Write,
    c: &EvalSummaryConfig,
    results: &[(FactorRecord, FactorEvalReport)],
    max_warmup_days: usize,
) -> io::Result<()> {
    writeln!(
        out,
        "[Batch Evaluation]\nperiod: {}..{}\nuniverse: {}\nbenchmark: {}\nneutralize: {}\nexec_price: {}\nfactors: {}\nmax_warmup_days: {}",
        c.start_date,
        c.end_date,
        c.universe,
        c.benchmark,
        c.neutralize,
        c.exec_price,
        results.len(),
        max_warmup_days,
    )?;
    let rows = results
        .iter()
        .map(|(factor, r)| {
            let m = &r.portfolio;
            vec![
                factor.id.to_string(),
                factor.name.as_deref().unwrap_or("-").into(),
                r.config.warmup_days.to_string(),
                number(r.rank_ic.mean),
                number(r.rank_ic.annualized_ir),
                format!("{:.4}", m.ann_excess_return),
                number(m.ir),
                number(m.one_sided_turnover),
                format!("{:.4}", m.max_drawdown),
                number(m.margin_bps),
                number(m.fitness),
            ]
        })
        .collect::<Vec<_>>();
    write_table(
        out,
        &[
            ("ID", Right),
            ("Name", Left),
            ("Warmup", Right),
            ("RankIC", Right),
            ("ICIR(Ann)", Right),
            ("Returns", Right),
            ("Sharpe(IR)", Right),
            ("Turnover", Right),
            ("Drawdown", Right),
            ("Margin", Right),
            ("Fitness", Right),
        ],
        &rows,
    )
}

pub fn batch_timing(out: &mut dyn Write, t: &BatchCliTiming) -> io::Result<()> {
    let load = &t.context_load;
    let p = &load.panel_load;
    let factors_sum = t
        .factors
        .iter()
        .map(|f| f.run.total_us + f.save_db_us)
        .sum::<u64>();
    writeln!(out, "[Batch Execution Timing]")?;
    let stages = [
        ("Total", t.total_us),
        ("Load factor specifications", t.load_spec_us),
        ("Shared load", load.total_us),
        ("  Load metadata", load.load_metadata_us),
        ("  Load market panel", p.total_us),
        ("    Initialize panel and metadata", p.init_and_meta_us),
        ("    Read corporate actions", p.read_corporate_action_us),
        ("    Read daily bars", p.read_daily_bar_us),
        ("    Read index bars", p.read_index_bar_us),
        ("    Populate matrix", p.populate_matrix_us),
        ("  Build universe mask", load.build_universe_mask_us),
        ("  Read industries", load.read_industry_us),
        ("  Build prices and limits", load.build_prices_limits_us),
        ("Factors sum", factors_sum),
        ("Avg per factor", factors_sum / t.factors.len() as u64),
    ]
    .into_iter()
    .map(|(stage, us)| vec![stage.into(), milliseconds(us), share(us, t.total_us)])
    .collect::<Vec<_>>();
    write_table(
        out,
        &[("Stage", Left), ("Time (ms)", Right), ("Share", Right)],
        &stages,
    )?;
    writeln!(
        out,
        "Panel: {} x {} ({} daily bars)",
        p.rows, p.cols, p.daily_bar_rows
    )?;
    let rows = t
        .factors
        .iter()
        .map(|f| {
            vec![
                f.id.to_string(),
                f.name.as_deref().unwrap_or("-").into(),
                milliseconds(f.run.total_us + f.save_db_us),
                milliseconds(f.run.expr_eval.total_us),
                milliseconds(f.run.build_observations_us),
                milliseconds(f.run.simulate.total_us),
                milliseconds(f.save_db_us),
            ]
        })
        .collect::<Vec<_>>();
    write_table(
        out,
        &[
            ("ID", Right),
            ("Name", Left),
            ("Total (ms)", Right),
            ("Expr (ms)", Right),
            ("Obs (ms)", Right),
            ("Sim (ms)", Right),
            ("Save (ms)", Right),
        ],
        &rows,
    )
}

fn performance(period: String, days: usize, m: &PortfolioMetrics) -> Vec<String> {
    vec![
        period,
        days.to_string(),
        format!("{:.2}/{:.2}", m.avg_long_count, m.avg_pool_count),
        format!("{:.2}", m.excess_pnl),
        format!("{:.4}", m.ann_excess_return),
        number(m.ir),
        format!(
            "{}/{}",
            number(m.one_sided_turnover),
            number(m.two_sided_turnover)
        ),
        format!("{:.4}", m.max_drawdown),
        number(m.margin_bps),
        number(m.fitness),
    ]
}
pub fn evaluation(
    out: &mut dyn Write,
    r: &FactorEvalReport,
    label: &str,
    spec: Option<&FactorSpec>,
) -> io::Result<()> {
    let c = &r.config;
    writeln!(
        out,
        "[1] Simulation Config\nfactor: {label} ({})",
        &r.expr_hash[..16]
    )?;
    if let Some(spec) = spec {
        writeln!(out, "effective params:")?;
        for (k, v) in &spec.effective_params {
            let value = match v {
                ParamValue::Int(v) => v.to_string(),
                ParamValue::Float(v) => v.as_f64().to_string(),
            };
            writeln!(out, "  {k}={value}")?;
        }
    }
    writeln!(
        out,
        "period: {}..{}\ntrading_days: {}\nwarmup_days: {}\nuniverse: {}\nbenchmark: {}\nexec_price: {}\nneutralize: {}\ntruncation: {}\ndecay: {}\nbooksize: {}",
        c.start_date,
        c.end_date,
        c.trading_days,
        c.warmup_days,
        c.universe,
        c.benchmark,
        c.exec_price,
        c.neutralize,
        c.truncation,
        c.decay,
        c.booksize
    )?;
    evaluation_metrics(out, r)
}

pub(super) fn evaluation_metrics(out: &mut dyn Write, r: &FactorEvalReport) -> io::Result<()> {
    let c = &r.config;
    writeln!(
        out,
        "[2] IC & Rank IC Summary\nic_horizon: {}",
        c.ic_horizon
    )?;
    let ic_rows = [("IC", &r.ic), ("Rank IC", &r.rank_ic)].map(|(name, s)| {
        vec![
            name.into(),
            s.periods.to_string(),
            number(s.mean),
            number(s.std),
            number(s.ir),
            number(s.annualized_ir),
            number(s.t_stat),
            number(s.win_rate),
        ]
    });
    write_table(
        out,
        &[
            ("Series", Left),
            ("periods", Right),
            ("mean", Right),
            ("std", Right),
            ("ir", Right),
            ("annualized_ir", Right),
            ("t_stat", Right),
            ("win_rate", Right),
        ],
        &ic_rows,
    )?;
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
    let mut performance_rows = vec![performance("All".into(), c.trading_days, m)];
    performance_rows.extend(
        r.yearly_breakdown
            .iter()
            .map(|y| performance(y.year.to_string(), y.trading_days, &y.metrics)),
    );
    write_table(
        out,
        &[
            ("Year", Left),
            ("Days", Right),
            ("Long/Pool", Right),
            ("Excess PnL", Right),
            ("Returns", Right),
            ("Sharpe(IR)", Right),
            ("Turnover(1S/2S)", Right),
            ("Drawdown", Right),
            ("Margin(bps)", Right),
            ("Fitness", Right),
        ],
        &performance_rows,
    )?;
    if let Some(q) = &r.quantiles {
        writeln!(out, "[4] Quantile Monotonicity (Q1-Q5)")?;
        let rows = q
            .buckets
            .iter()
            .map(|b| {
                vec![
                    b.label.to_string(),
                    format!("{:.4}", b.ann_excess_return),
                    number(b.ir),
                ]
            })
            .collect::<Vec<_>>();
        write_table(
            out,
            &[
                ("Quantile", Left),
                ("ann_excess_return", Right),
                ("ir", Right),
            ],
            &rows,
        )?;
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
const METRICS: [(&str, Align); 10] = [
    ("Universe", Left),
    ("Period", Left),
    ("RankIC", Right),
    ("ICIR(Ann)", Right),
    ("Returns", Right),
    ("Sharpe(IR)", Right),
    ("Turnover", Right),
    ("Drawdown", Right),
    ("Margin", Right),
    ("Fitness", Right),
];
fn scores(e: Option<&FactorEvalSummary>) -> [String; 10] {
    if let Some(e) = e {
        [
            e.universe.to_string(),
            format!("{}..{}", e.start_date, e.end_date),
            number(e.rank_ic_mean),
            number(e.rank_ic_ann_ir),
            format!("{:.4}", e.ann_excess_return),
            number(e.ir),
            number(e.one_sided_turnover),
            format!("{:.4}", e.max_drawdown),
            number(e.margin_bps),
            number(e.fitness),
        ]
    } else {
        [
            "-", "-", "N/A", "N/A", "N/A", "N/A", "N/A", "N/A", "N/A", "N/A",
        ]
        .map(String::from)
    }
}
pub fn list(out: &mut dyn Write, items: &[FactorListItem]) -> io::Result<()> {
    let segments = items
        .iter()
        .flat_map(|item| item.segment_evals.iter().map(|e| e.segment_seq))
        .collect::<std::collections::BTreeSet<_>>();
    let mut headers = vec![
        ("ID", Right),
        ("Name", Left),
        ("Kind", Left),
        ("Status", Left),
        ("Parents", Left),
        ("CREATED", Left),
    ];
    let labels = segments
        .iter()
        .flat_map(|seq| METRICS.map(|(label, align)| (format!("S{seq} {label}"), align)))
        .collect::<Vec<_>>();
    if segments.is_empty() {
        headers.extend(METRICS)
    } else {
        headers.extend(labels.iter().map(|(label, align)| (label.as_str(), *align)));
    }
    let rows = items
        .iter()
        .map(|item| {
            let f = &item.factor;
            let mut row = vec![
                f.id.to_string(),
                f.name.as_deref().unwrap_or("-").into(),
                f.kind.to_string(),
                f.status.to_string(),
                format!("{:?}", f.parent_ids),
                f.created_at.clone(),
            ];
            if segments.is_empty() {
                row.extend(scores(item.eval.as_ref()));
            } else {
                for seq in &segments {
                    let eval = item
                        .segment_evals
                        .iter()
                        .find(|e| e.segment_seq == *seq)
                        .map(|e| &e.eval);
                    row.extend(scores(eval));
                }
            }
            row
        })
        .collect::<Vec<_>>();
    write_table(out, &headers, &rows)
}
pub fn detail(out: &mut dyn Write, d: &FactorDetail) -> io::Result<()> {
    let f = &d.factor;
    record(out, f)?;
    writeln!(
        out,
        "kind: {}\nsource: {}\ncreated_at: {}\nupdated_at: {}\nstatus_note: {}\ndescription: {}",
        f.kind,
        f.source,
        f.created_at,
        f.updated_at,
        f.status_note.as_deref().unwrap_or("-"),
        f.description.as_deref().unwrap_or("-"),
    )?;
    if f.kind == qsuite_factor_store::FactorKind::Expr {
        writeln!(out, "expr_toml:\n{}", f.expr_toml)?;
    }
    if let Some(spec) = &d.gru_spec {
        super::gru::show(out, spec)?;
    }
    if let Some(spec) = &d.lgbm_spec {
        super::combine::show(out, spec)?;
    }
    for (label, factors) in [("Parents", &d.parents), ("Children", &d.children)] {
        writeln!(out, "{label}")?;
        let rows = factors
            .iter()
            .map(|f| {
                vec![
                    f.id.to_string(),
                    f.name.as_deref().unwrap_or("-").into(),
                    f.status.to_string(),
                    number(f.ir),
                    number(f.fitness),
                ]
            })
            .collect::<Vec<_>>();
        write_table(
            out,
            &[
                ("ID", Right),
                ("Name", Left),
                ("Status", Left),
                ("IR", Right),
                ("Fitness", Right),
            ],
            &rows,
        )?;
    }
    writeln!(out, "Evaluations")?;
    let headers = [
        &[
            ("Data date", Left),
            ("Min list days", Right),
            ("Neutralize", Left),
            ("Exec price", Left),
            ("Truncation", Right),
            ("Decay", Right),
            ("Booksize", Right),
            ("IC horizon", Right),
            ("Overrides", Left),
            ("Benchmark", Left),
        ][..],
        &METRICS,
    ]
    .concat();
    let rows = d
        .evals
        .iter()
        .map(|e| {
            let mut row = vec![
                e.data_latest_date.to_string(),
                e.min_list_days.to_string(),
                e.neutralize.to_string(),
                e.exec_price.to_string(),
                e.truncation.to_string(),
                e.decay.to_string(),
                e.booksize.to_string(),
                e.ic_horizon.to_string(),
                e.param_overrides_json.to_string(),
                e.benchmark.to_string(),
            ];
            row.extend(scores(Some(e)));
            row
        })
        .collect::<Vec<_>>();
    write_table(out, &headers, &rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_aligns_text_and_numbers() {
        let mut out = Vec::new();
        write_table(
            &mut out,
            &[("Name", Left), ("Value", Right), ("Note", Left)],
            &[
                ["Alpha", "-12345", "long note"].map(String::from).into(),
                ["B", "7", "ok"].map(String::from).into(),
                ["C", "-1", ""].map(String::from).into(),
            ],
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "Name  |  Value | Note\n------+--------+----------\nAlpha | -12345 | long note\nB     |      7 | ok\nC     |     -1 |\n"
        );
    }

    #[test]
    fn table_aligns_wide_characters() {
        let mut out = Vec::new();
        write_table(
            &mut out,
            &[("名称", Left), ("ID", Right)],
            &[
                ["中文Ａ", "1"].map(String::from).into(),
                ["ABC", "20"].map(String::from).into(),
                ["𠀀", "3"].map(String::from).into(),
            ],
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "名称   | ID\n-------+---\n中文Ａ |  1\nABC    | 20\n𠀀     |  3\n"
        );
    }

    #[test]
    fn table_with_no_rows_keeps_header_and_separator() {
        let mut out = Vec::new();
        write_table(&mut out, &[("Name", Left), ("ID", Right)], &[]).unwrap();
        assert_eq!(String::from_utf8(out).unwrap(), "Name | ID\n-----+---\n");
    }
}
