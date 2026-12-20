use crate::*;
mod compare;
mod phase;
pub use compare::table;
mod export;

// Decimal on the server stores a signed 96-bit magnitude and at most 28 places.
fn decimal_parts(raw: &str) -> Option<(i128, u32)> {
    let raw = raw.trim();
    let unsigned = raw.strip_prefix(['-', '+']).unwrap_or(raw);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if fraction.len() > 28
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|c| c.is_ascii_digit())
    {
        return None;
    }
    let digits = format!("{whole}{fraction}").parse::<i128>().ok()?;
    if digits >= 1_i128 << 96 {
        return None;
    }
    let mut value = if raw.starts_with('-') {
        -digits
    } else {
        digits
    };
    let mut scale = fraction.len() as u32;
    while scale > 0 && value % 10 == 0 {
        value /= 10;
        scale -= 1;
    }
    Some((value, scale))
}

fn slippage(raw: &str) -> std::result::Result<String, String> {
    if decimal_parts(raw)
        .is_some_and(|(value, scale)| value >= 0 && value / 10_i128.pow(scale) < 10_000)
    {
        Ok(raw.trim().to_owned())
    } else {
        Err("expected exact decimal basis points in [0, 10000)".into())
    }
}

fn annual_rate(raw: &str) -> std::result::Result<String, String> {
    if decimal_parts(raw).is_some_and(|(value, scale)| value > -10_i128.pow(scale)) {
        Ok(raw.trim().to_owned())
    } else {
        Err("expected exact annual rate greater than -1 (0.02 means 2%)".into())
    }
}

#[derive(Subcommand)]
pub enum Backtest {
    Run {
        #[arg(long)]
        strategy: String,
        #[arg(long)]
        build_id: Option<i64>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        factor: Vec<String>,
        /// Strategy KEY=VALUE. Stock studies can request one safe_haven_etf=511260.SH.
        /// See capabilities for coverage. 511990.SH also needs safe_haven_income=price_only.
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        cash: Option<String>,
        /// One-way slippage in basis points, added to ticks and clamped to price limits (default 0)
        #[arg(long, value_parser = slippage)]
        slippage_bps: Option<String>,
        /// Extra adverse ticks per fill (default 0)
        #[arg(long)]
        slippage_ticks: Option<u32>,
        /// Annual risk-free rate, e.g. 0.02 for 2%, divided by 252 (default 0)
        #[arg(long, allow_hyphen_values = true, value_parser = annual_rate)]
        risk_free_rate: Option<String>,
        /// Shift the start by 0..N-1 sessions, keeping equal lengths inside the unlocked segment
        #[arg(long, value_parser = clap::value_parser!(u8).range(2..=20))]
        phase_sweep: Option<u8>,
        /// Include end-of-day style, liquidity, capacity and index exposures (automatic for sweeps)
        #[arg(long)]
        holdings_attribution: bool,
        #[arg(long)]
        wait: bool,
    },
    List {
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        limit: Option<usize>,
    },
    Show {
        run_id: i64,
    },
    Compare {
        run_a: i64,
        run_b: i64,
        /// Return the original HTTP array without deltas or warnings
        #[arg(long)]
        legacy_array: bool,
    },
    Trades {
        run_id: i64,
        #[arg(long)]
        q: Option<String>,
        #[arg(long,value_parser=["buy","sell"])]
        side: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Logs {
        task_id: i64,
    },
    Cancel {
        task_id: i64,
    },
    Export {
        run_id: i64,
        #[arg(long)]
        out: PathBuf,
        /// Write end-of-session ledger rows to positions.csv
        #[arg(long)]
        include_positions: bool,
        /// Write archived strategy output to logs.txt
        #[arg(long)]
        include_logs: bool,
    },
}
impl Backtest {
    pub fn run(self, c: &Client, json_output: bool) -> Result<Value> {
        let root = c.cfg.study_path(None)?;
        let runs = format!("{root}/backtests");
        let tasks = format!("{root}/backtest-tasks");
        let detail = |run_id: i64| -> Result<Value> {
            let mut run = c.get(&format!("{runs}/{run_id}"))?;
            if json_output {
                let summary_id = run["summary"]["id"]
                    .as_i64()
                    .ok_or("invalid backtest summary.id")?;
                if run
                    .get("id")
                    .is_some_and(|v| v.as_i64() != Some(summary_id))
                {
                    return Err("backtest id conflicts with summary.id".into());
                }
                run["id"] = summary_id.into();
            }
            Ok(run)
        };
        match self {
            Self::Run {
                strategy,
                build_id,
                name,
                factor,
                param,
                start,
                end,
                cash,
                slippage_bps,
                slippage_ticks,
                risk_free_rate,
                phase_sweep,
                holdings_attribution,
                wait,
            } => {
                let bindings = pairs(factor)?;
                let factors = bindings
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(slot, value)| -> Result<Value> {
                        let factor_id = scalar(value).parse::<i64>()?;
                        Ok(json!({"slot":slot,"factor_id":factor_id}))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let request = compact(json!({
                    "factor_bindings": factors,
                    "params": pairs(param)?,
                    "start_date": start,
                    "end_date": end,
                    "initial_cash": cash,
                    "slippage_bps": slippage_bps,
                    "slippage_ticks": slippage_ticks,
                    "holdings_attribution": holdings_attribution || phase_sweep.is_some(),
                    "risk_free_rate": risk_free_rate
                }));
                let body = compact(json!({
                    "strategy":strategy,
                    "strategy_build_id":build_id,
                    "name":name,
                    "request":request
                }));
                if let Some(count) = phase_sweep {
                    let records = c.post(&tasks, json!({"phase_sweep":count,"experiment":body}))?;
                    return phase::collect(c, &tasks, &runs, records, count, wait);
                }
                let task = c.post(&tasks, body)?;
                if !wait {
                    return Ok(task);
                }
                let result = c.poll(&format!("{tasks}/{}", id(&task, "id")?), task)?;
                let run_id = result["run_id"].as_i64().ok_or("missing backtest run_id")?;
                detail(run_id)
            }
            Self::List { segment, limit } => {
                c.get(&query(&runs, json!({"segment_seq":segment,"limit":limit})))
            }
            Self::Show { run_id } => detail(run_id),
            Self::Compare {
                run_a,
                run_b,
                legacy_array,
            } => {
                let response = c.get(&format!("{runs}/compare?ids={run_a},{run_b}"))?;
                if legacy_array {
                    Ok(response)
                } else {
                    compare::comparison(response, run_a, run_b)
                }
            }
            Self::Trades {
                run_id,
                q,
                side,
                limit,
                offset,
            } => c.get(&query(
                &format!("{runs}/{run_id}/trades"),
                json!({"q":q,"side":side,"limit":limit,"offset":offset}),
            )),
            Self::Logs { task_id } => c.get(&format!("{tasks}/{task_id}/logs")),
            Self::Cancel { task_id } => c.post(&format!("{tasks}/{task_id}/cancel"), json!({})),
            Self::Export {
                run_id,
                out,
                include_positions,
                include_logs,
            } => export::save(
                c,
                &format!("{runs}/{run_id}/export"),
                &out,
                include_positions,
                include_logs,
            ),
        }
    }
}
