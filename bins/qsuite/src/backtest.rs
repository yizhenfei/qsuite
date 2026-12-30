use crate::*;
#[cfg(test)]
mod cne5_tests;
mod compare;
mod phase;
mod report;
mod sweep;
pub use compare::{multi_table, table};
pub use report::{compare_targets_markdown, compare_targets_table, report_markdown, report_table};
pub use sweep::table as sweep_table;
mod export;

fn parse_subportfolios(raw: &[String]) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let (kind, cash) = entry.split_once(':').ok_or_else(|| {
            CliError::invalid_argument(
                "expected --subportfolio KIND:CASH (stock, index_futures, or cffex_futures)",
            )
        })?;
        let kind = kind.trim().to_ascii_lowercase();
        let cash = cash.trim();
        if !matches!(kind.as_str(), "stock" | "index_futures" | "cffex_futures") {
            return Err(CliError::invalid_argument(format!(
                "unknown subportfolio kind '{kind}' (expected stock, index_futures, or cffex_futures)"
            ))
            .into());
        }
        if cash.is_empty() || cash.starts_with('-') {
            return Err(CliError::invalid_argument(format!(
                "subportfolio cash must be non-negative: {cash}"
            ))
            .into());
        }
        out.push(json!({"kind": kind, "initial_cash": cash}));
    }
    Ok(out)
}

fn expand_future_product_target(raw: &str) -> Result<&'static [&'static str]> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "IF" => Ok(&["IF"]),
        "IH" => Ok(&["IH"]),
        "IC" => Ok(&["IC"]),
        "IM" => Ok(&["IM"]),
        "TS" => Ok(&["TS"]),
        "TF" => Ok(&["TF"]),
        "T" => Ok(&["T"]),
        "TL" => Ok(&["TL"]),
        "TREASURY" => Ok(&["TS", "TF", "T", "TL"]),
        "EQUITY_INDEX" => Ok(&["IF", "IH", "IC", "IM"]),
        other => Err(CliError::invalid_argument(format!(
            "unknown future product '{other}' (expected IF, IH, IC, IM, TS, TF, T, TL, TREASURY, or EQUITY_INDEX)"
        ))
        .into()),
    }
}

fn parse_non_negative_decimal_arg(label: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if decimal_parts(trimmed).is_some_and(|(value, _)| value >= 0) {
        Ok(trimmed.to_owned())
    } else {
        Err(CliError::invalid_argument(format!(
            "invalid {label} '{raw}': expected non-negative exact decimal"
        ))
        .into())
    }
}

fn parse_future_product_overrides(
    margins: &[String],
    commissions: &[String],
) -> Result<std::collections::BTreeMap<String, Value>> {
    use std::collections::{BTreeMap, HashSet};
    let mut out: BTreeMap<String, serde_json::Map<String, Value>> = BTreeMap::new();
    let mut seen_margin: HashSet<&'static str> = HashSet::new();
    let mut seen_commission: HashSet<&'static str> = HashSet::new();

    for entry in margins {
        let parts: Vec<&str> = entry.split(':').collect();
        if !matches!(parts.len(), 2 | 3) {
            return Err(CliError::invalid_argument(
                "expected --future-margin PRODUCT:INIT[:MAINT]",
            )
            .into());
        }
        let products = expand_future_product_target(parts[0])?;
        let init = parse_non_negative_decimal_arg("future margin_rate", parts[1])?;
        let maint = if parts.len() == 3 {
            Some(parse_non_negative_decimal_arg(
                "future maintenance_margin_rate",
                parts[2],
            )?)
        } else {
            None
        };
        for &product in products {
            if !seen_margin.insert(product) {
                return Err(CliError::invalid_argument(format!(
                    "duplicate --future-margin override for product {product}"
                ))
                .into());
            }
            let obj = out.entry(product.to_owned()).or_default();
            obj.insert("margin_rate".into(), json!(init));
            if let Some(ref m) = maint {
                obj.insert("maintenance_margin_rate".into(), json!(m));
            }
        }
    }

    for entry in commissions {
        let parts: Vec<&str> = entry.split(':').collect();
        if parts.len() != 5 {
            return Err(CliError::invalid_argument(
                "expected --future-commission PRODUCT:MODE:OPEN:CLOSE_YESTERDAY:CLOSE_TODAY",
            )
            .into());
        }
        let products = expand_future_product_target(parts[0])?;
        let mode = parts[1].trim().to_ascii_lowercase();
        if !matches!(mode.as_str(), "by_notional" | "per_lot") {
            return Err(CliError::invalid_argument(format!(
                "unknown future commission mode '{mode}' (expected by_notional or per_lot)"
            ))
            .into());
        }
        let open = parse_non_negative_decimal_arg("future open_commission", parts[2])?;
        let close_y =
            parse_non_negative_decimal_arg("future close_yesterday_commission", parts[3])?;
        let close_t = parse_non_negative_decimal_arg("future close_today_commission", parts[4])?;
        for &product in products {
            if !seen_commission.insert(product) {
                return Err(CliError::invalid_argument(format!(
                    "duplicate --future-commission override for product {product}"
                ))
                .into());
            }
            let obj = out.entry(product.to_owned()).or_default();
            obj.insert("commission_mode".into(), json!(mode));
            obj.insert("open_commission".into(), json!(open));
            obj.insert("close_yesterday_commission".into(), json!(close_y));
            obj.insert("close_today_commission".into(), json!(close_t));
        }
    }

    Ok(out
        .into_iter()
        .map(|(k, v)| (k, Value::Object(v)))
        .collect())
}

fn parse_factor_binding_pairs(raw: &[String]) -> Result<Vec<(String, String)>> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let (slot, target) = entry
            .split_once('=')
            .ok_or_else(|| CliError::invalid_argument("expected --factor SLOT=TARGET"))?;
        let slot = slot.trim();
        let target = target.trim();
        if slot.is_empty() || target.is_empty() {
            return Err(
                CliError::invalid_argument("factor slot and target cannot be empty").into(),
            );
        }
        if !seen.insert(slot.to_owned()) {
            return Err(
                CliError::invalid_argument(format!("duplicate factor slot: {slot}")).into(),
            );
        }
        out.push((slot.to_owned(), target.to_owned()));
    }
    Ok(out)
}

fn resolve_factor_bindings(c: &Client, raw: Vec<String>) -> Result<Vec<Value>> {
    let pairs = parse_factor_binding_pairs(&raw)?;
    if pairs.is_empty() {
        return Ok(Vec::new());
    }
    let mut study_meta: Option<(i64, i32)> = None;
    let mut out = Vec::with_capacity(pairs.len());
    for (slot, target) in pairs {
        let factor_id = if let Some(name) = target.strip_prefix("name:") {
            let name = name.trim();
            if name.is_empty() {
                return Err(CliError::invalid_argument(
                    "factor name after 'name:' cannot be empty",
                )
                .into());
            }
            let (study_id, max_seg) = match study_meta {
                Some(meta) => meta,
                None => {
                    let detail = c.get(&c.cfg.study_path(None)?)?;
                    let sid = detail["study"]["id"]
                        .as_i64()
                        .ok_or_else(|| CliError::invalid_response("missing study id"))?;
                    let seg = detail["study"]["current_segment_seq"].as_i64().unwrap_or(1) as i32;
                    study_meta = Some((sid, seg));
                    (sid, seg)
                }
            };
            resolve_factor_id_by_name(c, study_id, max_seg, name)?
        } else if let Ok(id) = target.parse::<i64>() {
            if id <= 0 {
                return Err(CliError::invalid_argument(format!(
                    "factor id must be positive: {target}"
                ))
                .into());
            }
            id
        } else {
            let (study_id, max_seg) = match study_meta {
                Some(meta) => meta,
                None => {
                    let detail = c.get(&c.cfg.study_path(None)?)?;
                    let sid = detail["study"]["id"]
                        .as_i64()
                        .ok_or_else(|| CliError::invalid_response("missing study id"))?;
                    let seg = detail["study"]["current_segment_seq"].as_i64().unwrap_or(1) as i32;
                    study_meta = Some((sid, seg));
                    (sid, seg)
                }
            };
            resolve_factor_id_by_name(c, study_id, max_seg, &target)?
        };
        out.push(json!({"slot": slot, "factor_id": factor_id}));
    }
    Ok(out)
}

fn resolve_factor_id_by_name(c: &Client, study_id: i64, max_seg: i32, name: &str) -> Result<i64> {
    let page = c.get(&query(
        "factors",
        json!({
            "study_id": study_id,
            "segment_seq": max_seg,
            "q": name,
            "limit": 200,
        }),
    ))?;
    let items = page["items"]
        .as_array()
        .ok_or_else(|| CliError::invalid_response("missing items in factors response"))?;
    let matches: Vec<i64> = items
        .iter()
        .filter(|it| it["name"].as_str() == Some(name))
        .filter_map(|it| it["id"].as_i64())
        .collect();
    match matches.as_slice() {
        [id] => Ok(*id),
        [] => Err(CliError::invalid_argument(format!(
            "factor '{name}' not found in current study/segment"
        ))
        .into()),
        many => Err(CliError::invalid_argument(format!(
            "factor name '{name}' is ambiguous ({} matches: {many:?})",
            many.len()
        ))
        .into()),
    }
}

pub fn holdout_pairs_table(v: &Value) -> String {
    use std::fmt::Write;
    let Some(items) = v.get("items").and_then(Value::as_array) else {
        return format!("{v:#}\n");
    };
    if items.is_empty() {
        return "No holdout backtest audits found.\n".into();
    }
    let scaled_bps = |metrics: &Value, key: &str| -> Option<i128> {
        let raw = match metrics.get(key)? {
            Value::Number(n) => n.to_string(),
            Value::String(s) => s.clone(),
            _ => return None,
        };
        let (units, scale) = decimal_parts(&raw)?;
        if scale <= 4 {
            units.checked_mul(10_i128.checked_pow(4 - scale)?)
        } else {
            let div = 10_i128.checked_pow(scale - 4)?;
            let rounded = units.abs().checked_mul(2)?.checked_add(div)? / (div.checked_mul(2)?);
            Some(if units < 0 { -rounded } else { rounded })
        }
    };
    let fmt_pct = |metrics: &Value, key: &str| -> String {
        let Some(bps) = scaled_bps(metrics, key) else {
            return "—".into();
        };
        let sign = if bps < 0 { "-" } else { "+" };
        let abs = bps.abs();
        format!("{sign}{}.{:02}%", abs / 100, abs % 100)
    };
    let fmt_dd = |metrics: &Value| -> String {
        let Some(bps) = scaled_bps(metrics, "max_drawdown") else {
            return "—".into();
        };
        let abs = bps.abs();
        format!("{}.{:02}%", abs / 100, abs % 100)
    };
    let fmt_num = |metrics: &Value, key: &str| -> String {
        metrics
            .get(key)
            .and_then(Value::as_f64)
            .map_or_else(|| "—".into(), |x| format!("{x:.2}"))
    };
    let mut out = format!(
        "{:<8} {:<8} {:<18} {:<11} {:<11} {:<10} {:<10} {:<10} {}\n",
        "HOLDOUT",
        "SOURCE",
        "STRATEGY",
        "VAL_EXCESS",
        "OOS_EXCESS",
        "VAL_SHARPE",
        "OOS_SHARPE",
        "OOS_MAXDD",
        "NAME"
    );
    for item in items {
        let h = &item["holdout"];
        let u = &item["upstream"];
        let strat = match item["build_seq"].as_i64() {
            Some(seq) => format!("{} v{seq}", h["strategy_name"].as_str().unwrap_or("—")),
            None => h["strategy_name"].as_str().unwrap_or("—").to_owned(),
        };
        let label = u["name"]
            .as_str()
            .or_else(|| h["name"].as_str())
            .unwrap_or("—");
        let _ = writeln!(
            out,
            "{:<8} {:<8} {:<18} {:<11} {:<11} {:<10} {:<10} {:<10} {}",
            scalar(&h["id"]),
            scalar(&u["id"]),
            strat,
            fmt_pct(&u["metrics"], "annualized_excess_return"),
            fmt_pct(&h["metrics"], "annualized_excess_return"),
            fmt_num(&u["metrics"], "sharpe"),
            fmt_num(&h["metrics"], "sharpe"),
            fmt_dd(&h["metrics"]),
            label,
        );
    }
    out
}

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
        /// Strategy KEY=VALUE parameter (listed ETFs are directly tradable as first-class securities).
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        cash: Option<String>,
        /// Repeatable subportfolio allocation in `<kind>:<cash>` format (`stock`, `index_futures`, or `cffex_futures`)
        #[arg(long)]
        subportfolio: Vec<String>,
        /// Initial margin rate for CFFEX equity index futures (default 0.12)
        #[arg(long)]
        future_margin_rate: Option<String>,
        /// Maintenance margin rate for CFFEX equity index futures (default 0.08)
        #[arg(long)]
        future_maintenance_margin_rate: Option<String>,
        /// Open commission rate for CFFEX equity index futures (default 0.000023)
        #[arg(long)]
        future_open_commission_rate: Option<String>,
        /// Close-yesterday commission rate for CFFEX equity index futures (default 0.000023)
        #[arg(long)]
        future_close_yesterday_commission_rate: Option<String>,
        /// Close-today commission rate for CFFEX equity index futures (default 0.00023)
        #[arg(long)]
        future_close_today_commission_rate: Option<String>,
        /// Extra adverse ticks per futures fill (default 1)
        #[arg(long)]
        future_slippage_ticks: Option<u32>,
        /// Repeatable per-product margin override `<PRODUCT>:<INIT>[:<MAINT>]` (supports TREASURY/EQUITY_INDEX)
        #[arg(long)]
        future_margin: Vec<String>,
        /// Repeatable per-product commission override `<PRODUCT>:<MODE>:<OPEN>:<CLOSE_Y>:<CLOSE_T>`
        #[arg(long)]
        future_commission: Vec<String>,
        /// One-way slippage in basis points, added to ticks and clamped to price limits (default 0)
        #[arg(long, value_parser = slippage)]
        slippage_bps: Option<String>,
        /// Extra adverse ticks per fill (default 0)
        #[arg(long)]
        slippage_ticks: Option<u32>,
        /// One-way slippage in basis points for ETFs (defaults to --slippage-bps)
        #[arg(long, value_parser = slippage)]
        etf_slippage_bps: Option<String>,
        /// Extra adverse ticks per ETF fill (defaults to --slippage-ticks)
        #[arg(long)]
        etf_slippage_ticks: Option<u32>,
        /// One-way slippage in basis points for money-market ETFs (defaults to --etf-slippage-bps then --slippage-bps)
        #[arg(long, value_parser = slippage)]
        money_market_etf_slippage_bps: Option<String>,
        /// Extra adverse ticks per money-market ETF fill (defaults to --etf-slippage-ticks then --slippage-ticks)
        #[arg(long)]
        money_market_etf_slippage_ticks: Option<u32>,
        /// Annual risk-free rate, e.g. 0.02 for 2%, divided by 252 (default 0)
        #[arg(long, allow_hyphen_values = true, value_parser = annual_rate)]
        risk_free_rate: Option<String>,
        /// Shift the start by 0..N-1 sessions, keeping equal lengths inside the unlocked segment
        #[arg(long, value_parser = clap::value_parser!(u8).range(2..=20))]
        phase_sweep: Option<u8>,
        /// Include end-of-day style, liquidity, capacity and index exposures (automatic for sweeps)
        #[arg(long)]
        holdings_attribution: bool,
        /// Return immediately with task_id instead of waiting for completion
        #[arg(long, conflicts_with = "wait")]
        no_wait: bool,
        /// Attach repeatable experiment tags
        #[arg(long)]
        tag: Vec<String>,
        /// Attach experiment note
        #[arg(long)]
        note: Option<String>,
        /// Explicitly wait for completion (default behavior)
        #[arg(long)]
        wait: bool,
    },
    /// Wait for a backtest task to finish and return its canonical run detail
    Wait {
        task_id: i64,
    },
    List {
        #[arg(long)]
        segment: Option<i32>,
        #[arg(long)]
        tag: Vec<String>,
        #[arg(long)]
        strategy: Option<String>,
        #[arg(long)]
        factor: Option<String>,
        #[arg(long)]
        sort: Option<enums::BacktestExperimentSortArg>,
        #[arg(long)]
        q: Option<String>,
        /// Expand phase-sweep groups into individual child runs
        #[arg(long)]
        expand_phases: bool,
        /// Include archived experiments
        #[arg(long)]
        include_archived: bool,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
    },
    Show {
        target: String,
    },
    /// Show diagnostic report for a single run_id, phase group_id (or 8+ hex prefix), or unique name
    Report {
        target: String,
        /// Include month-by-month return and risk attribution table
        #[arg(long)]
        monthly: bool,
        /// Include CNE5 holdings attribution
        #[arg(long)]
        cne5: bool,
        /// Override the strategy benchmark with an index code or 'none' for absolute returns
        #[arg(long, requires = "cne5", value_name = "INDEX|none", value_parser = clap::builder::NonEmptyStringValueParser::new())]
        benchmark: Option<String>,
        /// Number of top non-overlapping drawdown episodes to include (1..=20)
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u8).range(1..=20))]
        top_dd: u8,
        /// Output format (table, markdown, or json)
        #[arg(long)]
        format: Option<enums::ReportFormatArg>,
    },
    /// Update experiment tags or note (accepts run_id, group_id, or unique name)
    Tag {
        target: String,
        #[arg(long)]
        add: Vec<String>,
        #[arg(long)]
        remove: Vec<String>,
        #[arg(long)]
        note: Option<String>,
    },
    /// Archive an experiment (or all phases of a phase-sweep group)
    Archive {
        target: String,
    },
    /// Restore an archived experiment
    Unarchive {
        target: String,
    },
    /// Compare 2..=64 targets or expand a single phase-sweep group_id
    Compare {
        #[arg(conflicts_with = "targets")]
        positional: Vec<String>,
        #[arg(long, value_delimiter = ',', conflicts_with = "positional")]
        targets: Vec<String>,
        #[arg(long)]
        baseline: Option<String>,
        #[arg(long)]
        sort: Option<enums::BacktestExperimentSortArg>,
        /// Output format (table, markdown, or json)
        #[arg(long)]
        format: Option<enums::ReportFormatArg>,
    },
    Sweep {
        #[arg(long)]
        strategy: String,
        #[arg(long)]
        build_id: Option<i64>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        factor: Vec<String>,
        #[arg(long)]
        param: Vec<String>,
        #[arg(long)]
        start: Option<String>,
        #[arg(long)]
        end: Option<String>,
        #[arg(long)]
        cash: Option<String>,
        /// Repeatable subportfolio allocation in `<kind>:<cash>` format (`stock`, `index_futures`, or `cffex_futures`)
        #[arg(long)]
        subportfolio: Vec<String>,
        /// Initial margin rate for CFFEX equity index futures (default 0.12)
        #[arg(long)]
        future_margin_rate: Option<String>,
        /// Maintenance margin rate for CFFEX equity index futures (default 0.08)
        #[arg(long)]
        future_maintenance_margin_rate: Option<String>,
        /// Open commission rate for CFFEX equity index futures (default 0.000023)
        #[arg(long)]
        future_open_commission_rate: Option<String>,
        /// Close-yesterday commission rate for CFFEX equity index futures (default 0.000023)
        #[arg(long)]
        future_close_yesterday_commission_rate: Option<String>,
        /// Close-today commission rate for CFFEX equity index futures (default 0.00023)
        #[arg(long)]
        future_close_today_commission_rate: Option<String>,
        /// Extra adverse ticks per futures fill (default 1)
        #[arg(long)]
        future_slippage_ticks: Option<u32>,
        /// Repeatable per-product margin override `<PRODUCT>:<INIT>[:<MAINT>]` (supports TREASURY/EQUITY_INDEX)
        #[arg(long)]
        future_margin: Vec<String>,
        /// Repeatable per-product commission override `<PRODUCT>:<MODE>:<OPEN>:<CLOSE_Y>:<CLOSE_T>`
        #[arg(long)]
        future_commission: Vec<String>,
        #[arg(long, value_parser = slippage)]
        slippage_bps: Option<String>,
        #[arg(long)]
        slippage_ticks: Option<u32>,
        #[arg(long, value_parser = slippage)]
        etf_slippage_bps: Option<String>,
        #[arg(long)]
        etf_slippage_ticks: Option<u32>,
        #[arg(long, value_parser = slippage)]
        money_market_etf_slippage_bps: Option<String>,
        #[arg(long)]
        money_market_etf_slippage_ticks: Option<u32>,
        #[arg(long, allow_hyphen_values = true, value_parser = annual_rate)]
        risk_free_rate: Option<String>,
        #[arg(long)]
        holdings_attribution: bool,
        /// Parameter grid dimension KEY=V1,V2,... (repeatable; Cartesian product)
        #[arg(long, conflicts_with = "cases")]
        grid: Vec<String>,
        /// Explicit cases file (.json or .toml, max 1 MiB)
        #[arg(long, conflicts_with = "grid")]
        cases: Option<PathBuf>,
        /// Validate and print expanded cases without submitting tasks
        #[arg(long)]
        dry_run: bool,
        /// Confirm execution when sweep exceeds 32 cases
        #[arg(long)]
        yes: bool,
        /// Maximum in-flight tasks (1..=8)
        #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u8).range(1..=8))]
        max_concurrency: u8,
        /// Existing baseline run ID in the current segment for N-way comparison
        #[arg(long)]
        baseline: Option<i64>,
    },
    Trades {
        run_id: i64,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        side: Option<enums::TradeSideArg>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
        #[arg(long)]
        offset: Option<usize>,
    },
    Logs {
        run_id: i64,
        #[arg(long)]
        offset: Option<u64>,
        #[arg(long)]
        limit: Option<u64>,
    },
    Export {
        run_id: i64,
        #[arg(long)]
        out: PathBuf,
        /// Write end-of-session ledger rows (cn_a, with PIT SW L1 sector_code and sector_name; crypto writes empty 0-byte file) to positions.csv
        #[arg(long)]
        include_positions: bool,
        /// Write archived strategy output to logs.txt
        #[arg(long)]
        include_logs: bool,
    },
    /// Replay frozen upstream backtest runs on the unlocked holdout_audit segment with zero tuning
    Replay {
        #[arg(required = true, num_args = 1..=20)]
        source_run_ids: Vec<i64>,
        #[arg(long)]
        wait: bool,
    },
    /// List paired upstream vs holdout backtest runs in the current study
    HoldoutList {
        #[arg(long)]
        strategy_id: Option<i64>,
        #[arg(long)]
        q: Option<String>,
        #[arg(long)]
        sort: Option<enums::BacktestSortArg>,
        #[arg(long)]
        order: Option<enums::SortOrderArg>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=200))]
        limit: Option<u32>,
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
                subportfolio,
                future_margin_rate,
                future_maintenance_margin_rate,
                future_open_commission_rate,
                future_close_yesterday_commission_rate,
                future_close_today_commission_rate,
                future_slippage_ticks,
                future_margin,
                future_commission,
                slippage_bps,
                slippage_ticks,
                etf_slippage_bps,
                etf_slippage_ticks,
                money_market_etf_slippage_bps,
                money_market_etf_slippage_ticks,
                risk_free_rate,
                phase_sweep,
                holdings_attribution,
                no_wait,
                tag,
                note,
                wait: _,
            } => {
                let factors = resolve_factor_bindings(c, factor)?;
                let subportfolios = parse_subportfolios(&subportfolio)?;
                let future_product_overrides =
                    parse_future_product_overrides(&future_margin, &future_commission)?;
                let request = compact(json!({
                    "factor_bindings": factors,
                    "params": pairs(param)?,
                    "start_date": start,
                    "end_date": end,
                    "initial_cash": cash,
                    "subportfolios": (!subportfolios.is_empty()).then_some(subportfolios),
                    "future_margin_rate": future_margin_rate,
                    "future_maintenance_margin_rate": future_maintenance_margin_rate,
                    "future_open_commission_rate": future_open_commission_rate,
                    "future_close_yesterday_commission_rate": future_close_yesterday_commission_rate,
                    "future_close_today_commission_rate": future_close_today_commission_rate,
                    "future_slippage_ticks": future_slippage_ticks,
                    "future_product_overrides": (!future_product_overrides.is_empty()).then_some(future_product_overrides),
                    "slippage_bps": slippage_bps,
                    "slippage_ticks": slippage_ticks,
                    "etf_slippage_bps": etf_slippage_bps,
                    "etf_slippage_ticks": etf_slippage_ticks,
                    "money_market_etf_slippage_bps": money_market_etf_slippage_bps,
                    "money_market_etf_slippage_ticks": money_market_etf_slippage_ticks,
                    "holdings_attribution": holdings_attribution || phase_sweep.is_some(),
                    "risk_free_rate": risk_free_rate,
                    "tags": (!tag.is_empty()).then_some(tag),
                    "note": note
                }));
                let body = compact(json!({
                    "strategy":strategy,
                    "strategy_build_id":build_id,
                    "name":name,
                    "request":request
                }));
                if let Some(count) = phase_sweep {
                    let records = c.post(&tasks, json!({"phase_sweep":count,"experiment":body}))?;
                    return phase::collect(c, &tasks, &runs, records, count, !no_wait);
                }
                let task = c.post(&tasks, body)?;
                if no_wait {
                    return Ok(task);
                }
                let task_id = task["task_id"]
                    .as_i64()
                    .or_else(|| task["id"].as_i64())
                    .ok_or("missing task_id in backtest task response")?;
                let result = c.poll_task(task_id, |c, _| c.get(&format!("{tasks}/{task_id}")))?;
                let run_id = result["run_id"].as_i64().ok_or("missing backtest run_id")?;
                detail(run_id)
            }
            Self::Wait { task_id } => {
                let result = c.poll_task(task_id, |c, _| c.get(&format!("{tasks}/{task_id}")))?;
                let run_id = result["run_id"].as_i64().ok_or("missing backtest run_id")?;
                detail(run_id)
            }
            Self::List {
                segment,
                tag,
                strategy,
                factor,
                sort,
                q,
                expand_phases,
                include_archived,
                limit,
            } => {
                let tag_param = (!tag.is_empty()).then(|| tag.join(","));
                let path = if expand_phases {
                    runs.clone()
                } else {
                    format!("{runs}/experiments")
                };
                c.get(&query(
                    &path,
                    json!({
                        "segment_seq": segment,
                        "tag": tag_param,
                        "strategy": strategy,
                        "factor": factor,
                        "sort": sort.map(|s| s.as_str()),
                        "q": q,
                        "include_archived": include_archived.then_some(true),
                        "limit": limit,
                    }),
                ))
            }
            Self::Show { target } => {
                let normalized = target.trim().strip_prefix('#').unwrap_or(target.trim());
                if !normalized.is_empty()
                    && normalized.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(run_id) = normalized.parse::<i64>()
                {
                    detail(run_id)
                } else {
                    let resolved = c.get(&format!("{runs}/resolve/{}", encode(&target)))?;
                    if resolved["kind"] == "single"
                        && let Some(run_id) = resolved["run"]["id"].as_i64()
                    {
                        detail(run_id)
                    } else {
                        Ok(resolved)
                    }
                }
            }
            Self::Report {
                target,
                monthly,
                cne5,
                benchmark,
                top_dd,
                format: _,
            } => {
                let normalized = target.trim().strip_prefix('#').unwrap_or(target.trim());
                if normalized.parse::<i64>().is_ok_and(|id| id <= 0) {
                    return Err(CliError::invalid_argument(format!(
                        "run_id must be positive: {target}"
                    ))
                    .into());
                }
                c.get(&query(
                    &format!("{runs}/report/{}", encode(&target)),
                    report::query_fields(monthly, top_dd, cne5, benchmark),
                ))
            }
            Self::Tag {
                target,
                add,
                remove,
                note,
            } => {
                if add.is_empty() && remove.is_empty() && note.is_none() {
                    return Err(CliError::invalid_argument(
                        "backtest tag requires --add, --remove, or --note",
                    )
                    .into());
                }
                let body = compact(json!({
                    "add_tags": add,
                    "remove_tags": remove,
                    "note": note,
                }));
                c.patch(&format!("{runs}/targets/{}/meta", encode(&target)), body)
            }
            Self::Archive { target } => c.patch(
                &format!("{runs}/targets/{}/meta", encode(&target)),
                json!({ "archived": true }),
            ),
            Self::Unarchive { target } => c.patch(
                &format!("{runs}/targets/{}/meta", encode(&target)),
                json!({ "archived": false }),
            ),
            Self::Compare {
                positional,
                targets,
                baseline,
                sort,
                format: _,
            } => {
                let all_targets = if !targets.is_empty() {
                    targets
                } else {
                    positional
                };
                if all_targets.is_empty() {
                    return Err(CliError::invalid_argument(
                        "backtest compare requires at least 2 targets or 1 phase-sweep group_id",
                    )
                    .into());
                }
                let compare_list = if all_targets.len() == 1 {
                    let group_id = &all_targets[0];
                    if group_id
                        .trim()
                        .strip_prefix('#')
                        .unwrap_or(group_id.trim())
                        .parse::<i64>()
                        .is_ok()
                    {
                        return Err(CliError::invalid_argument(
                            "backtest compare requires at least 2 targets (or 1 phase-sweep group_id)",
                        )
                        .into());
                    }
                    let group = c.get(&format!("{root}/backtest-groups/{}", encode(group_id)))?;
                    if group["completed"].as_bool() != Some(true) {
                        return Err(CliError::task_error(
                            "group_incomplete",
                            format!("backtest group {group_id} has incomplete phases"),
                            None,
                            None,
                        )
                        .into());
                    }
                    let run_ids: Vec<String> = group["run_ids"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_i64)
                        .map(|id| id.to_string())
                        .collect();
                    if run_ids.len() < 2 {
                        return Err(CliError::invalid_response(format!(
                            "backtest group {group_id} has fewer than 2 completed runs"
                        ))
                        .into());
                    }
                    run_ids
                } else {
                    for t in &all_targets {
                        let norm = t.trim().strip_prefix('#').unwrap_or(t.trim());
                        if let Ok(id) = norm.parse::<i64>()
                            && id <= 0
                        {
                            return Err(CliError::invalid_argument(format!(
                                "run_id must be positive: {t}"
                            ))
                            .into());
                        }
                    }
                    if let Some(b) = baseline.as_deref() {
                        let norm = b.trim().strip_prefix('#').unwrap_or(b.trim());
                        if let Ok(id) = norm.parse::<i64>()
                            && id <= 0
                        {
                            return Err(CliError::invalid_argument(format!(
                                "baseline run_id must be positive: {b}"
                            ))
                            .into());
                        }
                    }
                    all_targets
                };
                c.get(&query(
                    &format!("{runs}/compare-targets"),
                    json!({
                        "targets": compare_list.join(","),
                        "baseline": baseline,
                        "sort": sort.map(|s| s.as_str()),
                    }),
                ))
            }
            Self::Sweep {
                strategy,
                build_id,
                name,
                factor,
                param,
                start,
                end,
                cash,
                subportfolio,
                future_margin_rate,
                future_maintenance_margin_rate,
                future_open_commission_rate,
                future_close_yesterday_commission_rate,
                future_close_today_commission_rate,
                future_slippage_ticks,
                future_margin,
                future_commission,
                slippage_bps,
                slippage_ticks,
                etf_slippage_bps,
                etf_slippage_ticks,
                money_market_etf_slippage_bps,
                money_market_etf_slippage_ticks,
                risk_free_rate,
                holdings_attribution,
                grid,
                cases,
                dry_run,
                yes,
                max_concurrency,
                baseline,
            } => sweep::run_sweep(
                c,
                sweep::SweepSpec {
                    strategy,
                    build_id,
                    name,
                    factor,
                    param,
                    start,
                    end,
                    cash,
                    subportfolio,
                    future_margin_rate,
                    future_maintenance_margin_rate,
                    future_open_commission_rate,
                    future_close_yesterday_commission_rate,
                    future_close_today_commission_rate,
                    future_slippage_ticks,
                    future_margin,
                    future_commission,
                    slippage_bps,
                    slippage_ticks,
                    etf_slippage_bps,
                    etf_slippage_ticks,
                    money_market_etf_slippage_bps,
                    money_market_etf_slippage_ticks,
                    risk_free_rate,
                    holdings_attribution,
                    grid,
                    cases_file: cases,
                    dry_run,
                    yes,
                    max_concurrency,
                    baseline,
                },
            ),
            Self::Trades {
                run_id,
                q,
                side,
                limit,
                offset,
            } => c.get(&query(
                &format!("{runs}/{run_id}/trades"),
                json!({
                    "q": q,
                    "side": side.map(|s| s.as_str()),
                    "limit": limit,
                    "offset": offset
                }),
            )),
            Self::Logs {
                run_id,
                offset,
                limit,
            } => c.get(&query(
                &format!("{runs}/{run_id}/logs"),
                json!({ "offset": offset, "limit": limit }),
            )),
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
            Self::Replay {
                source_run_ids,
                wait,
            } => {
                let holdout_root = format!("{root}/holdout-backtests");
                let submitted =
                    c.post(&holdout_root, json!({ "source_run_ids": source_run_ids }))?;
                if !wait {
                    return Ok(submitted);
                }
                let task_list = submitted["tasks"]
                    .as_array()
                    .ok_or("missing tasks array in replay response")?;
                let mut holdout_ids = Vec::with_capacity(task_list.len());
                for item in task_list {
                    let tid = id(item, "id")?;
                    let done = c.poll(&format!("{tasks}/{tid}"), item.clone())?;
                    let rid = done["run_id"]
                        .as_i64()
                        .ok_or("missing backtest run_id on completed holdout replay")?;
                    holdout_ids.push(rid);
                }
                let mut items = Vec::with_capacity(holdout_ids.len());
                for rid in holdout_ids {
                    let pair = c.get(&format!("{holdout_root}/{rid}"))?;
                    items.push(json!({
                        "holdout": pair["holdout"]["summary"],
                        "upstream": pair["upstream"]["summary"],
                        "build_seq": pair["holdout"]["build_seq"],
                    }));
                }
                Ok(json!({
                    "total": items.len(),
                    "items": items,
                }))
            }
            Self::HoldoutList {
                strategy_id,
                q,
                sort,
                order,
                limit,
            } => c.get(&query(
                &format!("{root}/holdout-backtests"),
                json!({
                    "strategy_id": strategy_id,
                    "q": q,
                    "sort": sort.map(|s| s.as_str()),
                    "order": order.map(|o| o.as_str()),
                    "limit": limit,
                }),
            )),
        }
    }
}

#[allow(clippy::float_arithmetic)]
fn fmt_pct_summary(m: &Value, signed: bool) -> String {
    let Some(mean) = m["mean"].as_f64() else {
        return "—".into();
    };
    let count = m["count"].as_u64().unwrap_or(1);
    let pct = mean * 100.0;
    if count > 1
        && let Some(std) = m["stddev"].as_f64()
    {
        if signed {
            format!("{pct:+.1}±{:.1}%", std * 100.0)
        } else {
            format!("{pct:.1}±{:.1}%", std * 100.0)
        }
    } else if signed {
        format!("{pct:+.1}%")
    } else {
        format!("{pct:.1}%")
    }
}

fn fmt_num_summary(m: &Value, decimals: usize) -> String {
    let Some(mean) = m["mean"].as_f64() else {
        return "—".into();
    };
    let count = m["count"].as_u64().unwrap_or(1);
    if count > 1
        && let Some(std) = m["stddev"].as_f64()
    {
        format!("{mean:.decimals$}±{std:.decimals$}")
    } else {
        format!("{mean:.decimals$}")
    }
}

fn fmt_row_id(row: &Value) -> String {
    if row["kind"] == "phase_group" {
        let gid = row["id"].as_str().unwrap_or("—");
        format!("g:{}", &gid[..gid.len().min(8)])
    } else {
        format!("#{}", row["id"].as_str().unwrap_or("—"))
    }
}

fn fmt_tags(v: &Value) -> String {
    let Some(arr) = v.as_array() else {
        return "—".into();
    };
    let tags: Vec<&str> = arr.iter().filter_map(Value::as_str).collect();
    if tags.is_empty() {
        "—".into()
    } else {
        tags.join(",")
    }
}

pub fn experiments_table(v: &Value) -> String {
    use std::fmt::Write;
    let Some(items) = v["items"].as_array() else {
        return format!("{v:#}\n");
    };
    if items.is_empty() {
        return "No experiments found.\n".into();
    }
    let mut out = format!(
        "{:<11} {:<24} {:<14} {:<7} {:<13} {:<12} {:<11} {:<8} {}\n",
        "ID", "NAME", "TAGS", "PHASES", "CAGR", "SHARPE", "MAXDD", "CALMAR", "CAP(万)"
    );
    for row in items {
        let id = fmt_row_id(row);
        let mut name: String = row["name"]
            .as_str()
            .unwrap_or("—")
            .chars()
            .take(24)
            .collect();
        if row["archived_at"].is_string() && !name.starts_with("[A]") {
            name = format!("[A]{}", name.chars().take(21).collect::<String>());
        }
        let tags: String = fmt_tags(&row["tags"]).chars().take(14).collect();
        let done = row["phases_completed"].as_u64().unwrap_or(1);
        let exp = row["phases_expected"].as_u64().unwrap_or(1);
        let phases = if row["kind"] == "phase_group" {
            format!("{done}/{exp}")
        } else {
            "1".into()
        };
        let cap = row["capacity_wan"]
            .as_f64()
            .map_or_else(|| "—".into(), |c| format!("{c:.0}"));
        let _ = writeln!(
            out,
            "{id:<11} {name:<24} {tags:<14} {phases:<7} {:<13} {:<12} {:<11} {:<8} {cap}",
            fmt_pct_summary(&row["cagr"], true),
            fmt_num_summary(&row["sharpe"], 2),
            fmt_pct_summary(&row["max_drawdown"], false),
            fmt_num_summary(&row["calmar"], 2),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn backtest_cli_id_semantics_and_bounds() {
        assert!(Cli::try_parse_from(["qsuite", "backtest", "logs"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "logs", "5", "--run-id", "7"]).is_err());
        assert!(
            Cli::try_parse_from([
                "qsuite", "backtest", "logs", "5", "--offset", "10", "--limit", "50"
            ])
            .is_ok()
        );
        assert!(Cli::try_parse_from(["qsuite", "backtest", "tasks"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "cancel", "5"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "report", "42"]).is_ok());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "report", "ps_abc"]).is_ok());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "compare", "ps_abc"]).is_ok());
        assert!(
            Cli::try_parse_from([
                "qsuite", "backtest", "compare", "1", "2", "--sort", "sharpe"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from(["qsuite", "backtest", "compare", "1", "2", "--legacy-array"])
                .is_err()
        );
        assert!(Cli::try_parse_from(["qsuite", "backtest", "wait", "9"]).is_ok());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "list", "--limit", "0"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "list", "--limit", "201"]).is_err());
        assert!(Cli::try_parse_from(["qsuite", "tasks", "wait", "9"]).is_ok());
        assert!(Cli::try_parse_from(["qsuite", "tasks", "logs", "9"]).is_ok());
        assert!(Cli::try_parse_from(["qsuite", "backtest", "replay"]).is_err());
        assert!(
            Cli::try_parse_from(["qsuite", "backtest", "replay", "186", "191", "--wait"]).is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "backtest",
                "holdout-list",
                "--sort",
                "sharpe",
                "--order",
                "desc"
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "qsuite",
                "study",
                "holdout-eval",
                "--role",
                "models",
                "--wait"
            ])
            .is_ok()
        );
    }

    #[test]
    fn holdout_pairs_table_formats_rows_and_empty_state() {
        assert_eq!(
            holdout_pairs_table(&json!({"items": []})),
            "No holdout backtest audits found.\n"
        );
        let rendered = holdout_pairs_table(&json!({
            "items": [{
                "build_seq": 4,
                "upstream": {
                    "id": 186,
                    "name": "top40_base",
                    "strategy_name": "csi300_opt",
                    "metrics": {
                        "annualized_excess_return": 0.192,
                        "sharpe": 1.84,
                        "max_drawdown": 0.086
                    }
                },
                "holdout": {
                    "id": 214,
                    "name": "top40_base [样本外]",
                    "strategy_name": "csi300_opt",
                    "metrics": {
                        "annualized_excess_return": 0.156,
                        "sharpe": 1.68,
                        "max_drawdown": 0.079
                    }
                }
            }]
        }));
        assert!(rendered.contains("HOLDOUT"), "{rendered}");
        assert!(rendered.contains("214"), "{rendered}");
        assert!(rendered.contains("186"), "{rendered}");
        assert!(rendered.contains("csi300_opt v4"), "{rendered}");
        assert!(rendered.contains("+15.60%"), "{rendered}");
    }

    #[test]
    fn experiments_report_and_compare_targets_tables_format_all_variants() {
        assert_eq!(
            experiments_table(&json!({"items": []})),
            "No experiments found.\n"
        );
        assert!(experiments_table(&json!({"unexpected": 1})).contains("unexpected"));

        let exp = experiments_table(&json!({
            "items": [
                {
                    "kind": "phase_group",
                    "id": "abcdef0123456789abcdef0123456789",
                    "group_id": "abcdef0123456789abcdef0123456789",
                    "name": "r18c_group_name_very_long",
                    "tags": ["r18", "winner"],
                    "archived_at": "2026-01-01T00:00:00Z",
                    "phases_completed": 2,
                    "phases_expected": 3,
                    "cagr": {"count": 2, "mean": 0.25, "stddev": 0.03},
                    "sharpe": {"count": 2, "mean": 1.85, "stddev": 0.22},
                    "max_drawdown": {"count": 2, "mean": 0.12, "stddev": 0.02},
                    "calmar": {"count": 2, "mean": 2.08, "stddev": 0.31},
                    "capacity_wan": 4500.0
                },
                {
                    "kind": "single",
                    "id": "12",
                    "run_id": 12,
                    "name": "solo_best",
                    "tags": [],
                    "phases_completed": 1,
                    "phases_expected": 1,
                    "cagr": {"count": 1, "mean": 0.40},
                    "sharpe": {"count": 1, "mean": 3.10},
                    "max_drawdown": {"count": 1, "mean": 0.05},
                    "calmar": {"count": 0},
                    "capacity_wan": null
                }
            ]
        }));
        assert!(exp.contains("g:abcdef01"));
        assert!(exp.contains("[A]"));
        assert!(exp.contains("2/3"));
        assert!(exp.contains("+25.0±3.0%"));
        assert!(exp.contains("12.0±2.0%"));
        assert!(exp.contains("4500"));
        assert!(exp.contains("#12"));
        assert!(exp.contains("solo_best"));
        assert!(exp.contains("—"));

        assert!(report_table(&json!({"not_summary": 1})).contains("not_summary"));
        let rep = report_table(&json!({
            "kind": "group",
            "group_id": "abcdef0123456789",
            "summary": {
                "kind": "phase_group",
                "id": "abcdef0123456789",
                "group_id": "abcdef0123456789",
                "name": "r18c",
                "strategy_name": "strat_a",
                "segment_seq": 1,
                "start_date": "2024-01-02",
                "end_date": "2024-12-31",
                "tags": ["r18"],
                "note": "sweep note",
                "archived_at": "2026-01-02T00:00:00Z",
                "phases_completed": 2,
                "phases_expected": 2,
                "cagr": {"count": 2, "mean": 0.22, "stddev": 0.02},
                "sharpe": {"count": 2, "mean": 1.6, "stddev": 0.1},
                "max_drawdown": {"count": 2, "mean": 0.11, "stddev": 0.01},
                "calmar": {"count": 2, "mean": 2.0, "stddev": 0.2},
                "turnover": {"count": 1, "mean": 3.5},
                "capacity_wan": 5000.0
            },
            "phases": [
                {
                    "id": 10,
                    "name": "r18c-p00",
                    "phase_offset": 0,
                    "start_date": "2024-01-02",
                    "end_date": "2024-12-31",
                    "metrics": {"cagr": 0.20, "sharpe": 1.5, "max_drawdown": 0.10}
                }
            ]
        }));
        assert!(rep.contains("r18c"));
        assert!(rep.contains("sweep note"));
        assert!(rep.contains("p00"));
        assert!(rep.contains("#10"));

        let cmp = compare_targets_table(&json!({
            "baseline_name": "r18c",
            "baseline_id": "abcdef0123456789",
            "rows": [
                {
                    "kind": "phase_group",
                    "id": "abcdef0123456789",
                    "group_id": "abcdef0123456789",
                    "name": "r18c",
                    "is_baseline": true,
                    "phases_completed": 2,
                    "phases_expected": 2,
                    "cagr": {"count": 2, "mean": 0.20, "stddev": 0.02},
                    "sharpe": {"count": 2, "mean": 1.5, "stddev": 0.1},
                    "max_drawdown": {"count": 2, "mean": 0.10, "stddev": 0.01},
                    "delta": {"cagr": 0.0, "sharpe": 0.0}
                },
                {
                    "kind": "single",
                    "id": "12",
                    "run_id": 12,
                    "name": "solo_best",
                    "is_baseline": false,
                    "phases_completed": 1,
                    "phases_expected": 1,
                    "cagr": {"count": 1, "mean": 0.35},
                    "sharpe": {"count": 1, "mean": 2.4},
                    "max_drawdown": {"count": 1, "mean": 0.08},
                    "delta": {"cagr": 0.15, "sharpe": 0.9}
                }
            ],
            "warnings": ["segment mismatch"]
        }));
        assert!(cmp.contains("baseline: r18c"));
        assert!(cmp.contains("g:abcdef01*"));
        assert!(cmp.contains("#12"));
        assert!(cmp.contains("+35.0%"));
        assert!(cmp.contains("segment mismatch"));
    }

    #[test]
    fn parse_subportfolios_validates_format_kind_and_cash() {
        let parsed =
            parse_subportfolios(&["stock:8000000".into(), "index_futures:2000000".into()]).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0]["kind"], "stock");
        assert_eq!(parsed[0]["initial_cash"], "8000000");
        assert_eq!(parsed[1]["kind"], "index_futures");
        assert_eq!(parsed[1]["initial_cash"], "2000000");

        assert!(parse_subportfolios(&["stock".into()]).is_err());
        assert!(parse_subportfolios(&["bond:100".into()]).is_err());
        assert!(parse_subportfolios(&["stock:-10".into()]).is_err());
        assert!(parse_subportfolios(&["stock:".into()]).is_err());
    }
}
