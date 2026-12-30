use serde_json::Value;

fn period_value(raw: &str, count: bool) -> Result<Value, String> {
    let error = if count {
        "expected a non-negative integer, null or inherit"
    } else {
        "expected a ratio in [0, 1], null or inherit"
    };
    match raw {
        "inherit" => Ok(Value::from(raw)),
        "null" => Ok(Value::Null),
        _ => {
            let number = raw.parse::<serde_json::Number>().map_err(|_| error)?;
            let valid = if count {
                number.as_i64().is_some_and(|n| n >= 0)
            } else {
                number.as_f64().is_some_and(|v| (0.0..=1.0).contains(&v))
            };
            valid
                .then_some(Value::Number(number))
                .ok_or_else(|| error.to_owned())
        }
    }
}

fn parse_periods(raw: &str) -> Result<Value, String> {
    period_value(raw, true)
}

fn parse_ratio(raw: &str) -> Result<Value, String> {
    period_value(raw, false)
}

#[derive(clap::Args)]
pub struct PeriodGateArgs {
    /// Minimum valid IC periods after horizon sampling. Use null to disable or inherit for default.
    #[arg(long, value_parser = parse_periods, conflicts_with = "clear_min_ic_periods")]
    min_ic_periods: Option<Value>,
    /// Disable the minimum IC period check.
    #[arg(long)]
    clear_min_ic_periods: bool,
    /// Minimum fraction of profitable years [0,1], null or inherit.
    #[arg(long, value_parser = parse_ratio, conflicts_with = "clear_min_positive_year_ratio")]
    min_positive_year_ratio: Option<Value>,
    #[arg(long)]
    clear_min_positive_year_ratio: bool,
    /// Maximum share of positive annual PnL from one year [0,1], null or inherit.
    #[arg(long, value_parser = parse_ratio, conflicts_with = "clear_max_single_year_pnl_share")]
    max_single_year_pnl_share: Option<Value>,
    #[arg(long)]
    clear_max_single_year_pnl_share: bool,
    /// Minimum fraction of profitable months [0,1], null or inherit.
    #[arg(long, value_parser = parse_ratio, conflicts_with = "clear_min_positive_month_ratio")]
    min_positive_month_ratio: Option<Value>,
    #[arg(long)]
    clear_min_positive_month_ratio: bool,
    /// Maximum share of positive monthly PnL from one month [0,1], null or inherit.
    #[arg(long, value_parser = parse_ratio, conflicts_with = "clear_max_single_month_pnl_share")]
    max_single_month_pnl_share: Option<Value>,
    #[arg(long)]
    clear_max_single_month_pnl_share: bool,
}

impl PeriodGateArgs {
    /// Apply after compact() so explicit JSON null remains distinguishable from omission.
    pub(super) fn apply(self, mut body: Value, creating: bool) -> Value {
        for (key, value, clear) in [
            (
                "min_ic_periods",
                self.min_ic_periods,
                self.clear_min_ic_periods,
            ),
            (
                "min_positive_year_ratio",
                self.min_positive_year_ratio,
                self.clear_min_positive_year_ratio,
            ),
            (
                "max_single_year_pnl_share",
                self.max_single_year_pnl_share,
                self.clear_max_single_year_pnl_share,
            ),
            (
                "min_positive_month_ratio",
                self.min_positive_month_ratio,
                self.clear_min_positive_month_ratio,
            ),
            (
                "max_single_month_pnl_share",
                self.max_single_month_pnl_share,
                self.clear_max_single_month_pnl_share,
            ),
        ] {
            if let Some(value) = value.or_else(|| clear.then_some(Value::Null))
                && !(creating && value == "inherit")
            {
                body[key] = value;
            }
        }
        body
    }
}
