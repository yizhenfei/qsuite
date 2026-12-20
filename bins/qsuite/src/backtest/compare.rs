use super::{Result, Value, decimal_parts, json};
use std::fmt::Write;

const METRICS: [&str; 9] = [
    "annualized_return",
    "sharpe_ratio",
    "max_drawdown",
    "calmar_ratio",
    "annualized_turnover",
    "avg_utilization",
    "trade_win_rate",
    "trades_per_year",
    "total_cost_ratio",
];

fn warnings(a: &Value, b: &Value) -> Vec<String> {
    let mut warnings = Vec::new();
    for field in [
        "slippage_bps",
        "slippage_ticks",
        "risk_free_rate",
        "slippage_limit_policy",
        "risk_free_daily_method",
    ] {
        let (left, right) = (&a[field], &b[field]);
        let same = match field {
            "slippage_limit_policy" | "risk_free_daily_method" => {
                left.as_str().zip(right.as_str()).map(|(x, y)| x == y)
            }
            _ => {
                let numeric = |v: &Value| match v {
                    Value::String(s) => decimal_parts(s),
                    Value::Number(n) => decimal_parts(&n.to_string()),
                    _ => None,
                };
                numeric(left).zip(numeric(right)).map(|(x, y)| x == y)
            }
        };
        match same {
            Some(true) => {}
            Some(false) => warnings.push(format!("{field} differs (A={left}, B={right})")),
            None => warnings.push(format!("{field} unknown (A={left}, B={right})")),
        }
    }
    warnings
}

#[expect(
    clippy::float_arithmetic,
    reason = "Compare dimensionless report metrics only"
)]
fn delta(a: &Value, b: &Value) -> Option<f64> {
    let difference = b.as_f64()? - a.as_f64()?;
    difference.is_finite().then_some(difference)
}

pub(super) fn comparison(mut items: Value, a: i64, b: i64) -> Result<Value> {
    let rows = items
        .as_array_mut()
        .filter(|v| v.len() == 2)
        .ok_or("expected two backtests")?;
    if rows[0]["summary"]["id"].as_i64() == Some(b) {
        rows.swap(0, 1);
    }
    let (left, right) = (&rows[0]["summary"], &rows[1]["summary"]);
    if a == b || left["id"].as_i64() != Some(a) || right["id"].as_i64() != Some(b) {
        return Err("expected two distinct matching backtest ids".into());
    }
    if left["study_id"] != right["study_id"] {
        return Err("cannot compare runs from different studies".into());
    }
    let warnings = warnings(&left["config"], &right["config"]);
    let mut differences = json!({});
    for key in METRICS {
        differences[key] = json!(delta(&left["metrics"][key], &right["metrics"][key]));
    }
    let mut result = json!({"warnings": warnings});
    result["items"] = items;
    result["delta"] = differences;
    Ok(result)
}

pub fn table(report: &Value) -> String {
    let (a, b) = (
        &report["items"][0]["summary"],
        &report["items"][1]["summary"],
    );
    let mut out = format!(
        "{:<24} {:>16} {:>16} {:>16}\n",
        "metric",
        format!("A ({})", a["id"]),
        format!("B ({})", b["id"]),
        "delta (B-A)"
    );
    let display = |v: &Value| {
        v.as_f64()
            .map_or_else(|| "—".to_owned(), |n| format!("{n:.8}"))
    };
    for key in METRICS {
        let _ = writeln!(
            out,
            "{key:<24} {:>16} {:>16} {:>16}",
            display(&a["metrics"][key]),
            display(&b["metrics"][key]),
            display(&report["delta"][key])
        );
    }
    for warning in report["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let _ = writeln!(out, "warning: {warning}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_parameters_and_normalized_comparison() {
        use crate::backtest::{annual_rate, slippage};
        for bad in [
            "",
            ".",
            "NaN",
            "+-1",
            "1_0",
            "1e-3",
            "0.00000000000000000000000000001",
            "79228162514264337593543950336",
        ] {
            assert!(annual_rate(bad).is_err());
            assert!(slippage(bad).is_err());
        }
        assert!(annual_rate("-0.9").is_ok());
        assert!(annual_rate("-1").is_err());
        assert!(slippage("-0.001").is_err());
        assert!(slippage("9999.999").is_ok());
        assert!(slippage("10000").is_err());
        assert_eq!(decimal_parts("15"), decimal_parts("+15.00"));
    }

    #[test]
    fn comparison_orders_inputs_preserves_unknowns_and_identifies_mixed_costs() {
        let config = json!({"slippage_bps":"15.0","slippage_ticks":0,"risk_free_rate":"0.02",
            "slippage_limit_policy":"clamp","risk_free_daily_method":"simple_252"});
        let mut rows = json!([
            {"summary":{"id":9,"study_id":3,"config":config,"metrics":{"annualized_return":0.25,"calmar_ratio":2}}},
            {"summary":{"id":5,"study_id":3,"config":config,"metrics":{"annualized_return":0.5}}}
        ]);
        rows[0]["summary"]["config"]["slippage_bps"] = json!("15");
        let forward = comparison(rows.clone(), 5, 9).unwrap();
        assert_eq!(forward["items"][0]["summary"]["id"], 5);
        assert_eq!(forward["warnings"], json!([]));
        assert_eq!(forward["delta"].as_object().unwrap().len(), 9);
        assert_eq!(forward["delta"]["annualized_return"], -0.25);
        assert!(forward["delta"]["calmar_ratio"].is_null());
        rows[0]["summary"]["config"]["risk_free_rate"] = json!("0");
        rows[0]["summary"]["config"]["slippage_limit_policy"] = Value::Null;
        let reversed = comparison(rows.clone(), 9, 5).unwrap();
        assert_eq!(reversed["delta"]["annualized_return"], 0.25);
        let text = table(&reversed);
        for label in [
            "A (9)",
            "B (5)",
            "delta (B-A)",
            "0.25000000",
            "risk_free_rate differs",
            "slippage_limit_policy unknown",
            "—",
        ] {
            assert!(text.contains(label), "{text}");
        }
        assert!(comparison(rows.clone(), 5, 6).is_err());
        assert!(comparison(rows.clone(), 5, 5).is_err());
        rows[0]["summary"]["study_id"] = json!(4);
        assert!(comparison(rows, 9, 5).is_err());
    }
}
