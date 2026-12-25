use super::{Result, Value, decimal_parts, json};
use std::fmt::Write;

pub(super) const METRICS: [&str; 12] = [
    "cagr",
    "sharpe",
    "sortino",
    "volatility",
    "max_drawdown",
    "calmar",
    "turnover",
    "cost_ratio",
    "utilization",
    "capacity_wan",
    "trade_win_rate",
    "trades_per_year",
];

fn warnings(a: &Value, b: &Value) -> Vec<String> {
    let mut warnings = Vec::new();
    let numeric = |v: &Value| match v {
        Value::String(s) => decimal_parts(s),
        Value::Number(n) => decimal_parts(&n.to_string()),
        _ => None,
    };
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
            _ => numeric(left).zip(numeric(right)).map(|(x, y)| x == y),
        };
        match same {
            Some(true) => {}
            Some(false) => warnings.push(format!("{field} differs (A={left}, B={right})")),
            None => warnings.push(format!("{field} unknown (A={left}, B={right})")),
        }
    }
    for field in [
        "etf_slippage_bps",
        "etf_slippage_ticks",
        "money_market_etf_slippage_bps",
        "money_market_etf_slippage_ticks",
        "future_margin_rate",
        "future_maintenance_margin_rate",
        "future_open_commission_rate",
        "future_close_yesterday_commission_rate",
        "future_close_today_commission_rate",
        "future_slippage_ticks",
    ] {
        let (left, right) = (&a[field], &b[field]);
        match (left.is_null(), right.is_null()) {
            (true, true) => {}
            (true, false) | (false, true) => {
                warnings.push(format!("{field} differs (A={left}, B={right})"));
            }
            (false, false) => match numeric(left).zip(numeric(right)).map(|(x, y)| x == y) {
                Some(true) => {}
                Some(false) => warnings.push(format!("{field} differs (A={left}, B={right})")),
                None => warnings.push(format!("{field} unknown (A={left}, B={right})")),
            },
        }
    }
    for field in ["subportfolios", "future_product_overrides"] {
        let (left, right) = (&a[field], &b[field]);
        match (left.is_null(), right.is_null()) {
            (true, true) => {}
            _ if left != right => warnings.push(format!("{field} differs (A={left}, B={right})")),
            _ => {}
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

#[cfg(test)]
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

fn multi_warnings(base: &Value, cand: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for field in ["segment_seq", "start_date", "end_date"] {
        let (left, right) = (&base[field], &cand[field]);
        if left.is_null() || right.is_null() {
            out.push(format!("{field} unknown (baseline={left}, run={right})"));
        } else if left != right {
            out.push(format!("{field} differs (baseline={left}, run={right})"));
        }
    }
    out.extend(warnings(&base["config"], &cand["config"]));
    out
}

pub(super) fn multi_comparison(
    summaries: Value,
    run_ids: &[i64],
    baseline_id: i64,
    sort_metric: Option<&str>,
) -> Result<Value> {
    use std::collections::{HashMap, HashSet};
    if !(2..=257).contains(&run_ids.len()) {
        return Err("multi-run comparison requires 2 to 257 distinct run IDs".into());
    }
    let unique: HashSet<i64> = run_ids.iter().copied().collect();
    if unique.len() != run_ids.len() {
        return Err("multi-run comparison requires distinct run IDs".into());
    }
    if !unique.contains(&baseline_id) {
        return Err(format!("baseline run {baseline_id} must be included in run IDs").into());
    }
    if let Some(metric) = sort_metric
        && !METRICS.contains(&metric)
    {
        return Err(format!("unknown sort metric: {metric}").into());
    }
    let arr = summaries
        .as_array()
        .ok_or("expected JSON array from backtest summaries endpoint")?;
    let mut by_id = HashMap::with_capacity(arr.len());
    for item in arr {
        let id = item["id"].as_i64().ok_or("summary item missing id")?;
        by_id.insert(id, item);
    }
    let base = by_id
        .get(&baseline_id)
        .copied()
        .ok_or_else(|| format!("missing baseline summary for run {baseline_id}"))?;
    let base_study = &base["study_id"];
    let mut rows = Vec::with_capacity(run_ids.len());
    let mut all_warnings = Vec::new();
    for &id in run_ids {
        let item = by_id
            .get(&id)
            .copied()
            .ok_or_else(|| format!("missing summary for run {id}"))?;
        if &item["study_id"] != base_study {
            return Err("cannot compare runs from different studies".into());
        }
        let mut differences = json!({});
        for key in METRICS {
            differences[key] = json!(delta(&base["metrics"][key], &item["metrics"][key]));
        }
        let row_warnings = if id == baseline_id {
            Vec::new()
        } else {
            let w = multi_warnings(base, item);
            for msg in &w {
                all_warnings.push(format!("run {id}: {msg}"));
            }
            w
        };
        rows.push(json!({
            "run_id": id,
            "task_id": item["task_id"],
            "name": item["name"],
            "strategy_name": item["strategy_name"],
            "segment_seq": item["segment_seq"],
            "start_date": item["start_date"],
            "end_date": item["end_date"],
            "is_baseline": id == baseline_id,
            "metrics": item["metrics"],
            "delta": differences,
            "warnings": row_warnings,
        }));
    }
    if let Some(metric) = sort_metric {
        rows.sort_by(|a, b| {
            let va = a["metrics"][metric].as_f64().filter(|n| n.is_finite());
            let vb = b["metrics"][metric].as_f64().filter(|n| n.is_finite());
            match (va, vb) {
                (Some(x), Some(y)) => y.total_cmp(&x),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => std::cmp::Ordering::Equal,
            }
        });
    }
    Ok(json!({
        "baseline_id": baseline_id,
        "rows": rows,
        "warnings": all_warnings,
    }))
}

pub fn multi_table(report: &Value) -> String {
    let baseline_id = report["baseline_id"].as_i64().unwrap_or_default();
    let mut out = format!(
        "baseline: {baseline_id}\n{:<8} {:<18} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12}\n",
        "RUN", "NAME", "ANN_RET", "d_RET", "SHARPE", "d_SHARPE", "MAX_DD", "d_MAX_DD"
    );
    let fmt_num = |v: &Value| {
        v.as_f64()
            .map_or_else(|| "—".to_owned(), |n| format!("{n:.6}"))
    };
    let fmt_name = |v: &Value| {
        v.as_str()
            .map_or_else(|| "—".to_owned(), |s| s.chars().take(18).collect())
    };
    for row in report["rows"].as_array().into_iter().flatten() {
        let marker = if row["is_baseline"].as_bool() == Some(true) {
            "*"
        } else {
            ""
        };
        let _ = writeln!(
            out,
            "{:<8} {:<18} {:>12} {:>12} {:>12} {:>12} {:>12} {:>12}",
            format!("{}{marker}", row["run_id"]),
            fmt_name(&row["name"]),
            fmt_num(&row["metrics"]["cagr"]),
            fmt_num(&row["delta"]["cagr"]),
            fmt_num(&row["metrics"]["sharpe"]),
            fmt_num(&row["delta"]["sharpe"]),
            fmt_num(&row["metrics"]["max_drawdown"]),
            fmt_num(&row["delta"]["max_drawdown"]),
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
            {"summary":{"id":9,"study_id":3,"config":config,"metrics":{"cagr":0.25,"calmar":2}}},
            {"summary":{"id":5,"study_id":3,"config":config,"metrics":{"cagr":0.5}}}
        ]);
        rows[0]["summary"]["config"]["slippage_bps"] = json!("15");
        let forward = comparison(rows.clone(), 5, 9).unwrap();
        assert_eq!(forward["items"][0]["summary"]["id"], 5);
        assert_eq!(forward["warnings"], json!([]));
        assert_eq!(forward["delta"].as_object().unwrap().len(), METRICS.len());
        assert_eq!(forward["delta"]["cagr"], -0.25);
        assert!(forward["delta"]["calmar"].is_null());
        rows[0]["summary"]["config"]["risk_free_rate"] = json!("0");
        rows[0]["summary"]["config"]["slippage_limit_policy"] = Value::Null;
        let reversed = comparison(rows.clone(), 9, 5).unwrap();
        assert_eq!(reversed["delta"]["cagr"], 0.25);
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

    #[test]
    fn multi_comparison_computes_deltas_warnings_and_stable_desc_sort() {
        let cfg = json!({"slippage_bps":"10","slippage_ticks":0,"risk_free_rate":"0.02",
            "slippage_limit_policy":"clamp","risk_free_daily_method":"simple_252"});
        let mut cfg_diff = cfg.clone();
        cfg_diff["slippage_bps"] = json!("20");
        let summaries = json!([
            {"id":1,"study_id":3,"task_id":11,"name":"base","strategy_name":"s","segment_seq":1,"start_date":"2020-01-01","end_date":"2024-12-31","config":cfg,"metrics":{"cagr":0.10,"sharpe":1.0}},
            {"id":2,"study_id":3,"task_id":12,"name":"null_ret","strategy_name":"s","segment_seq":1,"start_date":"2020-01-01","end_date":"2024-12-31","config":cfg,"metrics":{}},
            {"id":3,"study_id":3,"task_id":13,"name":"best","strategy_name":"s","segment_seq":1,"start_date":"2020-01-01","end_date":"2024-12-31","config":cfg_diff,"metrics":{"cagr":0.30,"sharpe":1.5}},
            {"id":4,"study_id":3,"task_id":14,"name":"tie_a","strategy_name":"s","segment_seq":2,"start_date":"2020-01-01","end_date":"2024-12-31","config":cfg,"metrics":{"cagr":0.20,"sharpe":1.2}},
            {"id":5,"study_id":3,"task_id":15,"name":"tie_b","strategy_name":"s","segment_seq":1,"start_date":"2020-01-01","end_date":"2024-12-31","config":cfg,"metrics":{"cagr":0.20,"sharpe":1.1}},
        ]);
        let report =
            multi_comparison(summaries.clone(), &[1, 2, 3, 4, 5], 1, Some("cagr")).unwrap();
        let order: Vec<i64> = report["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["run_id"].as_i64().unwrap())
            .collect();
        // Best first, stable ties preserve input order (4 before 5), base next, null last.
        assert_eq!(order, vec![3, 4, 5, 1, 2]);
        assert_eq!(report["baseline_id"], 1);
        let r3 = &report["rows"][0];
        assert!((r3["delta"]["cagr"].as_f64().unwrap() - 0.20).abs() < 1e-12);
        assert!(
            r3["warnings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w.as_str().unwrap().contains("slippage_bps differs"))
        );
        let r4 = &report["rows"][1];
        assert!(
            r4["warnings"]
                .as_array()
                .unwrap()
                .iter()
                .any(|w| w.as_str().unwrap().contains("segment_seq differs"))
        );
        let text = multi_table(&report);
        assert!(text.contains("baseline: 1"), "{text}");
        assert!(text.contains("1*"), "{text}");
        assert!(text.contains("slippage_bps differs"), "{text}");

        assert!(multi_comparison(summaries.clone(), &[1, 2], 99, None).is_err());
        assert!(multi_comparison(summaries.clone(), &[1, 1], 1, None).is_err());
        assert!(multi_comparison(summaries, &[1, 2], 1, Some("bad_metric")).is_err());
    }

    #[test]
    fn optional_etf_slippage_warnings_ignore_both_absent_and_flag_mismatch() {
        let base = json!({"slippage_bps":"15","slippage_ticks":0,"risk_free_rate":"0.02",
            "slippage_limit_policy":"clamp","risk_free_daily_method":"simple_252"});
        assert!(warnings(&base, &base).is_empty());

        let mut eq_a = base.clone();
        let mut eq_b = base.clone();
        eq_a["etf_slippage_bps"] = json!("1.5");
        eq_b["etf_slippage_bps"] = json!("1.50");
        assert!(warnings(&eq_a, &eq_b).is_empty());

        let mut one_set = base.clone();
        one_set["etf_slippage_bps"] = json!("1.5");
        let w = warnings(&base, &one_set);
        assert!(
            w.iter().any(|m| m.contains("etf_slippage_bps differs")),
            "{w:?}"
        );

        let mut diff = eq_a.clone();
        diff["etf_slippage_bps"] = json!("2.0");
        let w = warnings(&eq_a, &diff);
        assert!(
            w.iter().any(|m| m.contains("etf_slippage_bps differs")),
            "{w:?}"
        );

        let mut bad = eq_a.clone();
        bad["money_market_etf_slippage_bps"] = json!("oops");
        eq_a["money_market_etf_slippage_bps"] = json!("0.1");
        let w = warnings(&eq_a, &bad);
        assert!(
            w.iter()
                .any(|m| m.contains("money_market_etf_slippage_bps unknown")),
            "{w:?}"
        );
    }

    #[test]
    fn futures_config_warnings_flag_scalar_and_override_differences() {
        let base = json!({"slippage_bps":"0","slippage_ticks":0,"risk_free_rate":"0",
            "slippage_limit_policy":"clamp","risk_free_daily_method":"simple_252"});
        let mut a = base.clone();
        a["subportfolios"] = json!([{"kind":"cffex_futures","initial_cash":"1000000"}]);
        a["future_margin_rate"] = json!("0.12");
        a["future_product_overrides"] = json!({"T":{"margin_rate":"0.04"}});
        assert!(warnings(&a, &a).is_empty());

        let mut b = a.clone();
        b["future_margin_rate"] = json!("0.15");
        b["future_product_overrides"] = json!({"T":{"margin_rate":"0.05"}});
        let w = warnings(&a, &b);
        assert!(w.iter().any(|m| m.contains("future_margin_rate differs")));
        assert!(
            w.iter()
                .any(|m| m.contains("future_product_overrides differs"))
        );

        let w_absent = warnings(&base, &a);
        assert!(w_absent.iter().any(|m| m.contains("subportfolios differs")));
    }
}
