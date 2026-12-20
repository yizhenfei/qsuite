use crate::{Client, Result, Value, json};

pub(super) fn collect(
    c: &Client,
    tasks: &str,
    runs: &str,
    records: Value,
    count: u8,
    wait: bool,
) -> Result<Value> {
    let members = records
        .as_array()
        .filter(|rows| rows.len() == count as usize)
        .ok_or("expected one task per phase")?;
    let first = &members[0]["request"]["phase"];
    let group = first["group_id"].as_str().ok_or("missing sweep group")?;
    let manifest = first["manifest_id"]
        .as_str()
        .ok_or("missing sweep manifest")?;
    let mut ids = Vec::new();
    for (k, member) in members.iter().enumerate() {
        let phase = &member["request"]["phase"];
        let task = member["id"].as_i64().ok_or("missing sweep task id")?;
        if phase["group_id"] != group
            || phase["manifest_id"] != manifest
            || phase["count"] != count
            || phase["offset"] != k
            || ids.contains(&task)
        {
            return Err("inconsistent phase task list".into());
        }
        ids.push(task);
    }
    if !wait {
        return Ok(json!({"group_id":group,"task_ids":ids,"tasks":members}));
    }
    let mut phases = Vec::new();
    for (k, &task_id) in ids.iter().enumerate() {
        let fetch = || -> Result<Value> {
            let task = c.poll(&format!("{tasks}/{task_id}"), members[k].clone())?;
            let run_id = task["run_id"].as_i64().ok_or("missing phase run_id")?;
            let summary = c.get(&format!("{runs}/{run_id}/summary"))?;
            let metrics = &summary["metrics"];
            if summary["id"] != run_id
                || summary["start_date"] != members[k]["request"]["start_date"]
                || summary["end_date"] != members[k]["request"]["end_date"]
                || !summary["holdings_attribution"].is_object()
            {
                return Err("inconsistent phase result".into());
            }
            Ok(json!({"offset":k,"task_id":task_id,"run_id":run_id,
                "start_date":summary["start_date"],"end_date":summary["end_date"],
                "trading_days":metrics["trading_days"],"cagr":metrics["annualized_return"],
                "sharpe_ratio":metrics["sharpe_ratio"],"max_drawdown":metrics["max_drawdown"],
                "calmar_ratio":metrics["calmar_ratio"],"annualized_turnover":metrics["annualized_turnover"],
                "holdings_attribution":summary["holdings_attribution"]}))
        };
        phases.push(fetch().map_err(|e| {
            format!("sweep {group}, offset {k}, task {task_id}, tasks {ids:?}: {e}")
        })?);
    }
    if phases
        .iter()
        .any(|row| row["trading_days"] != phases[0]["trading_days"])
    {
        return Err(format!("inconsistent sweep lengths for tasks {ids:?}").into());
    }
    Ok(json!({"group_id":group,"task_ids":ids,"phase_sweep_summary":summarize(phases)}))
}

#[expect(
    clippy::float_arithmetic,
    reason = "Population statistics of dimensionless return and risk metrics"
)]
fn summary_stats(rows: &[Value], key: &str) -> Value {
    let mut values = rows
        .iter()
        .enumerate()
        .filter_map(|(offset, row)| row[key].as_f64().map(|v| (offset, v)));
    let Some(first) = values.next() else {
        return json!({"count":0,"mean":null,"stddev":null,"min":null,"max":null,
            "min_offset":null,"max_offset":null,"spread":null});
    };
    let (mut low, mut high) = (first, first);
    let (mut n, mut mean, mut m2) = (1usize, first.1, 0.0);
    for pair in values {
        if pair.1 < low.1 {
            low = pair;
        }
        if pair.1 > high.1 {
            high = pair;
        }
        n += 1;
        let delta = pair.1 - mean;
        mean += delta / n as f64;
        m2 += delta * (pair.1 - mean);
    }
    json!({"count":n,"mean":mean,"stddev":(m2/n as f64).sqrt(),
        "min":low.1,"max":high.1,"min_offset":low.0,"max_offset":high.0,"spread":high.1-low.1})
}

fn summarize(rows: Vec<Value>) -> Value {
    let mut stats = json!({});
    for key in [
        "cagr",
        "sharpe_ratio",
        "max_drawdown",
        "calmar_ratio",
        "annualized_turnover",
    ] {
        stats[key] = summary_stats(&rows, key);
    }
    json!({"phases":rows, "statistics":stats,"best_phase":stats["cagr"]["max_offset"],
        "worst_phase":stats["cagr"]["min_offset"],"cagr_spread":stats["cagr"]["spread"],
        "sharpe_spread":stats["sharpe_ratio"]["spread"]})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn population_statistics_skip_missing_and_break_ties_by_offset() {
        let rows = (1..=5)
            .map(|i| json!({"cagr":i,"sharpe_ratio":if i>1 {Some(2)}else{None}}))
            .collect();
        let report = summarize(rows);
        assert_eq!(report["cagr_spread"], 4.0);
        assert_eq!(report["best_phase"], 4);
        assert_eq!(report["worst_phase"], 0);
        assert_eq!(report["statistics"]["cagr"]["mean"], 3.0);
        assert_eq!(report["statistics"]["cagr"]["stddev"], 2_f64.sqrt());
        assert_eq!(report["statistics"]["sharpe_ratio"]["count"], 4);
        assert_eq!(report["statistics"]["sharpe_ratio"]["max_offset"], 1);
        assert_eq!(report["sharpe_spread"], 0.0);
        assert!(report["statistics"]["calmar_ratio"]["mean"].is_null());
    }
}
