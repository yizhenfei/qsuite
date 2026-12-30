use super::{fmt_num_summary, fmt_pct_summary, fmt_row_id, fmt_tags};
use serde_json::{Value, json};
use std::fmt::Write;

mod cne5;

pub(super) fn query_fields(
    monthly: bool,
    top_dd: u8,
    cne5: bool,
    benchmark: Option<String>,
) -> Value {
    json!({
        "monthly": monthly.then_some(true),
        "top_dd": (top_dd != 5).then_some(top_dd),
        "cne5": cne5.then_some(true),
        "benchmark": benchmark,
    })
}

#[expect(
    clippy::float_arithmetic,
    reason = "Convert dimensionless return ratio to percentage for CLI display"
)]
fn fmt_pct(v: &Value, signed: bool) -> String {
    v.as_f64().map_or_else(
        || "—".into(),
        |x| {
            if signed {
                format!("{:+.2}%", x * 100.0)
            } else {
                format!("{:.2}%", x * 100.0)
            }
        },
    )
}

fn fmt_num(v: &Value, decimals: usize, signed: bool) -> String {
    v.as_f64().map_or_else(
        || "—".into(),
        |x| {
            if signed {
                format!("{x:+.decimals$}")
            } else {
                format!("{x:.decimals$}")
            }
        },
    )
}

fn fmt_opt_str(v: &Value) -> &str {
    v.as_str().unwrap_or("—")
}

fn fmt_cap(v: &Value) -> String {
    v.as_f64().map_or_else(|| "—".into(), |c| format!("{c:.0}"))
}

fn md_cell(s: &str) -> String {
    s.replace('|', "\\|").replace('\n', " ")
}

fn fmt_beta(v: &Value, code: &str) -> String {
    fmt_num(&v["index_exposures"][code]["beta"], 2, false)
}

pub fn report_table(v: &Value) -> String {
    render_report(v, false)
}

pub fn report_markdown(v: &Value) -> String {
    render_report(v, true)
}

fn render_report(v: &Value, md: bool) -> String {
    let summary = &v["summary"];
    if !summary.is_object() {
        return format!("{v:#}\n");
    }
    let mut out = String::new();
    let title = format!(
        "{}  {}  ({})",
        fmt_row_id(summary),
        summary["name"].as_str().unwrap_or("—"),
        summary["kind"].as_str().unwrap_or("—"),
    );
    if md {
        let _ = writeln!(out, "## {}\n", md_cell(&title));
    } else {
        let _ = writeln!(out, "{title}");
    }
    let bench = v["run"]["benchmark"]
        .as_str()
        .or_else(|| {
            v["phases"]
                .as_array()
                .and_then(|a| a.first())
                .and_then(|p| p["benchmark"].as_str())
        })
        .unwrap_or("—");
    let archived = if summary["archived_at"].is_string() {
        "yes"
    } else {
        "no"
    };
    let meta_line = format!(
        "strategy: {}  range: {}..{}  benchmark: {bench}  tags: {}  archived: {archived}",
        summary["strategy_name"].as_str().unwrap_or("—"),
        summary["start_date"].as_str().unwrap_or("—"),
        summary["end_date"].as_str().unwrap_or("—"),
        fmt_tags(&summary["tags"]),
    );
    let _ = writeln!(out, "{meta_line}");
    if let Some(note) = summary["note"].as_str() {
        let _ = writeln!(out, "note: {note}");
    }
    let b852 = fmt_beta(v, "000852.SH");
    let b300 = fmt_beta(v, "000300.SH");
    let _ = writeln!(
        out,
        "CAGR: {}  SHARPE: {}  MAXDD: {}  CALMAR: {}  CAP(万): {}  B_852: {b852}  B_300: {b300}",
        fmt_pct_summary(&summary["cagr"], true),
        fmt_num_summary(&summary["sharpe"], 2),
        fmt_pct_summary(&summary["max_drawdown"], false),
        fmt_num_summary(&summary["calmar"], 2),
        fmt_cap(&summary["capacity_wan"]),
    );
    if let Some(comp) = v.get("composite").filter(|c| c.is_object()) {
        let _ = writeln!(
            out,
            "composite(overlap_days={}): CAGR: {}  ANN_VOL: {}  SHARPE: {}  MAXDD: {}  CALMAR: {}  AVG_UTIL: {}",
            comp["overlap_days"].as_u64().unwrap_or(0),
            fmt_pct(&comp["cagr"], true),
            fmt_pct(&comp["ann_vol"], false),
            fmt_num(&comp["sharpe"], 2, false),
            fmt_pct(&comp["max_dd"], false),
            fmt_num(&comp["calmar"], 2, false),
            fmt_pct(&comp["avg_util"], false),
        );
    }
    for n in v["notices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let _ = writeln!(out, "notice: {n}");
    }

    if v["kind"] == "group"
        && let Some(phases) = v["phases"].as_array()
        && !phases.is_empty()
    {
        if md {
            let _ = writeln!(
                out,
                "\n### Phases\n\n| PHASE | RUN | NAME | DATES | CAGR | SHARPE | MAXDD |\n| --- | --- | --- | --- | --- | --- | --- |"
            );
        } else {
            let _ = writeln!(
                out,
                "\n{:<6} {:<8} {:<24} {:<22} {:<10} {:<10} {:<10}",
                "PHASE", "RUN", "NAME", "DATES", "CAGR", "SHARPE", "MAXDD"
            );
        }
        for p in phases {
            let offset = p["phase_offset"].as_u64().unwrap_or(0);
            let run_id = p["id"].as_i64().unwrap_or(0);
            let pname: String = p["name"].as_str().unwrap_or("—").chars().take(24).collect();
            let dates = format!(
                "{}..{}",
                p["start_date"].as_str().unwrap_or("—"),
                p["end_date"].as_str().unwrap_or("—")
            );
            let m = &p["metrics"];
            let cagr = fmt_pct_summary(&json!({"mean": m["cagr"]}), true);
            let sharpe = fmt_num(&m["sharpe"], 2, false);
            let mdd = fmt_pct_summary(&json!({"mean": m["max_drawdown"]}), false);
            if md {
                let _ = writeln!(
                    out,
                    "| p{offset:02} | #{run_id} | {} | {dates} | {cagr} | {sharpe} | {mdd} |",
                    md_cell(&pname)
                );
            } else {
                let _ = writeln!(
                    out,
                    "p{offset:02}    #{run_id:<7} {pname:<24} {dates:<22} {cagr:<10} {sharpe:<10} {mdd:<10}"
                );
            }
        }
    }

    if let Some(yearly) = v["yearly"].as_array()
        && !yearly.is_empty()
    {
        write_period_section(&mut out, "Yearly", "YEAR", yearly, md);
    }
    if let Some(monthly) = v["monthly"].as_array()
        && !monthly.is_empty()
    {
        write_period_section(&mut out, "Monthly", "MONTH", monthly, md);
    }
    if let Some(dds) = v["top_drawdowns"].as_array()
        && !dds.is_empty()
    {
        if md {
            let _ = writeln!(
                out,
                "\n### Top Drawdowns\n\n| # | DEPTH | PEAK | TROUGH | RECOVERY | DD_DAYS | REC_DAYS | TOTAL |\n| --- | --- | --- | --- | --- | --- | --- | --- |"
            );
        } else {
            let _ = writeln!(
                out,
                "\nTop Drawdowns\n{:<3} {:<9} {:<12} {:<12} {:<12} {:<8} {:<9} TOTAL",
                "#", "DEPTH", "PEAK", "TROUGH", "RECOVERY", "DD_DAYS", "REC_DAYS"
            );
        }
        for ep in dds {
            let rank = ep["rank"].as_u64().unwrap_or(0);
            let depth = fmt_pct(&ep["depth"], false);
            let peak = fmt_opt_str(&ep["peak_date"]);
            let trough = fmt_opt_str(&ep["trough_date"]);
            let rec = ep["recovery_date"].as_str().unwrap_or("unrecovered");
            let dd_days = ep["drawdown_days"].as_u64().unwrap_or(0);
            let rec_days = ep["recovery_days"]
                .as_u64()
                .map_or_else(|| "—".into(), |d| d.to_string());
            let total = ep["total_days"].as_u64().unwrap_or(0);
            if md {
                let _ = writeln!(
                    out,
                    "| {rank} | {depth} | {peak} | {trough} | {rec} | {dd_days} | {rec_days} | {total} |"
                );
            } else {
                let _ = writeln!(
                    out,
                    "{rank:<3} {depth:<9} {peak:<12} {trough:<12} {rec:<12} {dd_days:<8} {rec_days:<9} {total}"
                );
            }
        }
    }

    if let Some(rej) = v.get("reject_stats").filter(|r| r.is_object()) {
        let total = rej["total_rejected"].as_u64().unwrap_or(0);
        let partial = rej["partial_fill_count"].as_u64().unwrap_or(0);
        let breakdown: Vec<String> = rej["non_zero"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|b| {
                format!(
                    "{}={}",
                    b["reason"].as_str().unwrap_or("?"),
                    b["count"].as_u64().unwrap_or(0)
                )
            })
            .collect();
        let detail = if breakdown.is_empty() {
            "none".into()
        } else {
            breakdown.join(", ")
        };
        if md {
            let _ = writeln!(
                out,
                "\n### Reject Stats\n\n- total_rejected: `{total}`  partial_fill_count: `{partial}`\n- breakdown: {detail}"
            );
        } else {
            let _ = writeln!(
                out,
                "\nRejects: total={total}  partial_fills={partial}  [{detail}]"
            );
        }
    }

    if let Some(ld) = v.get("log_diagnostics").filter(|l| l.is_object()) {
        let source = ld["source"].as_str().unwrap_or("unavailable");
        let warns = ld["warn_count"].as_u64().unwrap_or(0);
        let errs = ld["error_count"].as_u64().unwrap_or(0);
        let rs_total = ld["risk_summary_total"].as_u64().unwrap_or(0);
        let trunc = if ld["truncated"].as_bool() == Some(true) {
            " (truncated)"
        } else {
            ""
        };
        if md {
            let _ = writeln!(
                out,
                "\n### Log Diagnostics\n\n- source: `{source}`{trunc}  warn: `{warns}`  error: `{errs}`  risk_summaries: `{rs_total}`"
            );
        } else {
            let _ = writeln!(
                out,
                "\nLogs ({source}{trunc}): warn={warns}  error={errs}  risk_summaries={rs_total}"
            );
        }
        for w in ld["sample_warnings"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let _ = writeln!(out, "  warn: {w}");
        }
        for e in ld["sample_errors"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            let _ = writeln!(out, "  error: {e}");
        }
        for rs in ld["risk_summaries"].as_array().into_iter().flatten() {
            let line = rs["line"].as_str().unwrap_or("");
            if let Some(off) = rs["phase_offset"].as_u64() {
                let _ = writeln!(
                    out,
                    "  [p{off:02} #{run}] {line}",
                    run = rs["run_id"].as_i64().unwrap_or(0)
                );
            } else {
                let _ = writeln!(out, "  {line}");
            }
        }
    }

    if v["cne5"].is_object() {
        cne5::render(&mut out, &v["cne5"], md);
    }
    out
}

fn write_period_section(out: &mut String, title: &str, col: &str, rows: &[Value], md: bool) {
    if md {
        let _ = writeln!(
            out,
            "\n### {title}\n\n| {col} | DAYS | RET | ANN_VOL | SHARPE | MAX_DD | AVG_UTIL | BENCH | EXCESS |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
        );
    } else {
        let _ = writeln!(
            out,
            "\n{title}\n{:<8} {:<5} {:<9} {:<8} {:<7} {:<8} {:<9} {:<9} EXCESS",
            col, "DAYS", "RET", "ANN_VOL", "SHARPE", "MAX_DD", "AVG_UTIL", "BENCH"
        );
    }
    for row in rows {
        let period = fmt_opt_str(&row["period"]);
        let days = row["trading_days"].as_u64().unwrap_or(0);
        let ret = fmt_pct(&row["ret"], true);
        let vol = fmt_pct(&row["ann_vol"], false);
        let sharpe = fmt_num(&row["sharpe"], 2, false);
        let mdd = fmt_pct(&row["max_dd"], false);
        let util = fmt_pct(&row["avg_util"], false);
        let bench = fmt_pct(&row["benchmark_ret"], true);
        let excess = fmt_pct(&row["excess_ret"], true);
        if md {
            let _ = writeln!(
                out,
                "| {period} | {days} | {ret} | {vol} | {sharpe} | {mdd} | {util} | {bench} | {excess} |"
            );
        } else {
            let _ = writeln!(
                out,
                "{period:<8} {days:<5} {ret:<9} {vol:<8} {sharpe:<7} {mdd:<8} {util:<9} {bench:<9} {excess}"
            );
        }
    }
}

pub fn compare_targets_table(v: &Value) -> String {
    render_compare(v, false)
}

pub fn compare_targets_markdown(v: &Value) -> String {
    render_compare(v, true)
}

fn render_compare(v: &Value, md: bool) -> String {
    let base_name = v["baseline_name"]
        .as_str()
        .or_else(|| v["baseline_id"].as_str())
        .unwrap_or("—");
    let overlap = v["overlap_days"].as_u64();
    let mut out = String::new();
    if let Some(days) = overlap {
        let _ = writeln!(out, "baseline: {base_name}  overlap_days: {days}");
    } else {
        let _ = writeln!(out, "baseline: {base_name}");
    }
    if md {
        let _ = writeln!(
            out,
            "\n| ID | NAME | PHASES | CAGR | SPREAD | SHARPE | MAXDD | CALMAR | TURN | CAP(万) | B_852 | B_300 | UTIL | REJECTS | EXCESS | IR |\n| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |"
        );
    } else {
        let _ = writeln!(
            out,
            "{:<11} {:<20} {:<6} {:<13} {:<8} {:<12} {:<10} {:<7} {:<6} {:<7} {:<6} {:<6} {:<7} {:<7} {:<9} IR",
            "ID",
            "NAME",
            "PH",
            "CAGR",
            "SPREAD",
            "SHARPE",
            "MAXDD",
            "CALMAR",
            "TURN",
            "CAP(万)",
            "B_852",
            "B_300",
            "UTIL",
            "REJ",
            "EXCESS"
        );
    }
    for row in v["rows"].as_array().into_iter().flatten() {
        let marker = if row["is_baseline"].as_bool() == Some(true) {
            "*"
        } else {
            ""
        };
        let id = format!("{}{marker}", fmt_row_id(row));
        let name: String = row["name"]
            .as_str()
            .unwrap_or("—")
            .chars()
            .take(20)
            .collect();
        let done = row["phases_completed"].as_u64().unwrap_or(1);
        let exp = row["phases_expected"].as_u64().unwrap_or(1);
        let phases = if row["kind"] == "phase_group" {
            format!("{done}/{exp}")
        } else {
            "1".into()
        };
        let cagr = fmt_pct_summary(&row["cagr"], true);
        let spread = fmt_pct(&row["cagr"]["spread"], false);
        let sharpe = fmt_num_summary(&row["sharpe"], 2);
        let mdd = fmt_pct_summary(&row["max_drawdown"], false);
        let calmar = fmt_num_summary(&row["calmar"], 2);
        let turn = fmt_num_summary(&row["turnover"], 1);
        let cap = fmt_cap(&row["capacity_wan"]);
        let b852 = fmt_beta(row, "000852.SH");
        let b300 = fmt_beta(row, "000300.SH");
        let util = fmt_pct(&row["utilization"]["mean"], false);
        let rej = row["total_rejected"]
            .as_u64()
            .map_or_else(|| "—".into(), |c| c.to_string());
        let excess = fmt_pct(&row["excess_vs_baseline"]["ann_excess_return"], true);
        let ir = fmt_num(&row["excess_vs_baseline"]["ir"], 2, false);
        if md {
            let _ = writeln!(
                out,
                "| {id} | {} | {phases} | {cagr} | {spread} | {sharpe} | {mdd} | {calmar} | {turn} | {cap} | {b852} | {b300} | {util} | {rej} | {excess} | {ir} |",
                md_cell(&name)
            );
        } else {
            let _ = writeln!(
                out,
                "{id:<11} {name:<20} {phases:<6} {cagr:<13} {spread:<8} {sharpe:<12} {mdd:<10} {calmar:<7} {turn:<6} {cap:<7} {b852:<6} {b300:<6} {util:<7} {rej:<7} {excess:<9} {ir}"
            );
        }
    }

    if let Some(cm) = v.get("correlation_matrix").filter(|c| c.is_object())
        && let (Some(names), Some(matrix)) = (cm["names"].as_array(), cm["matrix"].as_array())
        && !names.is_empty()
    {
        let labels: Vec<String> = names
            .iter()
            .map(|n| n.as_str().unwrap_or("—").chars().take(12).collect())
            .collect();
        if md {
            let _ = write!(out, "\n### Daily Return Correlation\n\n| |");
            for l in &labels {
                let _ = write!(out, " {} |", md_cell(l));
            }
            let _ = write!(out, "\n| --- |");
            for _ in &labels {
                let _ = write!(out, " --- |");
            }
            let _ = writeln!(out);
            for (i, row) in matrix.iter().enumerate() {
                let _ = write!(out, "| {} |", md_cell(&labels[i]));
                for cell in row.as_array().into_iter().flatten() {
                    let _ = write!(out, " {} |", fmt_num(cell, 3, false));
                }
                let _ = writeln!(out);
            }
        } else {
            let _ = write!(out, "\nDaily Return Correlation\n{:<13}", "");
            for l in &labels {
                let _ = write!(out, " {:>12}", l);
            }
            let _ = writeln!(out);
            for (i, row) in matrix.iter().enumerate() {
                let _ = write!(out, "{:<13}", labels[i]);
                for cell in row.as_array().into_iter().flatten() {
                    let _ = write!(out, " {:>12}", fmt_num(cell, 3, false));
                }
                let _ = writeln!(out);
            }
        }
    }

    for w in v["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
    {
        let _ = writeln!(out, "warning: {w}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_and_compare_render_table_and_markdown_sections() {
        let rep = json!({
            "kind": "group",
            "group_id": "abcdef0123456789",
            "summary": {
                "kind": "phase_group",
                "id": "abcdef0123456789",
                "name": "r18|alpha",
                "strategy_name": "mf5d",
                "start_date": "2024-01-02",
                "end_date": "2024-02-02",
                "tags": ["study5"],
                "note": "ok",
                "cagr": {"count": 2, "mean": 0.22, "stddev": 0.02, "spread": 0.04},
                "sharpe": {"count": 2, "mean": 1.6, "stddev": 0.1},
                "max_drawdown": {"count": 2, "mean": 0.10, "stddev": 0.01},
                "calmar": {"count": 2, "mean": 2.2, "stddev": 0.2},
                "capacity_wan": 5000.0
            },
            "composite": {
                "overlap_days": 20,
                "cagr": 0.21,
                "ann_vol": 0.14,
                "sharpe": 1.55,
                "max_dd": 0.09,
                "calmar": 2.33,
                "avg_util": 0.92
            },
            "index_exposures": {
                "000852.SH": {"pairs": 20, "beta": 0.72, "correlation": 0.8},
                "000300.SH": {"pairs": 20, "beta": 0.51, "correlation": 0.6}
            },
            "notices": ["511260.SH active from 2017-08-24; prior days degraded"],
            "phases": [
                {
                    "id": 10,
                    "phase_offset": 0,
                    "name": "p|0",
                    "benchmark": "000852.SH",
                    "start_date": "2024-01-02",
                    "end_date": "2024-02-02",
                    "metrics": {"cagr": 0.20, "sharpe": 1.5, "max_drawdown": 0.10}
                }
            ],
            "yearly": [
                {"period": "2024", "trading_days": 20, "ret": 0.05, "ann_vol": 0.14, "sharpe": 1.5, "max_dd": 0.04, "avg_util": 0.9, "benchmark_ret": 0.01, "excess_ret": 0.04}
            ],
            "monthly": [
                {"period": "2024-01", "trading_days": 20, "ret": 0.05, "ann_vol": 0.14, "sharpe": 1.5, "max_dd": 0.04, "avg_util": 0.9, "benchmark_ret": 0.01, "excess_ret": 0.04}
            ],
            "top_drawdowns": [
                {"rank": 1, "depth": 0.09, "peak_date": "2024-01-05", "trough_date": "2024-01-19", "recovery_date": null, "drawdown_days": 10, "recovery_days": null, "total_days": 15}
            ],
            "reject_stats": {
                "total_rejected": 3,
                "partial_fill_count": 1,
                "non_zero": [{"reason": "InsufficientCash", "count": 3}]
            },
            "log_diagnostics": {
                "source": "archive",
                "warn_count": 2,
                "error_count": 1,
                "risk_summary_total": 1,
                "truncated": true,
                "sample_warnings": ["[2024-01-02 Open WARN] low cash"],
                "sample_errors": ["[2024-01-02 Close ERROR] err"],
                "risk_summaries": [{"run_id": 10, "phase_offset": 0, "line": "[RISK_SUMMARY] ok"}]
            }
        });
        let tbl = report_table(&rep);
        assert!(tbl.contains("composite(overlap_days=20)"));
        assert!(tbl.contains("B_852: 0.72"));
        assert!(tbl.contains("notice: 511260.SH"));
        assert!(tbl.contains("Monthly"));
        assert!(tbl.contains("unrecovered"));
        assert!(tbl.contains("InsufficientCash=3"));
        assert!(tbl.contains("archive (truncated)"));
        assert!(tbl.contains("[p00 #10]"));

        let md = report_markdown(&rep);
        assert!(md.contains("r18\\|alpha"));
        assert!(md.contains("### Phases"));
        assert!(md.contains("### Yearly"));
        assert!(md.contains("### Monthly"));
        assert!(md.contains("### Top Drawdowns"));
        assert!(md.contains("### Reject Stats"));
        assert!(md.contains("### Log Diagnostics"));

        let cmp = json!({
            "baseline_name": "base|1",
            "baseline_id": "1",
            "overlap_days": 40,
            "rows": [
                {
                    "kind": "single",
                    "id": "1",
                    "name": "base|1",
                    "is_baseline": true,
                    "phases_completed": 1,
                    "phases_expected": 1,
                    "cagr": {"count": 1, "mean": 0.10},
                    "sharpe": {"count": 1, "mean": 1.0},
                    "max_drawdown": {"count": 1, "mean": 0.12},
                    "calmar": {"count": 1, "mean": 0.8},
                    "turnover": {"count": 1, "mean": 2.5},
                    "capacity_wan": 3000.0,
                    "utilization": {"mean": 0.9},
                    "total_rejected": 0,
                    "index_exposures": {"000852.SH": {"beta": 0.8}, "000300.SH": {"beta": 0.5}}
                },
                {
                    "kind": "phase_group",
                    "id": "abcdef0123456789",
                    "name": "cand",
                    "is_baseline": false,
                    "phases_completed": 5,
                    "phases_expected": 5,
                    "cagr": {"count": 5, "mean": 0.25, "stddev": 0.02, "spread": 0.05},
                    "sharpe": {"count": 5, "mean": 1.9, "stddev": 0.1},
                    "max_drawdown": {"count": 5, "mean": 0.08, "stddev": 0.01},
                    "calmar": {"count": 5, "mean": 3.1, "stddev": 0.2},
                    "turnover": {"count": 5, "mean": 3.0, "stddev": 0.2},
                    "capacity_wan": 4200.0,
                    "utilization": {"mean": 0.95},
                    "total_rejected": 2,
                    "index_exposures": {"000852.SH": {"beta": 0.4}, "000300.SH": {"beta": 0.2}},
                    "excess_vs_baseline": {"ann_excess_return": 0.15, "ir": 1.85}
                }
            ],
            "correlation_matrix": {
                "ids": ["1", "abcdef0123456789"],
                "names": ["base|1", "cand"],
                "matrix": [[1.0, 0.42], [0.42, 1.0]],
                "pair_overlap_days": [[40, 40], [40, 40]]
            },
            "warnings": ["slippage differs"]
        });
        let ctbl = compare_targets_table(&cmp);
        assert!(ctbl.contains("overlap_days: 40"));
        assert!(ctbl.contains("Daily Return Correlation"));
        assert!(ctbl.contains("0.420"));
        assert!(ctbl.contains("slippage differs"));
        let cmd = compare_targets_markdown(&cmp);
        assert!(cmd.contains("| base\\|1 |"));
        assert!(cmd.contains("### Daily Return Correlation"));
        assert!(cmd.contains("1.85"));
    }
}
