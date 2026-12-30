use super::{fmt_num, fmt_opt_str, fmt_pct, md_cell};
use serde_json::Value;
use std::fmt::Write;

fn table<const N: usize>(out: &mut String, md: bool, headers: [&str; N], rows: Vec<[String; N]>) {
    if rows.is_empty() {
        return;
    }
    out.push('\n');
    if md {
        let _ = writeln!(out, "| {} |", headers.join(" | "));
        let _ = writeln!(out, "| {} |", ["---"; N].join(" | "));
        for row in rows {
            let _ = writeln!(out, "| {} |", row.map(|s| md_cell(&s)).join(" | "));
        }
    } else {
        let mut widths = headers.map(str::len);
        for row in &rows {
            for (width, cell) in widths.iter_mut().zip(row) {
                *width = (*width).max(cell.chars().count());
            }
        }
        for row in std::iter::once(headers.map(str::to_owned)).chain(rows) {
            for (i, cell) in row.iter().enumerate() {
                if i + 1 == N {
                    let _ = writeln!(out, "{cell}");
                } else {
                    let _ = write!(out, "{cell:<width$}  ", width = widths[i]);
                }
            }
        }
    }
}

pub(super) fn render(out: &mut String, report: &Value, md: bool) {
    let benchmark = report["benchmark"].as_str().unwrap_or("none (absolute)");
    let manifest = fmt_opt_str(&report["manifest_id"]);
    let heading = if md { "### " } else { "" };
    let _ = writeln!(
        out,
        "\n{heading}CNE5 Attribution\n\nbenchmark: {benchmark}  manifest: {manifest}"
    );
    let periods = std::iter::once(&report["full"])
        .chain(report["yearly"].as_array().into_iter().flatten())
        .chain(report["monthly"].as_array().into_iter().flatten());
    for p in periods {
        let heading = if md { "#### " } else { "" };
        let period = fmt_opt_str(&p["period"]);
        let _ = writeln!(
            out,
            "\n{heading}{period} ({} trading days)",
            p["trading_days"]
        );
        table(
            out,
            md,
            [
                "PORTFOLIO",
                "BENCHMARK",
                "EXCESS",
                "BENCH GAP",
                "UNCOVERED",
                "UNCOVERED WT",
            ],
            vec![
                [
                    "portfolio_return",
                    "benchmark_return",
                    "excess_return",
                    "benchmark_gap",
                    "uncovered",
                    "uncovered_weight",
                ]
                .map(|key| fmt_pct(&p[key], key != "uncovered_weight")),
            ],
        );
        table(
            out,
            md,
            [
                "COUNTRY",
                "STYLE",
                "INDUSTRY",
                "SPECIFIC",
                "BASIS",
                "NON-EQ+CASH",
                "EXECUTION",
            ],
            vec![
                [
                    "country",
                    "style",
                    "industry",
                    "specific",
                    "basis",
                    "non_equity_and_cash",
                    "execution",
                ]
                .map(|key| fmt_pct(&p[key], true)),
            ],
        );
        let mut details = Vec::new();
        for (key, label) in [("styles", "style"), ("industries", "industry")] {
            for d in p[key].as_array().into_iter().flatten() {
                let exposure = if key == "industries" {
                    fmt_pct(&d["exposure"], true)
                } else {
                    fmt_num(&d["exposure"], 4, true)
                };
                details.push([
                    label.to_owned(),
                    fmt_opt_str(&d["name"]).to_owned(),
                    exposure,
                    fmt_pct(&d["contribution"], true),
                ]);
            }
        }
        table(
            out,
            md,
            ["TYPE", "NAME", "EXPOSURE", "CONTRIBUTION"],
            details,
        );
    }
    let days = report["uncovered_days"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|day| {
            [
                fmt_opt_str(&day["trade_date"]).to_owned(),
                fmt_pct(&day["weight"], false),
            ]
        })
        .collect();
    table(out, md, ["UNCOVERED DATE", "WEIGHT"], days);
}
