use super::*;
use clap::Parser;

#[test]
fn report_attribution_options_are_opt_in() {
    let parse = |args: &str| {
        Cli::try_parse_from(
            ["qsuite", "backtest", "report", "42"]
                .into_iter()
                .chain(args.split_whitespace()),
        )
    };
    assert!(parse("--benchmark none").is_err());
    for (args, expected) in [
        ("", ""),
        ("--cne5", "?cne5=true"),
        ("--cne5 --benchmark none", "?benchmark=none&cne5=true"),
        (
            "--benchmark 000300.SH --monthly --cne5 --top-dd 3",
            "?benchmark=000300.SH&cne5=true&monthly=true&top_dd=3",
        ),
    ] {
        let Command::Backtest(cmd) = parse(args).unwrap().command else {
            panic!("expected backtest")
        };
        let Backtest::Report {
            monthly,
            top_dd,
            cne5,
            benchmark,
            ..
        } = *cmd
        else {
            panic!("expected report")
        };
        let fields = report::query_fields(monthly, top_dd, cne5, benchmark);
        let actual = query("", fields);
        let pairs = |s: &str| {
            s.trim_start_matches('?')
                .split('&')
                .map(str::to_owned)
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(pairs(&actual), pairs(expected));
    }
}

#[test]
fn attribution_reports_preserve_periods_units_and_coverage() {
    let mut v = json!({"summary": {}, "cne5": {
        "benchmark": null, "manifest_id": "manifest-9",
        "full": {"period":"full", "trading_days":20, "portfolio_return":0.12,
            "benchmark_return":0.0, "excess_return":0.12, "country":0.01, "style":0.02,
            "industry":0.03, "specific":0.04, "basis":-0.01, "non_equity_and_cash":0.025,
            "execution":0.005, "benchmark_gap":-0.003, "uncovered":0.004, "uncovered_weight":0.07,
            "styles":[{"name":"momentum","exposure":-0.12,"contribution":0.02}],
            "industries":[{"name":"801010","exposure":0.056,"contribution":0.03}]},
        "yearly":[{"period":"2025","trading_days":19}],
        "monthly":[{"period":"2025-03","trading_days":1}],
        "uncovered_days":[{"trade_date":"2025-03-04","weight":0.085}]
    }});
    let plain = report_table(&v);
    let md = report_markdown(&v);
    for text in [&plain, &md] {
        for s in [
            "benchmark: none (absolute)",
            "manifest-9",
            "full (20 trading days)",
            "2025 (19",
            "2025-03 (1",
            "+12.00%",
            "-0.30%",
            "+0.40%",
            "7.00%",
            "momentum",
            "-0.1200",
            "801010",
            "+5.60%",
            "+3.00%",
            "2025-03-04",
            "8.50%",
        ] {
            assert!(text.contains(s), "missing {s} in {text}");
        }
    }
    assert!(md.contains("| +1.00% | +2.00% | +3.00% | +4.00% | -1.00% | +2.50% | +0.50% |"));
    assert!(!plain.contains("### CNE5"));
    v["cne5"]["benchmark"] = json!("000300.SH");
    v["cne5"].as_object_mut().unwrap().remove("monthly");
    assert!(report_table(&v).contains("benchmark: 000300.SH"));
    assert!(!report_markdown(&v).contains("#### 2025-03"));
    v["cne5"] = Value::Null;
    assert!(!report_table(&v).contains("CNE5"));
}
