use qsuite_core::*;
use qsuite_store::DataStore;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "qfactor-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn fixture(root: &Path) {
    let store = DataStore::new(root);
    let first: TradeDate = "1990-12-19".parse().unwrap();
    let mut dates = vec![first];
    for (month, days) in [
        (
            "2023-12",
            vec![
                1, 4, 5, 6, 7, 8, 11, 12, 13, 14, 15, 18, 19, 20, 21, 22, 25, 26, 27, 28, 29,
            ],
        ),
        (
            "2024-01",
            vec![
                2, 3, 4, 5, 8, 9, 10, 11, 12, 15, 16, 17, 18, 19, 22, 23, 24, 25, 26, 29, 30, 31,
            ],
        ),
    ] {
        dates.extend(
            days.into_iter()
                .map(|day| format!("{month}-{day:02}").parse::<TradeDate>().unwrap()),
        );
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    let index_id = "000300.SH".parse().unwrap();
    let mut info = vec![SecurityInfo::index(index_id, "CSI 300", first, None).unwrap()];
    let mut ids = (0..10).map(|i| format!("60000{i}.SH")).collect::<Vec<_>>();
    ids.extend(
        [
            "000001.SZ",
            "300001.SZ",
            "688001.SH",
            "510300.SH",
            "510500.SH",
            "159915.SZ",
        ]
        .map(str::to_owned),
    );
    let mut industries = vec![];
    let mut constituents = vec![];
    let mut bars = BTreeMap::<i32, Vec<DailyBar>>::new();
    let listed = "2010-01-04".parse().unwrap();
    for (i, code) in ids.iter().enumerate() {
        let security_id = code.parse().unwrap();
        if i < 13 {
            info.push(
                SecurityInfo::stock(
                    security_id,
                    infer_stock_board(security_id).unwrap(),
                    code,
                    listed,
                    None,
                )
                .unwrap(),
            );
            industries.push(SecurityIndustry {
                security_id,
                sector: ["银行", "电子"][i % 2].into(),
                industry: ["股份制银行", "半导体"][i % 2].into(),
                in_date: if i == 5 { dates[20] } else { listed },
                out_date: None,
            });
            constituents.push(IndexConstituent {
                security_id,
                index_id,
                in_date: if i == 12 { dates[22] } else { dates[1] },
                out_date: (i == 0).then_some(dates[21]),
            });
        } else {
            info.push(
                SecurityInfo::etf(security_id, code, listed, None, SettlementCycle::TPlus1)
                    .unwrap(),
            );
        }
        let price = |n: usize| {
            format!("{}.{:02}", 10 + i, (n * (1 + i) % 89))
                .parse::<Decimal>()
                .unwrap()
        };
        for (n, &trade_date) in dates.iter().enumerate().skip(1) {
            let suspended = i == 9 && n == 12;
            let pre_close = price(n - 1);
            let open = if suspended { pre_close } else { price(n) };
            let volume = if suspended { 0 } else { 10000 };
            let amount = if suspended {
                "0".into()
            } else {
                ((10 + i) * 10000 + (n * (1 + i) % 89) * 100).to_string()
            };
            bars.entry(if n <= 21 { 2023 } else { 2024 })
                .or_default()
                .push(DailyBar {
                    security_id,
                    trade_date,
                    open,
                    high: open,
                    low: open,
                    close: open,
                    pre_close,
                    volume,
                    amount: amount.parse().unwrap(),
                    has_price_limit: true,
                    limit_up: if i == 11 && n == 10 {
                        open
                    } else {
                        "50".parse().unwrap()
                    },
                    limit_down: "1".parse().unwrap(),
                    trade_status: if suspended {
                        TradeStatus::Suspended
                    } else {
                        TradeStatus::Trading
                    },
                    risk_status: if i == 4 && n == 15 {
                        RiskStatus::St
                    } else {
                        RiskStatus::Normal
                    },
                });
        }
    }
    info.sort_by_key(|s| s.security_id);
    industries.sort_by_key(|s| (s.security_id, s.in_date));
    constituents.sort_by_key(|s| (s.index_id, s.security_id, s.in_date));
    for rows in bars.values_mut() {
        rows.sort_by_key(|b| (b.security_id, b.trade_date));
    }
    store.publish_security_info(&info).unwrap();
    store.publish_security_industry(&industries).unwrap();
    let p = "3000".parse().unwrap();
    let index_bars = dates
        .iter()
        .map(|&trade_date| IndexDailyBar {
            index_id,
            trade_date,
            open: p,
            high: p,
            low: p,
            close: p,
            pre_close: p,
            volume: 1000,
            amount: "3000000".parse().unwrap(),
        })
        .collect::<Vec<_>>();
    store
        .publish_index_tables(&index_bars, &constituents)
        .unwrap();
    let action = CorporateAction {
        security_id: ids[2].parse().unwrap(),
        ex_date: dates[14],
        action_kind: ActionKind::Ordinary,
        cash_dividend_per_unit: "0.1".parse().unwrap(),
        share_multiplier: "1".parse().unwrap(),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: "1.01".parse().unwrap(),
    };
    store.publish_market_tables(&[action], &bars, true).unwrap();
}
const SPEC: &str = "[params]\nk = 1\n[steps]\noutput = 'raw_close / pre_close * k'\n";
fn run(dir: &Path, args: &[&str], input: &str, code: i32) -> String {
    let mut p = Command::new(env!("CARGO_BIN_EXE_qfactor"))
        .current_dir(dir)
        .env("QSUITE_DB", dir.join("qsuite.db"))
        .env("QSUITE_DATA_ROOT", dir.join("market"))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    p.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let output = p.wait_with_output().unwrap();
    let err = String::from_utf8(output.stderr).unwrap();
    assert_eq!(output.status.code(), Some(code), "{args:?}: {err}");
    if code == 0 {
        String::from_utf8(output.stdout).unwrap()
    } else {
        err
    }
}
#[test]
fn interactive_and_argument_handling() {
    struct Unread;
    impl Read for Unread {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            panic!("attempted interactive read")
        }
    }
    for (args, code) in [
        (vec!["check"], 1),
        (vec!["create", "-"], 1),
        (vec!["eval", "--start", "2023-12-01"], 1),
        (vec!["--unknown"], 1),
        (vec!["--help"], 0),
        (vec!["--version"], 0),
    ] {
        let mut out = vec![];
        let mut err = vec![];
        assert_eq!(
            qfactor::run_with_io(
                std::iter::once("qfactor").chain(args).map(Into::into),
                &mut Unread,
                true,
                &mut out,
                &mut err
            ),
            code
        );
        assert_eq!(out.is_empty(), code != 0);
        assert_eq!(err.is_empty(), code == 0);
    }
}
#[test]
fn check_inputs() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fs::write(dir.join("factor.toml"), SPEC).unwrap();
    for args in [
        vec!["check", "factor.toml"],
        vec!["check", "-", "--param", "k=2"],
    ] {
        let out = run(dir, &args, SPEC, 0);
        for field in ["expr_hash", "warmup_days", "output: (Panel, Number)"] {
            assert!(out.contains(field));
        }
    }
    for (args, input, code) in [
        (vec!["check"], "  ", 1),
        (vec!["check"], "[", 2),
        (vec!["check", "missing"], "", 2),
        (vec!["check", "--param", "k"], SPEC, 1),
        (vec!["check", "--param", "unknown=1"], SPEC, 1),
        (vec!["eval", "--start", "bad"], SPEC, 1),
    ] {
        run(dir, &args, input, code);
    }
    run(
        dir,
        &["check"],
        &SPEC.replace("raw_close / pre_close * k", "k"),
        2,
    );
    run(dir, &["eval", "--start", "2023-12-01"], SPEC, 3);
    assert!(!dir.join("qsuite.db").exists());
    assert!(!dir.join("market").exists());
}
fn report(dir: &Path, path: &str) -> Value {
    serde_json::from_slice(&fs::read(dir.join(path)).unwrap()).unwrap()
}
#[test]
fn anonymous_exports() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let out = run(
        dir,
        &[
            "eval",
            "--start",
            "2023-12-05",
            "--json",
            "out/report.json",
            "--daily-csv",
            "out/daily.csv",
            "--ic-csv",
            "out/ic.csv",
        ],
        SPEC,
        0,
    );
    for title in [
        "[1] Simulation Config",
        "[2] IC & Rank IC Summary",
        "[3] Long-Only Excess Performance & Yearly Breakdown",
        "[4] Quantile Monotonicity (Q1-Q5)",
        "[5] Execution Constraints",
        "stdin (",
    ] {
        assert!(out.contains(title));
    }
    let r = report(dir, "out/report.json");
    assert_eq!(r["yearly_breakdown"][0]["year"], 2023);
    assert_eq!(r["yearly_breakdown"][1]["year"], 2024);
    for (path, key, date, header) in [
        (
            "daily",
            "daily",
            "date",
            "date,excess_pnl,cum_excess_pnl,raw_pnl,one_sided_turnover,long_count,pool_count",
        ),
        (
            "ic",
            "ic_series",
            "obs_date",
            "obs_date,sample_count,ic,rank_ic",
        ),
    ] {
        let csv = fs::read_to_string(dir.join(format!("out/{path}.csv"))).unwrap();
        let mut lines = csv.lines();
        assert_eq!(lines.next(), Some(header));
        let rows = r[key].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let cells: Vec<_> = lines.next().unwrap().split(',').collect();
            assert_eq!(cells.len(), header.split(',').count());
            assert_eq!(cells[0], row[date]);
            for cell in &cells[1..] {
                cell.parse::<f64>().unwrap();
            }
        }
        assert!(lines.next().is_none());
    }
    let out = run(
        dir,
        &[
            "eval",
            "-",
            "--start",
            "2023-12-05",
            "--neutralize",
            "market",
            "--no-quantiles",
            "--json",
            "market.json",
        ],
        SPEC,
        0,
    );
    assert!(!out.contains("[4]"));
    assert!(
        report(dir, "market.json")["daily"][0]["pool_count"].as_u64()
            > r["daily"][0]["pool_count"].as_u64()
    );
    run(
        dir,
        &["eval", "--start", "2023-12-05", "--json", "out"],
        SPEC,
        3,
    );
    assert!(!dir.join("qsuite.db").exists());
}
#[test]
fn lifecycle() {
    let tmp = Temp::new();
    let dir = &tmp.0;
    fixture(&dir.join("market"));
    let call = |args: &[&str], code| run(dir, args, "", code);
    let detail =
        |target| serde_json::from_str::<Value>(&call(&["show", target, "--json"], 0)).unwrap();
    assert!(run(dir, &["create"], SPEC, 0).contains("#1"));
    assert_eq!(detail("1")["factor"]["status"], "draft");
    assert!(run(dir, &["create", "-"], SPEC, 2).contains("#1"));
    call(&["status", "1", "accepted"], 1);
    for _ in 0..2 {
        call(&["eval", "1", "--start", "2023-12-05"], 0);
    }
    assert_eq!(detail("1")["factor"]["status"], "evaluated");
    assert_eq!(detail("1")["evals"].as_array().unwrap().len(), 1);
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-stock",
        ],
        0,
    );
    assert_eq!(detail("1")["evals"].as_array().unwrap().len(), 2);
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-etf",
            "--neutralize",
            "sector",
        ],
        1,
    );
    call(
        &[
            "eval",
            "1",
            "--start",
            "2023-12-05",
            "--universe",
            "all-etf",
        ],
        0,
    );
    assert!(
        run(
            dir,
            &[
                "create", "--parent", "1", "--name", "alpha_v2", "--desc", "v2", "--source", "llm"
            ],
            &SPEC.replace("raw_close / pre_close * k", "raw_close / pre_close + k"),
            0
        )
        .contains("#2")
    );
    call(&["eval", "alpha_v2", "--start", "2023-12-05"], 0);
    let root = detail("1");
    assert_eq!(root["children"][0]["id"], 2);
    assert!(root["children"][0]["ir"].is_number());
    assert_eq!(detail("alpha_v2")["parents"][0]["id"], 1);
    let show = call(&["show", "alpha_v2"], 0);
    for section in ["Parents", "Children", "Evaluations", "Fitness"] {
        assert!(show.contains(section));
    }
    assert!(call(&["list", "--sort", "ir"], 0).contains("alpha_v2"));
    let list: Vec<Value> =
        serde_json::from_str(&call(&["list", "--universe", "000300.SH", "--json"], 0)).unwrap();
    assert_eq!(list.len(), 2);
    assert!(list.iter().all(|v| v["eval"]["universe"] == "000300.SH"));
    call(&["status", "alpha_v2", "accepted", "--note", "good"], 0);
    call(&["status", "1", "rejected", "--note", "baseline"], 0);
    call(
        &[
            "eval",
            "alpha_v2",
            "--start",
            "2023-12-05",
            "--exec-price",
            "vwap",
        ],
        0,
    );
    assert_eq!(detail("alpha_v2")["factor"]["status"], "accepted");
}
