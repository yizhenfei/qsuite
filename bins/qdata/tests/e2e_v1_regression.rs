use clap::Parser;
use qdata::Cli;
use qsuite_core::*;
use qsuite_ingest::{HttpClient, HttpConfig, RawCache};
use qsuite_store::DataStore;
use std::{path::Path, sync::Arc, time::Duration};

#[path = "../../../crates/qsuite-ingest/tests/support/security.rs"]
mod security;
use security::xlsx;
#[path = "../../../crates/qsuite-ingest/tests/support/index.rs"]
mod index;
#[path = "support/index_daily.rs"]
mod index_daily;
#[path = "../../../crates/qsuite-ingest/tests/support/industry.rs"]
mod industry;
#[path = "support/industry_publication.rs"]
mod industry_publication;
#[path = "../../../crates/qsuite-ingest/tests/support/market.rs"]
mod market;
#[path = "support/v1_sources.rs"]
mod sources;
fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}
fn n(s: &str) -> Decimal {
    s.parse().unwrap()
}
fn cli(home: &Path, args: &[&str]) -> Cli {
    let config = home.join("qsuited.toml");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    use std::io::Write as _;
    writeln!(options.open(&config).unwrap(), "[paths]\nhome_dir = '.'").unwrap();
    Cli::try_parse_from(
        ["qdata", "--config", config.to_str().unwrap()]
            .into_iter()
            .chain(args.iter().copied()),
    )
    .unwrap()
}

fn fixture_patches(home: &Path) -> std::path::PathBuf {
    let patch_dir = home.join("patches");
    std::fs::create_dir(&patch_dir).unwrap();
    std::fs::write(
        patch_dir.join("regime.toml"),
        include_bytes!("../../../data/patches/regime.toml"),
    )
    .unwrap();
    std::fs::write(
        patch_dir.join("daily_bar.toml"),
        include_bytes!("../../../data/patches/daily_bar.toml"),
    )
    .unwrap();
    patch_dir
}

#[test]
fn offline_v1_lifecycle() {
    let tmp = tempfile::tempdir().unwrap();
    let patch_dir = fixture_patches(tmp.path());
    let patch_dir = patch_dir.to_str().unwrap();
    let store = DataStore::new(tmp.path().join("market"));
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(sources::Sources),
    );
    let run = |args: &[&str]| {
        let mut out = Vec::new();
        let result = qdata::run_with_transports(
            cli(tmp.path(), args),
            "2027-01-05T08:00:00Z".parse().unwrap(),
            &http,
            &mut || Ok(Box::new(sources::Bao)),
            &mut out,
        );
        let text = String::from_utf8(out).unwrap();
        assert!(
            result.is_ok(),
            "{args:?}: {result:?}\n{}",
            text.lines().rev().take(5).collect::<Vec<_>>().join("\n")
        );
        text
    };
    run(&["fetch", "--until", "2026-12-31"]);
    RawCache::new(store.raw_dir())
        .write(
            "market/risk_history/notice/600001.SH.html",
            "fixture",
            200,
            "自2025年8月25日起进入退市整理期".as_bytes(),
        )
        .unwrap();
    index_daily::seed(
        &RawCache::new(store.raw_dir()),
        date("2026-12-31"),
        sources::DAYS,
    );
    run(&["build", "--until", "2026-12-31", "--patch-dir", patch_dir]);
    run(&["verify"]);
    let status = run(&["status"]);
    for name in [
        "trading_calendar",
        "security_info",
        "security_industry",
        "share_capital: path=",
        "etf_nav: path=",
        "daily_bar",
        "corporate_action",
        "index_daily_bar",
        "index_constituent",
        "year=2026",
        "raw_cache:",
    ] {
        assert!(status.contains(name));
    }
    let bars = store.verify_daily_bar().unwrap();
    assert_eq!(store.verify_share_capital().unwrap().len(), 6);
    let nav = store.verify_etf_nav().unwrap();
    let nav_sync = run(&["sync", "--only", "etf-nav", "--until", "2026-12-31"]);
    assert!(nav_sync.contains("[fetch] etf-nav done"));
    assert!(nav_sync.contains(&format!("[verify] etf-nav ok (rows={})", nav.len())));
    assert!(nav.iter().any(|r| r.security_id.code() == "510300"
        && r.trade_date == date("2026-06-26")
        && r.unit_nav == n("1.2345")
        && r.acc_nav == r.unit_nav));
    let bar = |id: &str, day: &str| {
        bars.iter()
            .find(|b| b.security_id.code() == id && b.trade_date == date(day))
            .unwrap()
    };
    let suspended = bar("600000", "2026-06-29");
    assert_eq!(suspended.trade_status, TradeStatus::Suspended);
    assert_eq!((suspended.volume, suspended.amount), (0, Decimal::ZERO));
    assert_eq!(
        [
            suspended.open,
            suspended.high,
            suspended.low,
            suspended.close
        ],
        [suspended.pre_close; 4]
    );
    let limits = |id, day| {
        let b = bar(id, day);
        (b.limit_down, b.limit_up)
    };
    assert_eq!(limits("600002", "2026-07-03"), (n("9.50"), n("10.50")));
    assert_eq!(limits("600002", "2026-07-06"), (9.into(), 11.into()));
    assert_eq!(bar("600002", "2026-07-06").risk_status, RiskStatus::St);
    for code in ["300001", "688001"] {
        for &day in sources::DAYS
            .iter()
            .filter(|&&day| ("2026-06-26"..="2026-07-02").contains(&day))
        {
            assert!(!bar(code, day).has_price_limit);
        }
        assert_eq!(limits(code, "2026-07-03"), (n("8.02"), n("12.04")));
    }
    assert_eq!(limits("510300", "2026-06-26"), (9.into(), 11.into()));
    assert_eq!(limits("588000", "2026-06-26"), (8.into(), 12.into()));
    let secs = store.read_security_info().unwrap();
    for code in ["513100", "511010"] {
        assert_eq!(
            secs.iter()
                .find(|s| s.security_id.code() == code)
                .unwrap()
                .settlement_cycle,
            Some(SettlementCycle::TPlus0)
        );
    }
    let delisted: Vec<_> = bars
        .iter()
        .filter(|b| b.security_id.code() == "600001")
        .collect();
    assert!(delisted.iter().all(|b| b.trade_date < date("2025-09-03")));
    let arrangement: Vec<_> = delisted
        .iter()
        .filter(|b| b.risk_status == RiskStatus::Delisting)
        .collect();
    assert_eq!(arrangement.len(), 2);
    assert_eq!(arrangement[0].trade_date, date("2025-08-25"));
    assert!(!arrangement[0].has_price_limit);
    assert_eq!(
        (arrangement[1].limit_down, arrangement[1].limit_up),
        (9.into(), 11.into())
    );
    let actions = store.read_corporate_action().unwrap();
    let terms = |code: &str| {
        actions
            .iter()
            .filter(|a| a.security_id.code() == code)
            .map(|a| {
                (
                    a.action_kind,
                    a.cash_dividend_per_unit,
                    a.share_multiplier,
                    a.rights_ratio,
                    a.rights_price,
                    a.cum_adj_factor,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(
        terms("510300"),
        vec![
            (
                ActionKind::EtfSplit,
                n("0.12345678"),
                2.into(),
                0.into(),
                0.into(),
                n("2.0251113811")
            ),
            (
                ActionKind::EtfSplit,
                0.into(),
                n("0.5"),
                0.into(),
                0.into(),
                n("1.0125556906")
            )
        ]
    );
    assert_eq!(
        terms("600000"),
        vec![
            (
                ActionKind::Ordinary,
                1.into(),
                1.into(),
                0.into(),
                0.into(),
                n("1.0989010989")
            ),
            (
                ActionKind::Ordinary,
                0.into(),
                2.into(),
                0.into(),
                0.into(),
                n("2.1978021978")
            ),
            (
                ActionKind::RightsIssue,
                0.into(),
                1.into(),
                n("0.25"),
                6.into(),
                n("2.0661157025")
            ),
            (
                ActionKind::Ordinary,
                n("0.34"),
                1.into(),
                0.into(),
                0.into(),
                n("2.2222222222")
            )
        ]
    );
    assert_eq!(
        actions
            .iter()
            .find(|a| a.action_kind == ActionKind::RightsIssue)
            .unwrap()
            .ex_date,
        date("2026-07-02")
    );
    assert!(actions.iter().all(|a| a.share_multiplier.scale() == 8
        && a.cash_dividend_per_unit.scale() == 8
        && a.rights_ratio.scale() == 8
        && a.rights_price.scale() == 4
        && a.cum_adj_factor.scale() == 10));
    let index_bars = store.read_index_daily_bar().unwrap();
    assert_eq!(index_bars.last().unwrap().trade_date, date("2026-12-31"));
    for spec in qsuite_ingest::BROAD_INDICES {
        let actual: Vec<_> = index_bars
            .iter()
            .filter(|b| b.index_id == spec.security_id())
            .map(|b| (b.trade_date, b.close))
            .collect();
        assert!(secs.iter().any(|s| s.security_id == spec.security_id()));
        let close = if spec.daily_source == qsuite_ingest::IndexDailySource::Tushare {
            n("100.1234")
        } else {
            100.into()
        };
        let expected: Vec<_> = sources::DAYS
            .iter()
            .filter(|&&d| d >= spec.list_date && d <= "2026-12-31")
            .map(|d| (date(d), close))
            .collect();
        assert_eq!(actual, expected);
    }
    let members = store.verify_index_constituent().unwrap();
    let indices: std::collections::BTreeSet<_> =
        members.iter().map(|row| row.index_id.to_string()).collect();
    assert_eq!(
        indices,
        ["000016.SH", "000300.SH", "000905.SH", "000906.SH"]
            .map(String::from)
            .into()
    );
    let active = |index: &str, day: &str| {
        let index: SecurityId = index.parse().unwrap();
        members
            .iter()
            .filter(|r| r.index_id == index && r.is_active_on(date(day)))
            .map(|r| r.security_id.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(active("000300.SH", "2005-07-01"), ["600001.SH"]);
    assert_eq!(
        active("000300.SH", "2025-09-01"),
        ["600000.SH", "600001.SH"]
    );
    assert_eq!(active("000300.SH", "2025-09-03"), ["600000.SH"]);
    assert_eq!(
        active("000300.SH", "2025-09-08"),
        ["600000.SH", "600002.SH"]
    );
    assert_eq!(active("000016.SH", "2005-04-08"), ["600000.SH"]);
    assert!(active("000905.SH", "2006-01-04").is_empty());
    assert_eq!(active("000905.SH", "2007-01-15"), ["600001.SH"]);
    assert!(active("000905.SH", "2025-09-03").is_empty());
    assert_eq!(active("000905.SH", "2025-09-08"), ["600002.SH"]);
    let industry = store.read_security_industry().unwrap();
    let hist: Vec<_> = industry
        .iter()
        .filter(|s| s.security_id.code() == "600000")
        .map(|s| {
            (
                s.in_date,
                s.out_date,
                s.sector.as_str(),
                s.industry.as_str(),
                s.subindustry.as_str(),
            )
        })
        .collect();
    // Sina covers the period before SW. The dated L3 name must not
    // propagate back across its first observation on 2021-12-13.
    assert_eq!(
        hist,
        [
            (
                date("2005-04-08"),
                Some(date("2021-12-13")),
                "银行",
                "股份制银行",
                "股份制银行"
            ),
            (
                date("2021-12-13"),
                Some(date("2026-07-01")),
                "银行",
                "股份制银行",
                "全国性股份制银行"
            ),
            (
                date("2026-07-01"),
                None,
                "银行",
                "城商行",
                "全国性股份制银行"
            ),
        ]
    );
    assert!(
        industry
            .iter()
            .all(|s| s.security_id.code() != "600003" && s.industry != "未分类")
    );
    assert!(industry.iter().any(|s| s.security_id.code() == "600001"
        && s.in_date == date("2005-04-08")
        && s.sector == "钢铁"));
    let before = store.read_manifest().unwrap();
    // The new year's raw data has not been fetched. A failed advance must preserve the complete watermark.
    assert!(
        qdata::run_with_transports(
            cli(
                tmp.path(),
                &["build", "--until", "2027-01-04", "--patch-dir", patch_dir],
            ),
            "2027-01-05T08:00:00Z".parse().unwrap(),
            &http,
            &mut || Ok(Box::new(sources::Bao)),
            &mut Vec::new()
        )
        .is_err()
    );
    assert_eq!(store.read_manifest().unwrap(), before);
    std::fs::rename(
        store.raw_dir().join("tushare/index_daily"),
        tmp.path().join("saved"),
    )
    .unwrap();
    run(&["sync", "--until", "2027-01-04", "--patch-dir", patch_dir]);
    let added = |rows: Vec<IndexDailyBar>| {
        rows.into_iter()
            .filter(|b| matches!(b.index_id.code(), "399006" | "000688"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        added(store.read_index_daily_bar().unwrap()),
        added(index_bars)
    );
    let after = store.read_manifest().unwrap();
    assert_eq!(after.latest_trade_date, "2027-01-04");
    let action = store
        .read_corporate_action()
        .unwrap()
        .into_iter()
        .find(|a| a.security_id.code() == "510300" && a.ex_date == date("2027-01-04"))
        .unwrap();
    assert_eq!(action.cum_adj_factor, n("2.0251113812"));
    let parts = after.tables.daily_bar.unwrap().partitions;
    for p in before.tables.daily_bar.unwrap().partitions {
        assert!(parts.contains(&p));
    }
    assert!(parts.iter().any(|p| p.year == 2027));
    run(&["verify"]);
    let prior_calendar = before.tables.trading_calendar.unwrap().path;
    assert_ne!(prior_calendar, after.tables.trading_calendar.unwrap().path);
    let prior_calendar = store.root().join(prior_calendar);
    let orphan = store.data_dir().join("orphan.parquet");
    std::fs::copy(&prior_calendar, &orphan).unwrap();
    std::fs::File::open(&orphan)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH)
        .unwrap();
    run(&["gc"]);
    assert!(prior_calendar.is_file());
    assert_eq!(
        std::fs::read(orphan).unwrap(),
        std::fs::read(prior_calendar).unwrap()
    );
    run(&["verify"]);
    let mut events = vec![];
    for file in std::fs::read_dir(store.logs_dir()).unwrap() {
        let path = file.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy();
        if !name.ends_with(".jsonl") && !name.ends_with(".jsonl.gz") {
            continue;
        }
        let log = qsuite_ingest::read_audit_log_text(&path).unwrap();
        let rows: Vec<serde_json::Value> = log
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows[0]["event"], "run_started");
        let finished = rows.last().unwrap();
        assert_eq!(finished["event"], "run_finished");
        let expected_failure =
            rows[0]["command"] == "build" && rows[0]["cutoff_date"] == "2027-01-04";
        assert_eq!(finished["ok"], !expected_failure);
        events.extend(rows);
    }
    assert!(
        events
            .iter()
            .any(|r| r["event"] == "industry_unassigned" && r["security_id"] == "600003.SH")
    );
    assert!(
        events
            .iter()
            .any(|r| r["rule"] == "differential_distribution")
    );
    assert!(
        events
            .iter()
            .any(|r| r["source"] == "eastmoney.EM2016" && r["key"] == "600001.SH")
    );
}

#[test]
#[ignore = "uses live public HTTP and BaoStock sources"]
fn live_v1_sample_sync_and_verify() {
    let tmp = tempfile::tempdir().unwrap();
    for args in [
        &["sync", "--until", "2005-04-08"][..],
        &["verify"],
        &["status"],
    ] {
        qdata::run_live(
            cli(tmp.path(), args),
            chrono::Utc::now(),
            &mut std::io::stdout(),
        )
        .unwrap();
    }
}
