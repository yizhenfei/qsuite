use std::{fs, path::Path, process::Command, sync::Arc, time::Duration};

#[path = "../../../crates/qsuite-ingest/tests/support/security.rs"]
mod security;
use security::xlsx;

use chrono::{DateTime, Utc};
use clap::Parser;
use qdata::{Cli, resolve_cutoff_date, run_live, run_with_client};
use qsuite_core::{CALENDAR_START_DATE, TradeDate};
use qsuite_ingest::{
    HttpClient, HttpConfig, HttpResponse, HttpTransport, IngestError, SINA_CALENDAR_URL,
};
use qsuite_store::DataStore;
use tempfile::tempdir;

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn now() -> DateTime<Utc> {
    "2026-12-05T07:30:00Z".parse().unwrap()
}

#[test]
fn cutoff_date_rules() {
    let midnight = "2026-12-04T16:30:00Z".parse().unwrap();
    assert_eq!(
        resolve_cutoff_date(midnight, false, None).unwrap(),
        date("2026-12-04")
    );
    let before_close = "2026-12-05T07:29:00Z".parse().unwrap();
    assert!(
        resolve_cutoff_date(before_close, true, None)
            .unwrap_err()
            .contains("15:30 Asia/Shanghai")
    );
    assert_eq!(
        resolve_cutoff_date(now(), true, None).unwrap(),
        date("2026-12-05")
    );
    let valid = date("1990-12-21");
    assert_eq!(
        resolve_cutoff_date(now(), false, Some(valid)).unwrap(),
        valid
    );
    assert!(resolve_cutoff_date(now(), false, Some(date("1990-12-18"))).is_err());
    let err = resolve_cutoff_date(now(), false, Some(date("2026-12-05"))).unwrap_err();
    assert!(err.contains("2026-12-05") && err.contains("2026-12-04"));
}

struct CalendarSources;

impl HttpTransport for CalendarSources {
    fn get(&self, url: &str, _: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let body: &[u8] = match url {
            // _139, version 0, offsets 0..=2, one run covering all three weekdays.
            SINA_CALENDAR_URL => br#"var datelist="LC/AAACAAb";"#,
            "https://q.stock.sohu.com/hisHq?code=zs_000001&start=19900101&end=19901231" =>
                br#"[{"status":0,"hq":[["1990-12-21","1"],["1990-12-20","1"],["1990-12-19","1"]]}]"#,
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get?param=sh000001,day,1990-01-01,1990-12-31,320," =>
                br#"{"code":0,"data":{"sh000001":{"day":[["1990-12-19","1"],["1990-12-20","1"],["1990-12-21","1"]]}}}"#,
            _ => return security::SecuritySources.get(url,&[]),
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into(),
        })
    }
}

fn cli(home: &Path, args: &[&str]) -> Cli {
    let config = home.join("qsuited.toml");
    let mut options = fs::OpenOptions::new();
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

#[test]
fn offline_fetch_build_verify_status_gc_and_sync() {
    let root = tempdir().unwrap();
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..HttpConfig::default()
        },
        Arc::new(CalendarSources),
    );
    let run = |args: &[&str]| {
        let mut out = Vec::new();
        run_with_client(cli(root.path(), args), now(), &client, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    };
    let store = DataStore::new(root.path().join("market"));
    assert!(
        run_with_client(
            cli(root.path(), &["verify", "--only", "calendar"]),
            now(),
            &client,
            &mut Vec::new()
        )
        .unwrap_err()
        .contains("manifest not found")
    );
    assert!(!store.root().exists());
    assert!(
        run(&["fetch", "--only", "calendar", "--until", "1990-12-21"])
            .contains("fetched=3 skipped_frozen=0")
    );
    assert!(
        run(&["build", "--only", "calendar", "--until", "1990-12-21"])
            .contains("latest_trade_date=1990-12-21 rows=3")
    );
    assert!(
        run(&["verify", "--only", "calendar"])
            .contains("rows=3 start=1990-12-19 latest=1990-12-21")
    );
    let status = run(&["status"]);
    assert!(status.contains("trading_calendar: path="));
    assert!(status.contains("raw_cache: payloads=3 meta=3 total_bytes="));
    let prior_calendar = store
        .read_manifest()
        .unwrap()
        .tables
        .trading_calendar
        .unwrap();
    let prior_calendar_path = store.root().join(prior_calendar.path);
    assert!(
        run(&["build", "--only", "calendar", "--until", "1990-12-20"])
            .contains("latest_trade_date=1990-12-20 rows=2")
    );
    let orphan = store.data_dir().join("orphan.parquet");
    fs::copy(&prior_calendar_path, &orphan).unwrap();
    let older_than_24h = std::time::SystemTime::from(now()) - Duration::from_secs(25 * 3600);
    fs::File::open(&orphan)
        .unwrap()
        .set_modified(older_than_24h)
        .unwrap();
    assert!(
        run_with_client(
            cli(root.path(), &["gc", "--min-age-secs", "0"]),
            now(),
            &client,
            &mut Vec::new()
        )
        .unwrap_err()
        .contains("86400")
    );
    assert!(orphan.is_file());
    assert!(
        run(&["gc"])
            .split_whitespace()
            .any(|s| s == "removed_files=0")
    );
    assert_eq!(
        fs::read(orphan).unwrap(),
        fs::read(&prior_calendar_path).unwrap()
    );
    assert!(prior_calendar_path.is_file());
    let sync_out = run(&["sync", "--only", "calendar", "--until", "1990-12-21"]);
    assert!(sync_out.contains("fetched=2 skipped_frozen=1 rows=3 latest_trade_date=1990-12-21"));
    assert!(!sync_out.contains("calendar/sina_klc_td_sh.txt"));
    assert!(sync_out.contains("[fetch] [2/3] calendar/sohu_000001_sh/1990.json"));
    assert!(sync_out.contains("[fetch] [3/3] calendar/tencent_000001_sh/1990.json"));
    assert!(sync_out.contains("[fetch] calendar done (fetched=2, skipped_frozen=1)"));
    assert!(sync_out.contains("[build] calendar done (rows=3, latest_trade_date=1990-12-21)"));
    assert!(sync_out.contains("[verify] calendar ok (rows=3, 1990-12-19..=1990-12-21)"));
    assert_eq!(
        store.verify_trading_calendar().unwrap().dates(),
        &[CALENDAR_START_DATE, date("1990-12-20"), date("1990-12-21")]
    );
    let mut failed = Vec::new();
    let mut passed = Vec::new();
    for entry in fs::read_dir(store.logs_dir()).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.ends_with(".jsonl") && !name.ends_with(".jsonl.gz") {
            continue;
        }
        let log = qsuite_ingest::read_audit_log_text(&path).unwrap();
        let start = log.lines().next().unwrap();
        let finish = log.lines().last().unwrap();
        assert!(start.contains("\"run_started\"") && finish.contains("\"run_finished\""));
        let stem = name
            .strip_suffix(".jsonl.gz")
            .or_else(|| name.strip_suffix(".jsonl"))
            .unwrap();
        let command = stem.rsplit('_').next().unwrap().to_owned();
        if finish.contains("\"ok\":true") {
            passed.push(command);
        } else {
            assert!(finish.contains("\"ok\":false"));
            failed.push(command);
        }
    }
    passed.sort();
    assert_eq!(passed, ["build", "build", "fetch", "sync", "verify"]);
    assert!(failed.is_empty());
}

#[test]
fn binary_cli_invocations() {
    let tmp = tempdir().unwrap();
    let home = tmp.path().join("home");
    use std::io::Write as _;

    let mut config = tempfile::Builder::new()
        .prefix("qsuited.toml")
        .rand_bytes(0)
        .tempfile_in(tmp.path())
        .unwrap();
    writeln!(config, "[paths]\nhome_dir = 'home'").unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_qdata"))
            .current_dir(tmp.path())
            .arg("--config")
            .arg(config.path())
            .args(args)
            .output()
            .unwrap()
    };
    let fresh = run(&["status"]);
    assert!(fresh.status.success());
    assert!(fresh.stderr.is_empty());
    assert_eq!(
        String::from_utf8(fresh.stdout).unwrap(),
        "manifest: not initialized\nraw_cache: payloads=0 meta=0 total_bytes=0\n"
    );
    assert!(!home.exists());
    assert!(
        !run(&["build", "--include-today", "--until", "2099-01-01"])
            .status
            .success()
    );
    let missing = run(&["verify"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stdout).contains("home/market/manifest.json"));
    assert!(!home.exists());

    for flag in ["--home", "--data-root"] {
        let legacy = run(&["status", flag, "old"]);
        assert!(!legacy.status.success());
        assert!(
            String::from_utf8_lossy(&legacy.stderr)
                .contains(&format!("unexpected argument '{flag}'"))
        );
    }

    let unsupported = run(&["fetch", "--only", "market"]);
    assert!(!unsupported.status.success());
    assert!(
        String::from_utf8(unsupported.stderr)
            .unwrap()
            .contains("security_info/")
    );

    config.as_file_mut().set_len(0).unwrap();
    let no_home = Command::new(env!("CARGO_BIN_EXE_qdata"))
        .current_dir(tmp.path())
        .env("QSUITE_HOME", &home)
        .env("QSUITE_DATA_ROOT", &home)
        .args(["status", "--config", config.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!no_home.status.success());
    assert!(String::from_utf8_lossy(&no_home.stderr).contains("[paths].home_dir"));
    assert!(!tmp.path().join("data").exists());
}

#[test]
#[ignore]
fn live_calendar_sync_and_verify() {
    const MIN_CALENDAR_ROWS: usize = 8000;
    let root = tempdir().unwrap();
    run_live(
        cli(root.path(), &["sync", "--only", "calendar"]),
        Utc::now(),
        &mut std::io::sink(),
    )
    .unwrap();
    let cal = DataStore::new(root.path().join("market"))
        .verify_trading_calendar()
        .unwrap();
    assert_eq!(cal.first(), CALENDAR_START_DATE);
    assert!(cal.len() > MIN_CALENDAR_ROWS);
}

#[test]
fn offline_security_cli_fetch_build_verify_status_and_sync() {
    let root = tempdir().unwrap();
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(CalendarSecurityMarket),
    );
    let run = |args: &[&str]| {
        let mut out = Vec::new();
        qdata::run_with_transports(
            cli(root.path(), args),
            now(),
            &client,
            &mut || Ok(Box::new(market::MarketBao)),
            &mut out,
        )
        .unwrap();
        String::from_utf8(out).unwrap()
    };
    let sync = run(&["sync", "--until", "1990-12-21"]);
    assert!(sync.contains("[fetch] security"));
    assert!(
        sync.find("[verify] calendar ok").unwrap() < sync.find("[verify] security ok").unwrap()
    );
    assert!(sync.contains("[verify] security ok (rows=1)"));
    for stage in ["fetch", "build", "sync"] {
        let output = run(&[stage, "--only", "security", "--until", "2020-01-01"]);
        assert!(!output.contains("calendar"));
        assert!(output.contains("security done"));
    }
    let verification = run(&["verify", "--only", "security"]);
    assert!(
        verification.contains("security ok (rows=16)"),
        "{verification}"
    );
    assert!(run(&["status"]).contains("security_info: path="));
}

#[path = "../../../crates/qsuite-ingest/tests/support/index.rs"]
mod index;
fn equity_fixture(url: &str, date: &str) -> Option<HttpResponse> {
    if !url.contains("RPT_F10_EH_EQUITY") {
        return None;
    }
    let body = if url.contains(&date[..4]) {
        format!(
            r#"{{"result":{{"pages":1,"data":[
            {{"SECUCODE":"600000.SH","END_DATE":"{date}","TOTAL_SHARES":1000,"LISTED_A_SHARES":500}},
            {{"SECUCODE":"600001.SH","END_DATE":"{date}","TOTAL_SHARES":2000,"LISTED_A_SHARES":1000}}
        ]}}}}"#
        )
    } else {
        r#"{"result":null}"#.into()
    };
    Some(HttpResponse {
        url: url.into(),
        status: 200,
        body: body.into_bytes(),
    })
}

struct AllSources;
impl HttpTransport for AllSources {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        use qsuite_ingest::{SSE_STOCK_MAIN_URL, em_orginfo_page_url};
        if let Some(response) = equity_fixture(url, "1990-12-19") {
            return Ok(response);
        }
        if let Some(response) = index::daily_response(url, headers, &index::BAR_DATES) {
            return Ok(response);
        }
        let body = if let Some(response) = index::IndexSources::constituent_response(url, headers) {
            return Ok(response);
        } else if url == SSE_STOCK_MAIN_URL {
            r#"{"result":[{"A_STOCK_CODE":"600000","SEC_NAME_CN":"A","LIST_DATE":"19901219"},{"A_STOCK_CODE":"600001","SEC_NAME_CN":"B","LIST_DATE":"19901219"}]}"#.to_owned()
        } else if url == em_orginfo_page_url(1) {
            r#"{"result":{"pages":1,"data":[{"SECUCODE":"600000.SH","LISTING_DATE":"1990-12-19"},{"SECUCODE":"600001.SH","LISTING_DATE":"1990-12-19"}]}}"#.into()
        } else if url.contains("code=zs_000001") || url.contains("param=sh000001") {
            let rows = ["1990-12-19", "1990-12-20", "1990-12-21"]
                .into_iter()
                .chain(index::BAR_DATES)
                .filter(|d| url.contains(&d[..4]))
                .map(|d| format!(r#"["{d}","1"]"#))
                .collect::<Vec<_>>()
                .join(",");
            if url.contains("sohu") {
                format!(r#"[{{"status":0,"hq":[{rows}]}}]"#)
            } else {
                format!(r#"{{"code":0,"data":{{"sh000001":{{"day":[{rows}]}}}}}}"#)
            }
        } else if url.contains("monthList?month=") {
            let rows = index::BAR_DATES
                .iter()
                .filter(|d| url.ends_with(&d[..7]))
                .map(|d| format!(r#"{{"jyrq":"{d}","jybz":"1"}}"#))
                .collect::<Vec<_>>()
                .join(",");
            format!(r#"{{"data":[{rows}]}}"#)
        } else {
            return CalendarSources.get(url, headers);
        };
        Ok(HttpResponse {
            url: url.into(),
            status: 200,
            body: body.into_bytes(),
        })
    }
}
#[path = "support/index_daily.rs"]
mod index_daily;

#[test]
fn offline_index_cli_fetch_build_verify_status_and_sync() {
    let tmp = tempdir().unwrap();
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(AllSources),
    );
    let calls = std::cell::Cell::new(0);
    let run = |args: &[&str]| {
        let mut buf = Vec::new();
        qdata::run_with_transports(
            cli(tmp.path(), args),
            now(),
            &http,
            &mut || {
                calls.set(calls.get() + 1);
                Ok(Box::new(index::FixedBaoStock))
            },
            &mut buf,
        )
        .unwrap();
        String::from_utf8(buf).unwrap()
    };
    let until = "2025-09-08";
    assert!(run(&["fetch", "--only", "index", "--until", until]).contains("[fetch] index done"));
    assert_eq!(calls.get(), 3);
    let mut output = Vec::new();
    // The index fixtures end at the index boundary. Fail the following market
    // connection explicitly and verify the completed stages of default sync.
    let err = qdata::run_with_transports(
        cli(tmp.path(), &["sync", "--until", until]),
        now(),
        &http,
        &mut || Err(IngestError::InvalidUrl("market fixture boundary".into())),
        &mut output,
    )
    .unwrap_err();
    assert!(err.contains("market fixture boundary"));
    let full = String::from_utf8(output).unwrap();
    // Single atomic publish: failing during market fetch leaves no published manifest.json.
    assert!(full.contains("[build] calendar cutoff="));
    assert!(full.contains("[build] security cutoff="));
    assert!(full.contains("[build] index cutoff="));
    assert!(!tmp.path().join("market/manifest.json").exists());
    // Raw calendar/security caches are populated; publish prerequisites explicitly for `--only index`.
    run(&["build", "--only", "calendar", "--until", until]);
    run(&["build", "--only", "security", "--until", until]);
    for stage in ["build", "verify", "sync"] {
        let mut args = vec![stage, "--only", "index"];
        if stage != "verify" {
            args.extend(["--until", until]);
        }
        let output = run(&args);
        assert!(output.contains("bars=58, constituents=7"), "{output}");
    }
    assert_eq!(calls.get(), 3);
    let status = run(&["status"]);
    assert!(
        status.contains("index_daily_bar:")
            && status.contains("index_constituent:")
            && status.contains("index_info:")
    );
    let store = DataStore::new(tmp.path().join("market"));
    let cache = qsuite_ingest::RawCache::new(store.raw_dir());
    index_daily::seed(&cache, date(until), &index::BAR_DATES);
    assert!(
        run(&["build", "--only", "index", "--until", until]).contains("bars=61, constituents=7")
    );
    let bars = store.read_index_daily_bar().unwrap();
    let added: Vec<_> = bars
        .iter()
        .filter(|b| matches!(b.index_id.code(), "399006" | "000688"))
        .collect();
    assert_eq!(added.len(), 3);
    for bar in added {
        assert_eq!(bar.volume, 12345);
        assert_eq!(bar.amount, "98765432123.4567".parse().unwrap());
        assert_eq!(bar.pre_close, 100.into());
        assert_eq!(bar.close, "100.1234".parse().unwrap());
    }
    fs::rename(
        cache.root().join("tushare/index_daily"),
        tmp.path().join("saved"),
    )
    .unwrap();
    assert!(run(&["sync", "--only", "index", "--until", until]).contains("bars=61,"));
    assert!(run(&["verify", "--only", "index"]).contains("bars=61,"));
    let manifest_path = tmp.path().join("market/manifest.json");
    let orig_manifest = fs::read_to_string(&manifest_path).unwrap();
    let mut tampered: serde_json::Value = serde_json::from_str(&orig_manifest).unwrap();
    let orig_rows = tampered["tables"]["index_info"]["row_count"]
        .as_u64()
        .unwrap();
    tampered["tables"]["index_info"]["row_count"] = serde_json::json!(orig_rows + 1);
    fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&tampered).unwrap(),
    )
    .unwrap();
    let err = qdata::run_with_transports(
        cli(tmp.path(), &["verify", "--only", "index"]),
        now(),
        &http,
        &mut || unreachable!(),
        &mut Vec::new(),
    )
    .unwrap_err();
    assert!(err.contains("index_info"), "{err}");

    let mut info_rows = store.read_index_info().unwrap();
    let info_rel = tampered["tables"]["index_info"]["path"]
        .as_str()
        .unwrap()
        .to_owned();
    let info_abs = tmp.path().join("market").join(&info_rel);
    let orig_info_bytes = fs::read(&info_abs).unwrap();
    let target_row = info_rows
        .iter_mut()
        .find(|row| row.daily_end.is_some())
        .unwrap();
    target_row.daily_end = target_row.daily_start;
    qsuite_store::write_index_info_parquet(&info_abs, &info_rows).unwrap();
    let (new_size, new_sha) = qsuite_store::hash_and_size_file(&info_abs).unwrap();
    tampered["tables"]["index_info"]["row_count"] = serde_json::json!(orig_rows);
    tampered["tables"]["index_info"]["byte_size"] = serde_json::json!(new_size);
    tampered["tables"]["index_info"]["sha256"] = serde_json::json!(new_sha);
    fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&tampered).unwrap(),
    )
    .unwrap();
    let err = qdata::run_with_transports(
        cli(tmp.path(), &["verify", "--only", "index"]),
        now(),
        &http,
        &mut || unreachable!(),
        &mut Vec::new(),
    )
    .unwrap_err();
    assert!(err.contains("index_info"), "{err}");

    fs::write(&info_abs, orig_info_bytes).unwrap();
    fs::write(&manifest_path, orig_manifest).unwrap();
    assert!(run(&["verify", "--only", "index"]).contains("bars=61,"));
    assert_eq!(store.read_index_daily_bar().unwrap(), bars);
    assert_eq!(calls.get(), 3);
}

#[path = "../../../crates/qsuite-ingest/tests/support/industry.rs"]
mod industry;
#[path = "../../../crates/qsuite-ingest/tests/support/market.rs"]
mod market;

struct CalendarSecurityMarket;
impl HttpTransport for CalendarSecurityMarket {
    fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        if let Some(response) = equity_fixture(url, "1990-12-19") {
            return Ok(response);
        }
        if url.contains("1991")
            && (url.contains("code=zs_000001") || url.contains("param=sh000001"))
        {
            let body = if url.contains("sohu") {
                r#"[{"status":0,"hq":[["1991-01-02","1"]]}]"#
            } else {
                r#"{"code":0,"data":{"sh000001":{"day":[["1991-01-02","1"]]}}}"#
            };
            return Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: body.as_bytes().into(),
            });
        }
        industry::IndustrySources
            .get(url, headers)
            .or_else(|_| market::MarketSources.get(url, headers))
            .or_else(|_| CalendarSources.get(url, headers))
    }
}
#[test]
fn offline_market_cli_fetch_build_verify_status_and_sync() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let tmp = tempfile::Builder::new()
        .prefix(&format!(
            "qdata-market-{}-",
            SEQ.fetch_add(1, Ordering::Relaxed)
        ))
        .tempdir()
        .unwrap();
    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            ..Default::default()
        },
        Arc::new(CalendarSecurityMarket),
    );
    let connections = std::cell::Cell::new(0);
    let run = |args: &[&str]| {
        let mut out = vec![];
        qdata::run_with_transports(
            cli(tmp.path(), args),
            now(),
            &client,
            &mut || {
                connections.set(connections.get() + 1);
                Ok(Box::new(market::MarketBao))
            },
            &mut out,
        )
        .map(|()| String::from_utf8(out).unwrap())
    };
    let until = "1990-12-21";
    assert!(
        run(&["fetch", "--only", "market", "--until", until])
            .unwrap_err()
            .contains("security_info/")
    );
    let full = run(&["sync", "--until", until]).unwrap();
    assert!(
        full.find("[verify] calendar ok").unwrap() < full.find("[verify] security ok").unwrap()
    );
    assert!(full.find("[index] skipped").unwrap() < full.find("[fetch] market").unwrap());
    assert!(full.contains("[verify] market ok (actions=1, bars=3)"));
    assert!(
        run(&["fetch", "--only", "market", "--until", until])
            .unwrap()
            .contains("daily_bar (succeeded=0, skipped=1")
    );
    let rebuilt = run(&["build", "--only", "market", "--force", "--until", until]).unwrap();
    assert!(
        rebuilt.contains("[build] market reconcile")
            && rebuilt.contains("[build] market staging")
            && rebuilt.contains("[build] market done (actions=1, partitions=1)")
    );
    let patch_dir = tmp.path().join("custom_patches");
    fs::create_dir(&patch_dir).unwrap();
    fs::write(
        patch_dir.join("regime.toml"),
        r#"
[[unlimited_dates]]
security_id = "600000.SH"
dates = ["1990-12-20"]
reason = "测试自定义补丁目录加载"
"#,
    )
    .unwrap();
    assert!(
        run(&[
            "build",
            "--only",
            "market",
            "--force",
            "--until",
            until,
            "--patch-dir",
            patch_dir.to_str().unwrap(),
        ])
        .is_ok()
    );
    assert!(
        run(&[
            "build",
            "--only",
            "market",
            "--until",
            until,
            "--patch-dir",
            tmp.path().join("missing_patch_dir").to_str().unwrap(),
        ])
        .is_err()
    );
    let verified = run(&["verify", "--only", "market"]).unwrap();
    assert!(
        verified.contains("[verify] market daily_bar") && verified.contains("actions=1, bars=3")
    );
    assert!(
        run(&["sync", "--only", "market", "--until", until])
            .unwrap()
            .contains("[verify] market ok")
    );
    let status = run(&["status"]).unwrap();
    assert!(
        status.contains("corporate_action:")
            && status.contains("daily_bar: partitions=1")
            && status.contains("year=1990")
    );
    assert!(status.contains("security_industry:"));
    for stage in ["fetch", "build", "sync", "verify"] {
        let mut args = vec![stage, "--only", "industry"];
        if stage != "verify" {
            args.extend(["--until", until]);
        }
        assert!(run(&args).unwrap().contains("industry"));
    }
    assert_eq!(connections.get(), 2);
    let store = DataStore::new(tmp.path().join("market"));
    let before = store.read_manifest().unwrap();
    assert!(run(&["build", "--until", "1991-01-02"]).is_err());
    assert_eq!(before, store.read_manifest().unwrap());
    let advanced = run(&["sync", "--until", "1991-01-02"]).unwrap();
    assert!(advanced.contains("[verify] market ok (actions=1, bars=4)"));
    assert_eq!(
        store.read_manifest().unwrap().latest_trade_date,
        "1991-01-02"
    );
    assert!(run(&["status"]).unwrap().contains("year=1991"));
    assert_eq!(
        store.verify_security_industry().unwrap()[0].industry,
        "股份制银行"
    );
    let before = store.read_manifest().unwrap();
    fs::write(
        store.raw_dir().join("industry/f10/orginfo_1.json"),
        b"truncated",
    )
    .unwrap();
    let err = run(&["build", "--until", until]).unwrap_err();
    assert!(err.contains("industry/f10/orginfo_1.json"), "{err}");
    assert_eq!(store.read_manifest().unwrap(), before);
}

#[test]
fn offline_default_sync_publishes_nine_tables_and_build_failure_is_atomic() {
    use qsuite_ingest::{
        AuditEvent, AuditRecord, BaoStockIndexKind, BaoStockTransport, RawCache,
        SSE_STOCK_MAIN_URL, em_orginfo_page_url, sina_corp_info_url,
    };
    struct Sources;
    impl HttpTransport for Sources {
        fn get(&self, url: &str, headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
            if let Some(response) = equity_fixture(url, "2005-04-08") {
                return Ok(response);
            }
            if let Ok(response) = industry::IndustrySources.get(url, headers) {
                return Ok(response);
            }
            let text = if url == SSE_STOCK_MAIN_URL || url == em_orginfo_page_url(1) {
                String::from_utf8(AllSources.get(url, headers)?.body)
                    .unwrap()
                    .replace("19901219", "20050408")
                    .replace("1990-12-19", "2005-04-08")
            } else if url.contains("/hisdata/klc_kl.js") {
                r#"var KLC_KL_sh600000="";"#.into()
            } else if url.contains("code=cn_60000") {
                let rows = index::BAR_DATES
                    .iter()
                    .map(|d| format!(r#"["{d}","10","10","0","0%","10","10","1","0.1"]"#))
                    .collect::<Vec<_>>()
                    .join(",");
                format!(r#"[{{"status":0,"hq":[{rows}]}}]"#)
            } else if url.contains("vISSUE_ShareBonus") {
                r#"<table id="sharebonus_1"></table><table id="sharebonus_2"></table>"#.into()
            } else if url == sina_corp_info_url("600001") {
                String::new()
            } else if let Ok(response) = market::MarketSources.get(url, headers) {
                return Ok(response);
            } else {
                return AllSources.get(url, headers);
            };
            Ok(HttpResponse {
                url: url.into(),
                status: 200,
                body: text.into_bytes(),
            })
        }
    }
    struct Bao;
    impl BaoStockTransport for Bao {
        fn query_hs300(
            &mut self,
            date: TradeDate,
        ) -> Result<qsuite_ingest::BaoStockSnapshot, IngestError> {
            index::FixedBaoStock.query_hs300(date)
        }
        fn query_index_stocks(
            &mut self,
            kind: BaoStockIndexKind,
            date: TradeDate,
        ) -> Result<qsuite_ingest::BaoStockSnapshot, IngestError> {
            index::FixedBaoStock.query_index_stocks(kind, date)
        }
        fn query_stock_industry(
            &mut self,
            code: Option<qsuite_core::SecurityId>,
        ) -> Result<Vec<qsuite_ingest::BaoStockIndustryRow>, IngestError> {
            market::MarketBao.query_stock_industry(code)
        }
        fn query_dividend(
            &mut self,
            _: qsuite_core::SecurityId,
            _: i32,
        ) -> Result<Vec<qsuite_ingest::BaoStockDividendRow>, IngestError> {
            Ok(vec![])
        }
        fn query_daily_k(
            &mut self,
            _: qsuite_core::SecurityId,
            start: TradeDate,
            end: TradeDate,
        ) -> Result<Vec<qsuite_ingest::BaoStockDailyBar>, IngestError> {
            Ok(index::BAR_DATES
                .map(date)
                .into_iter()
                .filter(|d| start <= *d && *d <= end)
                .map(|trade_date| qsuite_ingest::BaoStockDailyBar {
                    trade_date,
                    pre_close: 10.into(),
                    open: 10.into(),
                    high: 10.into(),
                    low: 10.into(),
                    close: 10.into(),
                    volume: 100,
                    amount: 1000.into(),
                    trade_status: qsuite_core::TradeStatus::Trading,
                    is_st: false,
                })
                .collect())
        }
    }
    use std::sync::atomic::{AtomicUsize, Ordering};
    static SEQ: AtomicUsize = AtomicUsize::new(0);
    let tmp = tempfile::Builder::new()
        .prefix(&format!("qs-nine-{}-", SEQ.fetch_add(1, Ordering::Relaxed)))
        .tempdir()
        .unwrap();
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(Sources),
    );
    let until = "2006-01-04";
    let mut out = vec![];
    qdata::run_with_transports(
        cli(tmp.path(), &["sync", "--until", until]),
        now(),
        &http,
        &mut || Ok(Box::new(Bao)),
        &mut out,
    )
    .unwrap();
    let output = String::from_utf8(out).unwrap();
    let mut stages = output.as_str();
    for label in [
        "calendar",
        "security",
        "index",
        "market",
        "industry",
        "share-capital",
        "etf-nav",
    ] {
        stages = stages
            .split_once(&format!("[verify] {label} ok"))
            .unwrap()
            .1;
    }
    assert!(
        output.contains("[verify] snapshot start")
            && output.contains("[verify] snapshot table daily_bar ok")
    );
    let store = DataStore::new(tmp.path().join("market"));
    // Initial full sync publishes atomically once with zero archived history.
    let history_dir = store.root().join("manifest.history");
    let history_count = || {
        if !history_dir.exists() {
            return 0;
        }
        fs::read_dir(&history_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "json"))
            .count()
    };
    assert_eq!(history_count(), 0);
    let v1_bytes = fs::read(store.manifest_path()).unwrap();
    let v1_id = qsuite_store::manifest_id_of_bytes(&v1_bytes);
    let mut manifest = store.read_manifest().unwrap();
    let t = &manifest.tables;
    assert!(
        t.trading_calendar.is_some()
            && t.security_info.is_some()
            && t.index_daily_bar.is_some()
            && t.index_constituent.is_some()
            && t.daily_bar.is_some()
            && t.corporate_action.is_some()
            && t.security_industry.is_some()
            && t.share_capital.is_some()
            && t.etf_nav.is_some()
    );
    assert_eq!(store.verify_security_industry().unwrap().len(), 2);
    assert_eq!(manifest.latest_trade_date, until);
    assert_eq!(store.verify_share_capital().unwrap().len(), 2);
    let mut out = vec![];
    qdata::run_with_transports(
        cli(tmp.path(), &["build", "--until", until]),
        now(),
        &http,
        &mut || panic!("offline build should not open BaoStock"),
        &mut out,
    )
    .unwrap();
    assert_eq!(history_count(), 1);
    let mut histories: Vec<_> = fs::read_dir(&history_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    histories.sort();
    assert_eq!(histories, vec![format!("{v1_id}.json")]);
    let v2_bytes = fs::read(store.manifest_path()).unwrap();
    let v2_id = qsuite_store::manifest_id_of_bytes(&v2_bytes);
    assert_ne!(v1_id, v2_id);

    // Re-committing identical manifest bytes creates no additional history archive.
    let v2_manifest = store.read_manifest().unwrap();
    store.begin_publish().unwrap().commit(v2_manifest).unwrap();
    assert_eq!(fs::read(store.manifest_path()).unwrap(), v2_bytes);
    assert_eq!(history_count(), 1);

    for stage in ["fetch", "build", "sync", "verify"] {
        let mut args = vec![stage, "--only", "share-capital"];
        if stage != "verify" {
            args.extend(["--until", until]);
        }
        let mut out = vec![];
        qdata::run_with_transports(
            cli(tmp.path(), &args),
            now(),
            &http,
            &mut || panic!("share-capital should not open BaoStock"),
            &mut out,
        )
        .unwrap();
        let output = String::from_utf8(out).unwrap();
        assert!(output.contains("share-capital done") || output.contains("share-capital ok"));
    }
    manifest = store.read_manifest().unwrap();

    let cache = RawCache::new(store.raw_dir());
    let published_paths = || {
        let mut paths = Vec::new();
        for dir in [store.data_dir(), store.daily_bar_dir(), store.staging_dir()] {
            paths.extend(
                fs::read_dir(dir)
                    .unwrap()
                    .map(|entry| entry.unwrap().path()),
            );
        }
        paths.sort();
        paths
    };
    for (with_industry, path) in [
        (true, "industry/sina/nodes.json"),
        (false, "industry/sw/sector_1.json"),
    ] {
        if !with_industry {
            manifest.tables.security_industry = None;
            fs::write(
                store.manifest_path(),
                serde_json::to_vec(&manifest).unwrap(),
            )
            .unwrap();
        }
        fs::remove_file(cache.data_path(path)).unwrap();
        fs::remove_file(cache.meta_path(path)).unwrap();
        let before = fs::read(store.manifest_path()).unwrap();
        let paths_before = published_paths();
        let mut out = vec![];
        let err = qdata::run_with_transports(
            cli(tmp.path(), &["build", "--until", until]),
            now(),
            &http,
            &mut || panic!("offline build should not open BaoStock"),
            &mut out,
        )
        .unwrap_err();
        assert!(err.contains(path), "{err}");
        let output = String::from_utf8(out).unwrap();
        assert!(output.contains("[build] index cutoff="), "{output}");
        assert!(!output.contains("[build] market"), "{output}");
        assert_eq!(fs::read(store.manifest_path()).unwrap(), before);
        assert_eq!(published_paths(), paths_before);
        assert!(fs::read_dir(store.logs_dir()).unwrap().any(|entry| {
            fs::read_to_string(entry.unwrap().path())
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<AuditRecord>(line).unwrap())
                .any(|record| {
                    matches!(record.event, AuditEvent::RunFinished {
                        command, ok: false, error: Some(error), ..
                    } if command == "build" && error == err)
                })
        }));
    }
}
