use std::{fs, path::Path, process::Command, sync::Arc, time::Duration};

#[path = "../../../crates/qsuite-ingest/tests/support/security.rs"]
mod security;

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
            "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh000001,day,1990-01-01,1990-12-31,320," =>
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

fn cli(root: &Path, args: &[&str]) -> Cli {
    Cli::try_parse_from(
        ["qdata", "--data-root", root.to_str().unwrap()]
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
    let store = DataStore::new(root.path());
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
    assert!(
        run(&["build", "--only", "calendar", "--until", "1990-12-20"])
            .contains("latest_trade_date=1990-12-20 rows=2")
    );
    assert!(
        run(&["gc", "--min-age-secs", "0"])
            .split_whitespace()
            .any(|s| s == "removed_files=1")
    );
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
        assert_eq!(path.extension().unwrap(), "jsonl");
        let log = fs::read_to_string(&path).unwrap();
        let start = log.lines().next().unwrap();
        let finish = log.lines().last().unwrap();
        assert!(start.contains("\"run_started\"") && finish.contains("\"run_finished\""));
        let command = path
            .file_stem()
            .unwrap()
            .to_str()
            .unwrap()
            .rsplit('_')
            .next()
            .unwrap()
            .to_owned();
        if finish.contains("\"ok\":true") {
            passed.push(command);
        } else {
            assert!(finish.contains("\"ok\":false"));
            failed.push(command);
        }
    }
    passed.sort();
    assert_eq!(passed, ["build", "build", "fetch", "sync", "verify"]);
    assert_eq!(failed, ["verify"]);
}

#[test]
fn binary_cli_invocations() {
    let tmp = tempdir().unwrap();
    let root = tmp.path().join("store");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_qdata"))
            .env("QSUITE_DATA_ROOT", &root)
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
    assert!(!root.exists());
    let unsupported = run(&["fetch", "--only", "index"]);
    assert!(!unsupported.status.success());
    assert!(
        String::from_utf8(unsupported.stderr)
            .unwrap()
            .contains("dataset 'index' is not yet implemented")
    );
    assert!(
        !run(&["build", "--include-today", "--until", "2099-01-01"])
            .status
            .success()
    );
    let override_root = tmp.path().join("override");
    let missing = run(&["verify", "--data-root", override_root.to_str().unwrap()]);
    assert!(!missing.status.success());
    assert!(override_root.join("logs").is_dir());
    assert!(!root.exists());
    assert!(!run(&["verify"]).status.success());
    assert!(root.join("logs").is_dir());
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
    let cal = DataStore::new(root.path())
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
        Arc::new(CalendarSources),
    );
    let run = |args: &[&str]| {
        let mut out = Vec::new();
        run_with_client(cli(root.path(), args), now(), &client, &mut out).unwrap();
        String::from_utf8(out).unwrap()
    };
    let sync = run(&["sync", "--until", "1990-12-21"]);
    assert!(sync.find("[verify] calendar ok").unwrap() < sync.find("[fetch] security").unwrap());
    assert!(sync.contains("[verify] security ok (rows=1)"));
    for stage in ["fetch", "build", "sync"] {
        let output = run(&[stage, "--only", "security", "--until", "2020-01-01"]);
        assert!(!output.contains("calendar"));
        assert!(output.contains("security done"));
    }
    assert!(run(&["verify", "--only", "security"]).contains("security ok (rows=4)"));
    assert!(run(&["status"]).contains("security_info: path="));
}
