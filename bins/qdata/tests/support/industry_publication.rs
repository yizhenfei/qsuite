use super::{cli, date, index_daily, sources};
use qsuite_ingest::{HttpClient, HttpConfig, RawCache, read_audit_log_text};
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::{fs, sync::Arc, time::Duration};

#[test]
fn single_and_snapshot_builds_block_replaced_membership_until_repaired() {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path().join("market"));
    let cache = RawCache::new(store.raw_dir());
    let http = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..Default::default()
        },
        Arc::new(sources::Sources),
    );
    let patches = super::fixture_patches(tmp.path());
    let run = |args: &[&str]| {
        let mut args = args.to_vec();
        if matches!(args[0], "build" | "sync") && !args.contains(&"--only") {
            args.extend(["--patch-dir", patches.to_str().unwrap()]);
        }
        qdata::run_with_transports(
            cli(tmp.path(), &args),
            "2027-01-05T08:00:00Z".parse().unwrap(),
            &http,
            &mut || Ok(Box::new(sources::Bao)),
            &mut Vec::new(),
        )
    };
    let cutoff = "2026-12-31";
    run(&["fetch", "--until", cutoff]).unwrap();
    cache
        .write(
            "market/risk_history/notice/600001.SH.html",
            "fixture",
            200,
            "自2025年8月25日起进入退市整理期".as_bytes(),
        )
        .unwrap();
    index_daily::seed(&cache, date(cutoff), sources::DAYS);

    // The next simulated fetch replaces this whole page and drops 600002.
    let path = "industry/sw/801780_1.json";
    let mut page: Value = serde_json::from_slice(&cache.read_verified(path).unwrap().0).unwrap();
    page["data"]["results"]
        .as_array_mut()
        .unwrap()
        .push(json!({"stockcode":"600002","stockname":"B","beginningdate":"2025-09-01"}));
    page["data"]["count"] = json!(2);
    let restore_source = || {
        cache
            .write(path, "fixture", 200, &serde_json::to_vec(&page).unwrap())
            .unwrap()
    };
    restore_source();
    run(&["build", "--until", cutoff]).unwrap();
    let pointer = fs::read(store.manifest_path()).unwrap();
    let (id, pinned) = store.open_snapshot(None).unwrap();
    let rows = pinned.verify_security_industry().unwrap();
    let added = rows
        .iter()
        .find(|r| r.security_id.code() == "600002")
        .unwrap();
    assert_eq!(
        (added.in_date, added.out_date, added.sector.as_str()),
        (date("2025-09-01"), None, "银行")
    );
    let blocked = |args: &[&str]| {
        let err = run(args).unwrap_err().to_string();
        assert!(
            err.contains("security_industry coverage loss"),
            "{args:?}: {err}"
        );
        assert!(
            err.contains("600002.SH [2025-09-01, 2027-01-01)"),
            "{args:?}: {err}"
        );
        assert_eq!(fs::read(store.manifest_path()).unwrap(), pointer);
        assert_eq!(store.current_manifest_id().unwrap().as_ref(), Some(&id));
        assert_eq!(store.verify_security_industry().unwrap(), rows);
        assert_eq!(
            store.verify_daily_bar().unwrap(),
            pinned.verify_daily_bar().unwrap()
        );
        assert_eq!(fs::read_dir(store.staging_dir()).unwrap().count(), 0);
    };
    blocked(&["sync", "--only", "industry", "--until", cutoff, "--force"]);
    blocked(&["build", "--only", "industry", "--until", cutoff]);
    blocked(&["build", "--only", "industry", "--until", cutoff, "--force"]);
    blocked(&["build", "--until", cutoff]);
    blocked(&["build", "--until", cutoff, "--force"]);
    fs::rename(
        store.raw_dir().join("tushare/index_daily"),
        tmp.path().join("saved"),
    )
    .unwrap();
    blocked(&["sync", "--until", "2027-01-04"]);
    blocked(&["sync", "--until", "2027-01-04", "--force"]);
    let failed = fs::read_dir(store.logs_dir())
        .unwrap()
        .filter_map(|file| {
            let path = file.unwrap().path();
            let text = read_audit_log_text(&path).ok()?;
            let last: Value = serde_json::from_str(text.lines().last()?).unwrap();
            (last["event"] == "run_finished" && last["ok"] == false).then_some(last)
        })
        .count();
    assert_eq!(failed, 7);
    restore_source();
    run(&["build", "--until", "2027-01-04"]).unwrap();
    run(&["verify"]).unwrap();
    assert_eq!(
        store.read_manifest().unwrap().latest_trade_date,
        "2027-01-04"
    );
    assert_eq!(store.verify_security_industry().unwrap(), rows);
    assert_eq!(pinned.verify_security_industry().unwrap(), rows);
}
