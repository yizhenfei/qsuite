#[path = "../../../crates/qsuite-store/tests/support/full_snapshot.rs"]
mod fixture;

#[test]
fn binary_verifies_snapshots_and_audits_failures() {
    use std::io::Write as _;

    for &(case, expected) in fixture::CASES {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture::snapshot(&dir.path().join("market"), case);
        let mut config = tempfile::Builder::new()
            .prefix("qsuited.toml")
            .rand_bytes(0)
            .tempfile_in(dir.path())
            .unwrap();
        writeln!(config, "[paths]\nhome_dir = '.'").unwrap();
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_qdata"))
            .arg("--config")
            .arg(config.path())
            .arg("verify")
            .output()
            .unwrap();
        let output = String::from_utf8(result.stdout).unwrap();
        assert_eq!(
            result.status.success(),
            case == "healthy",
            "{case}: {output}"
        );
        let report: serde_json::Value = serde_json::from_str(output.trim()).unwrap();
        assert!(report["issues"].is_array());
        if case == "healthy" {
            assert_eq!(report["tables"].as_array().unwrap().len(), 8);
        }
        assert!(
            output.to_lowercase().contains(&expected.to_lowercase()),
            "{case}: {output}"
        );
        let log = std::fs::read_dir(store.logs_dir())
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let records: Vec<serde_json::Value> = std::fs::read_to_string(log.path())
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(records[1]["report"], report);
        assert_eq!(records.last().unwrap()["ok"], case == "healthy");
    }
}

#[test]
fn read_only_market_can_be_read_without_audit_or_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let market = dir.path().join("shared-market");
    let store = fixture::snapshot(&market, "healthy");
    std::fs::create_dir_all(store.logs_dir()).unwrap();
    let config = dir.path().join("qsuited.toml");
    std::fs::write(
        &config,
        "[paths]\nhome_dir = 'sandbox'\nmarket_dir = 'shared-market'\nmarket_read_only = true",
    )
    .unwrap();
    let run = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_qdata"))
            .arg("--config")
            .arg(&config)
            .args(args)
            .output()
            .unwrap()
    };
    let manifest = std::fs::read(store.manifest_path()).unwrap();
    let status = run(&["status"]);
    assert!(status.status.success());
    let summary = String::from_utf8(status.stdout).unwrap();
    let latest = store.read_manifest().unwrap().latest_trade_date;
    assert!(
        summary.contains(&format!("latest_trade_date={latest}")),
        "{summary}"
    );
    let verify = run(&["verify"]);
    let report: serde_json::Value = serde_json::from_slice(&verify.stdout).unwrap();
    assert!(verify.status.success(), "{report}");
    assert_eq!(report["tables"].as_array().unwrap().len(), 8);

    for args in [
        &["gc"][..],
        &["sync"][..],
        &["build", "--patch-dir", "missing-patches"][..],
        &["fetch", "--only", "calendar"][..],
    ] {
        let output = run(args);
        assert!(!output.status.success(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("read-only") && stderr.contains("shared-market"),
            "{stderr}"
        );
    }
    let dry = run(&["gc", "--dry-run"]);
    assert!(
        dry.status.success(),
        "dry-run GC must succeed on read-only market: {}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert_eq!(std::fs::read(store.manifest_path()).unwrap(), manifest);
    assert_eq!(std::fs::read_dir(store.logs_dir()).unwrap().count(), 0);
    assert!(!dir.path().join("sandbox").exists());
}
