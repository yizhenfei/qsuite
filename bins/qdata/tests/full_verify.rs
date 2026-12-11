#[path = "../../../crates/qsuite-store/tests/support/full_snapshot.rs"]
mod fixture;

#[test]
fn binary_verifies_snapshots_and_audits_failures() {
    for &(case, expected) in fixture::CASES {
        let dir = tempfile::tempdir().unwrap();
        let store = fixture::snapshot(&dir.path().join("market"), case);
        let config = tempfile::Builder::new()
            .prefix("qsuited.toml")
            .rand_bytes(0)
            .tempfile_in(dir.path())
            .unwrap();
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_qdata"))
            .arg("--config")
            .arg(config.path())
            .arg("--home")
            .arg(dir.path())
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
            assert_eq!(report["tables"].as_array().unwrap().len(), 7);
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
