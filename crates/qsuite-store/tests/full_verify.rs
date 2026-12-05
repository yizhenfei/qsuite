#[path = "support/full_snapshot.rs"]
mod fixture;

#[test]
fn full_snapshot_invariants() {
    for &(case, expected) in fixture::CASES {
        let dir = tempfile::tempdir().unwrap();
        let result = fixture::snapshot(dir.path(), case).verify_all();
        if case == "healthy" {
            let report = result.unwrap();
            assert_eq!(report.tables.len(), 7);
            assert!(report.issues.is_empty());
        } else {
            let message = result.unwrap_err().to_string();
            assert!(
                message.to_lowercase().contains(&expected.to_lowercase()),
                "{case}: {message}"
            );
        }
    }
}

#[test]
fn failed_joint_check_preserves_published_manifest() {
    use qsuite_store::SnapshotTables;
    let dir = tempfile::tempdir().unwrap();
    let store = fixture::snapshot(dir.path(), "healthy");
    let previous = store.read_manifest().unwrap();
    let calendar = store.read_trading_calendar().unwrap();
    let securities = store.read_security_info().unwrap();
    let members = store.read_index_constituent().unwrap();
    let index = store.read_index_daily_bar().unwrap();
    let industry = store.read_security_industry().unwrap();
    let mut bars = store.read_daily_bar_year(1996).unwrap();
    bars.pop();
    let error = store
        .publish_snapshot(
            &previous,
            SnapshotTables {
                calendar: &calendar,
                securities: &securities,
                index: Some((&index, &members)),
                industry: Some(&industry),
                actions: &[],
                bars_by_year: &[(1996, bars)].into(),
            },
            true,
        )
        .unwrap_err();
    assert!(error.to_string().contains("missing_bar"));
    assert_eq!(store.read_manifest().unwrap(), previous);
    store.verify_all().unwrap();
}
