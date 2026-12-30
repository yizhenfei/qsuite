use super::{DataStore, fixture, fs, run_config};

#[test]
fn reject_incomplete_pairs_inconsistent_rows_and_tampered_digests() {
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("qsuited.toml");
    fs::write(&config, "[paths]\nhome_dir = '.'\n").unwrap();
    let store = DataStore::new(dir.path().join("market"));
    fixture::publish(&store);
    let run = |args: &[&str]| run_config(&config, args);
    let verify = ["verify", "--only", "cne5"];
    run(&["build", "--only", "cne5"]).unwrap();
    let base = store.read_manifest().unwrap();
    let report = store.inspect_snapshot(&base).unwrap();
    assert_eq!(
        report
            .tables
            .iter()
            .filter(|t| t.name.starts_with("cne5_"))
            .count(),
        2
    );
    assert!(store.read_cne5_exposure_year(2000).unwrap().is_empty());

    let mut m = base.clone();
    m.tables.cne5_factor_return = None;
    assert!(!m.cne5_available());
    let report = store.inspect_snapshot(&m).unwrap();
    assert!(
        report
            .issues
            .iter()
            .any(|issue| issue.table == "cne5"
                && issue.detail.contains("missing cne5_factor_return"))
    );
    let mut m = base.clone();
    m.tables.cne5_source.as_mut().unwrap().spec_version = "invalid".into();
    assert!(!m.cne5_available());
    let mut m = base.clone();
    m.tables.cne5_digests.clear();
    assert!(!m.cne5_available());

    let corrupt = |m: &qsuite_store::Manifest, expected: &str| {
        fs::write(store.manifest_path(), serde_json::to_vec(m).unwrap()).unwrap();
        let err = run(&verify).unwrap_err();
        assert!(err.contains(expected), "{err}");
    };
    let mut m = base.clone();
    m.tables.cne5_factor_return.as_mut().unwrap().row_count += 1;
    corrupt(&m, "return row count mismatch");
    let mut m = base.clone();
    let exposure = m.tables.cne5_exposure.as_mut().unwrap();
    exposure.partitions[0].row_count += 1;
    exposure.row_count += 1;
    corrupt(&m, "exposure row count");
    let mut m = base.clone();
    m.tables.cne5_digests.pop_last();
    corrupt(&m, "missing digest");
    let mut m = base.clone();
    let digest = &mut m.tables.cne5_digests.values_mut().next().unwrap()[0];
    digest.clear();
    corrupt(&m, "invalid day digests");
    m.tables.cne5_digests.values_mut().next().unwrap()[0] = "0".repeat(64);
    corrupt(&m, "day digest mismatch");

    fs::write(store.manifest_path(), serde_json::to_vec(&base).unwrap()).unwrap();
    let mut returns = store.read_cne5_factor_return().unwrap();
    let mut rows = store.read_cne5_exposure_year(2022).unwrap();
    let mut publish = store.begin_publish().unwrap();
    assert!(publish.stage_cne5_year(2021, &rows).is_err());
    let mut m = base.clone();
    returns[0].sample_count += 1;
    m.tables.cne5_factor_return = Some(publish.stage_cne5_returns(&returns).unwrap());
    publish.commit(m).unwrap();
    assert!(run(&verify).unwrap_err().contains("sample count mismatch"));

    let mut publish = store.begin_publish().unwrap();
    let mut m = base.clone();
    m.tables.cne5_factor_return = Some(publish.stage_cne5_returns(&returns[1..]).unwrap());
    publish.commit(m).unwrap();
    assert!(
        run(&verify)
            .unwrap_err()
            .contains("residual without matching")
    );

    let mut publish = store.begin_publish().unwrap();
    let mut m = base;
    rows[0].est_weight = 0.9;
    let part = publish.stage_cne5_year(2022, &rows).unwrap();
    m.tables.cne5_exposure.as_mut().unwrap().partitions[1] = part;
    publish.commit(m).unwrap();
    assert!(
        run(&verify)
            .unwrap_err()
            .contains("weights must sum to one")
    );
}
