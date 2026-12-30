use super::*;

#[test]
fn settlement_uses_the_last_session_including_weekend_and_holiday_cutoffs() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _) = snapshot(dir.path(), true);
    let mut manifest = store.read_manifest().unwrap();
    let [tue, wed, thu, fri, sun, mon] = [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
        "2024-01-07",
        "2024-01-08",
    ]
    .map(|s| s.parse::<TradeDate>().unwrap());
    let calendar =
        TradingCalendar::new(vec![CALENDAR_START_DATE, tue, wed, thu, fri, mon]).unwrap();
    manifest.tables.cne5_digests.retain(|&d, _| d <= fri);
    manifest.tables.cne5_input_digests.retain(|&d, _| d <= fri);
    for kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
        assert!(spec_hash(&manifest, &calendar, tue, sun, kind).is_ok());
        let error = spec_hash(&manifest, &calendar, wed, mon, kind).unwrap_err();
        assert!(error.contains("2024-01-08"), "{error}");
    }
    manifest.tables.cne5_input_digests.remove(&fri);
    let error = spec_hash(&manifest, &calendar, wed, sun, Cne5ReturnKind::O2o).unwrap_err();
    assert!(error.contains("2024-01-05"), "{error}");
    manifest.tables.cne5_digests.remove(&thu);
    let error = spec_hash(&manifest, &calendar, wed, sun, Cne5ReturnKind::O2o).unwrap_err();
    assert!(error.contains("2024-01-04"), "{error}");
}

#[test]
fn a_missing_actual_observation_cannot_be_replaced_by_an_earlier_session() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let mut manifest = store.read_manifest().unwrap();
    manifest.tables.cne5_digests.remove(&dates[6]);
    store.begin_publish().unwrap().commit(manifest).unwrap();
    let (kernel, req) = setup(&store, &dates);
    let error = run(&kernel, req).unwrap_err().to_string();
    assert!(error.contains(&dates[6].to_string()), "{error}");
}
