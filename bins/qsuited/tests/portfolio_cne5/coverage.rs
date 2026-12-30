use super::*;

#[tokio::test]
async fn a_partial_model_cannot_treat_the_missing_settlement_as_a_skipped_regression() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, END, true).await;
    let store = publish_calendar(&manager);
    publish_model(&store);
    let mut m = store.read_manifest().unwrap();
    let start = START.parse::<TradeDate>().unwrap();
    let mut rows = store.read_cne5_exposure_year(start.year()).unwrap();
    rows.retain(|row| row.trade_date == start);
    for row in &mut rows {
        row.specific_ret_c2c = None;
    }
    let mut batch = store.begin_publish().unwrap();
    m.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: rows.len() as u64,
        partitions: vec![batch.stage_cne5_year(start.year(), &rows).unwrap()],
        latest_trade_date: Some(START.into()),
    });
    m.tables.cne5_factor_return = Some(batch.stage_cne5_returns(&[]).unwrap());
    m.tables.cne5_digests.retain(|&date, _| date <= start);
    batch.commit(m).unwrap();
    store.verify_cne5().unwrap();
    let err = api(
        &router,
        Method::GET,
        &format!("{path}?{QUERY}"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let msg = err["error"]["message"].as_str().unwrap();
    assert!(
        msg.contains("#1") && msg.contains(END) && msg.contains("未覆盖"),
        "{err}"
    );
}
