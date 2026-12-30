use super::*;
use qsuite_core::cne5::{Cne5ExposureRow, SECTOR_CODES};
use qsuite_store::PartitionedTableManifest;

#[test]
fn only_final_study_combinations_reserve_the_largest_pinned_exposure_year() {
    let dir = tempfile::tempdir().unwrap();
    let store = DataStore::new(dir.path());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE]).unwrap())
        .unwrap();
    let old = publish(&store, &[1, 4, 15], 3);
    let mut m = store.read_manifest().unwrap();
    let mut batch = store.begin_publish().unwrap();
    let row = |date: &str| Cne5ExposureRow {
        security_id: "600000.SH".parse().unwrap(),
        trade_date: date.parse().unwrap(),
        styles: [0.; 10],
        sector_code: SECTOR_CODES[0],
        in_est_universe: false,
        est_weight: 0.0,
        specific_ret_c2c: None,
        specific_ret_o2o: None,
    };
    m.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: 3,
        partitions: vec![
            batch.stage_cne5_year(2023, &[row("2023-12-29")]).unwrap(),
            batch
                .stage_cne5_year(2024, &[row("2024-01-01"), row("2024-01-04")])
                .unwrap(),
        ],
        latest_trade_date: Some("2024-01-04".into()),
    });
    m.tables.cne5_factor_return = Some(batch.stage_cne5_returns(&[]).unwrap());
    batch.commit(m).unwrap();
    let latest = store.current_manifest_id().unwrap().unwrap();
    let kernel = make_kernel(store);
    let before = session(&kernel, Some(old));
    let after = session(&kernel, Some(latest));
    let estimate = |data: &DataEngine, fold_index_offset| {
        let start = "2024-01-01".parse().unwrap();
        let req = ComputeRequest::RunCombine(RunCombineRequest {
            segment_start: start,
            segment_end: None,
            eval_template: EvalConfig::new(start),
            combine_config: Default::default(),
            inputs: vec![],
            extra_inputs: vec![],
            factor_set_slices: vec![],
            fold_index_offset,
            leg_sources: vec![],
            blobs: vec![],
        });
        kernel
            .estimate_private_bytes_for_limit(&req, 0, data)
            .unwrap()
    };
    let base = estimate(&before, 0);
    assert_eq!(estimate(&after, 1), base);
    assert_eq!(
        estimate(&after, 0),
        base + (64 << 20) + 2 * std::mem::size_of::<Cne5ExposureRow>() as u64
    );
}
