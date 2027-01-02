//! Synthetic risk tables for the 24 trading days in the shared jobs market fixture.
#[path = "../../../../crates/qsuite-jobs/tests/common/market.rs"]
mod market;

use qsuite_core::{
    TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SPEC_VERSION},
};
use qsuite_jobs::JobManager;
use qsuite_store::{Cne5Source, DataStore, PartitionedTableManifest};
use std::collections::BTreeMap;

pub(super) fn publish(manager: &JobManager) -> DataStore {
    let store = market::fixture(&manager.layout().market_dir(), 100);
    store.publish_security_industry(&[]).unwrap();
    store.publish_financial_report(&[]).unwrap();
    store.publish_share_capital(&[]).unwrap();
    let mut manifest = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut rows = Vec::new();
    let mut returns = Vec::new();
    let mut seed = 55u32;
    for day in 1..=24 {
        let trade_date: TradeDate = format!("2024-01-{day:02}").parse().unwrap();
        for ret_kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
            if day < 23 || (day == 23 && ret_kind == Cne5ReturnKind::C2c) {
                returns.push(Cne5FactorReturnRow {
                    trade_date,
                    ret_kind,
                    country: 0.,
                    styles: [0.; 10],
                    industries: [0.; 31],
                    r2: 0.,
                    adj_r2: 0.,
                    sample_count: 100,
                });
            }
        }
        for stock in 0..100 {
            rows.push(Cne5ExposureRow {
                trade_date,
                security_id: format!("6000{stock:02}.SH").parse().unwrap(),
                styles: std::array::from_fn(|_| {
                    seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                    f32::from((seed >> 29) as i16 - 4)
                }),
                sector_code: if stock % 2 == 0 { 801010 } else { 801030 },
                in_est_universe: true,
                est_weight: 0.01,
                specific_ret_c2c: (day < 24).then_some(0.),
                specific_ret_o2o: (day < 23).then_some(0.),
            });
        }
        manifest.tables.cne5_digests.insert(
            trade_date,
            [format!("{day:064x}"), "a".repeat(64), "b".repeat(64)],
        );
        manifest
            .tables
            .cne5_input_digests
            .insert(trade_date, ["1".repeat(64), "2".repeat(64)]);
    }
    rows.sort_by_key(|row| (row.security_id, row.trade_date));
    let mut session = store.begin_publish().unwrap();
    manifest.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: rows.len() as u64,
        partitions: vec![session.stage_cne5_year(2024, &rows).unwrap()],
        latest_trade_date: Some("2024-01-24".into()),
    });
    manifest.tables.cne5_factor_return = Some(session.stage_cne5_returns(&returns).unwrap());
    manifest.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: manifest.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    manifest.tables.cne5_input_source = Some(manifest.cne5_input_source());
    session.commit(manifest).unwrap();
    store.verify_cne5().unwrap();
    store
}
