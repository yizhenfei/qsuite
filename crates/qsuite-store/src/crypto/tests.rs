use std::collections::BTreeMap;
use std::time::Duration;

use qsuite_core::{
    BarInterval, CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoFundingRate,
    CryptoInstrument, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics, CryptoTradeStatus,
    Decimal, MINUTE_MS,
};

use crate::crypto::{
    CryptoDataStore, CryptoSnapshotInput, gc_unreferenced_crypto_parquet, validate_crypto_manifest,
    verify_crypto,
};

fn mk_1m_bars(inst: &CryptoInstrument, start_ms: i64, count: i64) -> Vec<CryptoKline> {
    (0..count)
        .map(|i| {
            let is_halted = i == 7;
            let base = Decimal::new(100_000 + i, 0);
            if is_halted {
                let prev = Decimal::new(100_000 + i - 1, 0);
                CryptoKline {
                    instrument_id: inst.instrument_id,
                    open_time_ms: start_ms + i * MINUTE_MS,
                    open: prev,
                    high: prev,
                    low: prev,
                    close: prev,
                    volume: Decimal::ZERO,
                    quote_amount: Decimal::ZERO,
                    trade_count: 0,
                    taker_buy_volume: Decimal::ZERO,
                    taker_buy_quote_amount: Decimal::ZERO,
                    trade_status: CryptoTradeStatus::Halted,
                }
            } else {
                CryptoKline {
                    instrument_id: inst.instrument_id,
                    open_time_ms: start_ms + i * MINUTE_MS,
                    open: base,
                    high: base + Decimal::new(2, 0),
                    low: base - Decimal::new(1, 0),
                    close: base + Decimal::new(1, 0),
                    volume: Decimal::new(1_0000_0000, CRYPTO_QTY_SCALE),
                    quote_amount: base,
                    trade_count: 10,
                    taker_buy_volume: Decimal::new(6000_0000, CRYPTO_QTY_SCALE),
                    taker_buy_quote_amount: Decimal::new(60_000, 0),
                    trade_status: CryptoTradeStatus::Trading,
                }
            }
        })
        .collect()
}

fn rollup_15m(inst: &CryptoInstrument, bars: &[CryptoKline]) -> Vec<CryptoKline> {
    bars.as_chunks::<15>()
        .0
        .iter()
        .map(|chunk| {
            let trading: Vec<_> = chunk
                .iter()
                .filter(|b| b.trade_status == CryptoTradeStatus::Trading)
                .collect();
            let open = trading.first().unwrap().open;
            let close = trading.last().unwrap().close;
            let high = trading.iter().map(|b| b.high).max().unwrap();
            let low = trading.iter().map(|b| b.low).min().unwrap();
            CryptoKline {
                instrument_id: inst.instrument_id,
                open_time_ms: chunk[0].open_time_ms,
                open,
                high,
                low,
                close,
                volume: chunk.iter().map(|b| b.volume).sum(),
                quote_amount: chunk.iter().map(|b| b.quote_amount).sum(),
                trade_count: chunk.iter().map(|b| b.trade_count).sum(),
                taker_buy_volume: chunk.iter().map(|b| b.taker_buy_volume).sum(),
                taker_buy_quote_amount: chunk.iter().map(|b| b.taker_buy_quote_amount).sum(),
                trade_status: CryptoTradeStatus::Trading,
            }
        })
        .collect()
}

#[test]
fn publish_verify_and_gc_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let start_ms = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
    let spot = CryptoInstrument::binance_spot_default("BTCUSDT", start_ms).unwrap();
    let perp = CryptoInstrument::binance_usdt_perp_default("BTCUSDT", start_ms).unwrap();
    let m1_spot = mk_1m_bars(&spot, start_ms, 30);
    let m1_perp = mk_1m_bars(&perp, start_ms, 30);
    let mut m1_all = m1_perp.clone();
    m1_all.extend(m1_spot.clone());
    m1_all.sort_by_key(|b| (b.instrument_id, b.open_time_ms));

    let mut m15_all = rollup_15m(&perp, &m1_perp);
    m15_all.extend(rollup_15m(&spot, &m1_spot));
    m15_all.sort_by_key(|b| (b.instrument_id, b.open_time_ms));

    let mut klines = BTreeMap::new();
    klines.insert(BarInterval::M1, BTreeMap::from([(2025, m1_all)]));
    klines.insert(BarInterval::M15, BTreeMap::from([(2025, m15_all.clone())]));

    let mark_rows: Vec<_> = m1_perp
        .iter()
        .map(|b| CryptoMarkIndexKline {
            instrument_id: perp.instrument_id,
            open_time_ms: b.open_time_ms,
            mark_open: b.open,
            mark_high: b.high,
            mark_low: b.low,
            mark_close: b.close,
            index_open: Some(b.open),
            index_high: Some(b.high),
            index_low: Some(b.low),
            index_close: Some(b.close),
        })
        .collect();
    let mut mark_index = BTreeMap::new();
    mark_index.insert(BarInterval::M1, BTreeMap::from([(2025, mark_rows)]));

    let oi_rows = vec![CryptoOiMetrics {
        instrument_id: perp.instrument_id,
        sample_time_ms: start_ms,
        open_interest: Decimal::new(500_0000_0000, CRYPTO_QTY_SCALE),
        open_interest_value: Decimal::new(500_000_000_000, CRYPTO_PRICE_SCALE),
        top_trader_ls_acc_ratio: Some(Decimal::new(1_2500_0000, CRYPTO_RATE_SCALE)),
        top_trader_ls_pos_ratio: Some(Decimal::new(1_1000_0000, CRYPTO_RATE_SCALE)),
        global_ls_acc_ratio: None,
        taker_ls_vol_ratio: Some(Decimal::new(9800_0000, CRYPTO_RATE_SCALE)),
    }];
    let mut oi_metrics = BTreeMap::new();
    oi_metrics.insert(BarInterval::M5, BTreeMap::from([(2025, oi_rows)]));

    let mut instruments = vec![perp.clone(), spot.clone()];
    instruments.sort_by_key(|i| i.instrument_id);

    let input = CryptoSnapshotInput {
        symbols: vec!["BTCUSDT".into()],
        cutoff_time_ms: start_ms + 30 * MINUTE_MS,
        instruments,
        funding_rates: vec![CryptoFundingRate {
            instrument_id: perp.instrument_id,
            funding_time_ms: start_ms,
            funding_rate: Decimal::new(10_000, CRYPTO_RATE_SCALE),
            mark_price: Some(Decimal::new(100_000, 0)),
        }],
        klines,
        mark_index,
        oi_metrics,
    };
    let manifest = store.publish_snapshot(&input).unwrap();
    let report = verify_crypto(&store).unwrap();
    assert_eq!(report.instrument_count, 2);
    assert_eq!(report.funding_rate_rows, 1);
    assert_eq!(report.kline_rows.get("1m"), Some(&60));
    assert_eq!(report.kline_rows.get("15m"), Some(&4));
    assert_eq!(report.oi_metrics_rows.get("5m"), Some(&1));

    // Corrupt a 15m rollup volume and verify failure
    let mut bad_input = input;
    bad_input
        .klines
        .get_mut(&BarInterval::M15)
        .unwrap()
        .get_mut(&2025)
        .unwrap()[0]
        .volume += Decimal::new(1, CRYPTO_QTY_SCALE);
    store.publish_snapshot(&bad_input).unwrap();
    let err = verify_crypto(&store).unwrap_err();
    assert!(
        err.to_string().contains("rollup conservation mismatch"),
        "{err}"
    );

    // The history can expire, but a Parquet file can be adopted by another store.
    let orphan = store.data_dir().join("orphan.parquet");
    std::fs::write(&orphan, b"stale").unwrap();
    let gc = gc_unreferenced_crypto_parquet(store.root(), 0, Duration::ZERO).unwrap();
    assert_eq!(gc.pruned_manifests, 1);
    assert_eq!((gc.deleted_parquet_files, gc.freed_bytes), (0, 0));
    assert_eq!(std::fs::read(orphan).unwrap(), b"stale");
    assert_eq!(
        validate_crypto_manifest(store.root())
            .unwrap()
            .schema_version,
        manifest.schema_version
    );
}
