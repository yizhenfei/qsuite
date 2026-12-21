use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use qsuite_core::{BarInterval, CryptoTradeStatus, DAY_MS, Decimal, MINUTE_MS};
use qsuite_store::{CryptoDataStore, verify_crypto};
use sha2::{Digest, Sha256};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use super::binance::{
    normalize_binance_ts_ms, normalize_funding_time_ms, parse_kline_csv, perp_daily_index_url,
    perp_daily_kline_url, perp_daily_mark_url, perp_daily_metrics_url, perp_monthly_funding_url,
    perp_monthly_index_url, perp_monthly_kline_url, perp_monthly_mark_url, spot_daily_kline_url,
    spot_monthly_kline_url, verify_vision_checksum,
};
use super::build::build_crypto_snapshot;
use super::fetch::{CryptoFetchOptions, fetch_crypto_raw};
use crate::audit::AuditLog;
use crate::error::IngestError;
use crate::http::{HttpClient, HttpConfig, HttpResponse, HttpTransport};
use crate::raw_cache::RawCache;

struct MockTransport {
    routes: Mutex<HashMap<String, HttpResponse>>,
}

impl HttpTransport for MockTransport {
    fn get(&self, url: &str, _headers: &[(&str, &str)]) -> Result<HttpResponse, IngestError> {
        let routes = self.routes.lock().unwrap();
        if let Some(resp) = routes.get(url) {
            return Ok(resp.clone());
        }
        Ok(HttpResponse {
            url: url.to_owned(),
            status: 404,
            body: Vec::new(),
        })
    }
}

fn make_zip(filename: &str, csv: &str) -> (Vec<u8>, String) {
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = ZipWriter::new(&mut cursor);
        writer
            .start_file(
                filename,
                SimpleFileOptions::default().compression_method(CompressionMethod::Deflated),
            )
            .unwrap();
        writer.write_all(csv.as_bytes()).unwrap();
        writer.finish().unwrap();
    }
    let bytes = cursor.into_inner();
    let sha = format!("{:x}", Sha256::digest(&bytes));
    let csum = format!("{sha}  {filename}\n");
    (bytes, csum)
}

fn kline_csv_lines(
    start_ms: i64,
    count: i64,
    skip_minute: Option<i64>,
    microsecond: bool,
) -> String {
    let mut out = String::new();
    for i in 0..count {
        if skip_minute == Some(i) {
            continue;
        }
        let raw_ts = if microsecond {
            (start_ms + i * MINUTE_MS) * 1_000
        } else {
            start_ms + i * MINUTE_MS
        };
        let px = 100_000 + i;
        let close_ts = raw_ts + if microsecond { 59_999_000 } else { 59_999 };
        let quote = px;
        out.push_str(&format!(
            "{raw_ts},{px}.00,{}.00,{}.00,{}.00,1.00000000,{close_ts},{quote}.00,10,0.60000000,60000.00,0\n",
            px + 2,
            px - 1,
            px + 1,
        ));
    }
    out
}

#[test]
fn checksum_and_microsecond_normalization() {
    let (zip, csum) = make_zip("test.csv", "hello");
    verify_vision_checksum(&zip, &csum).unwrap();
    assert!(verify_vision_checksum(&zip, &csum.replace('a', "b")).is_err());

    let ms = 1_735_689_600_000_i64;
    assert_eq!(normalize_binance_ts_ms(ms).unwrap(), ms);
    assert_eq!(normalize_binance_ts_ms(ms * 1_000).unwrap(), ms);
    assert!(normalize_binance_ts_ms(ms * 1_000 + 7).is_err());

    assert_eq!(normalize_funding_time_ms(ms + 3).unwrap(), ms);
    assert_eq!(normalize_funding_time_ms(ms - 12).unwrap(), ms);
    assert!(normalize_funding_time_ms(ms + 5_000).is_err());

    let csv_2025 = format!(
        "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n{}",
        kline_csv_lines(ms, 2, None, true)
    );
    let rows = parse_kline_csv(&csv_2025).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].open_time_ms, ms);
    assert_eq!(rows[1].open_time_ms, ms + MINUTE_MS);
}

fn kline_rest_json(start_ms: i64, count: i64) -> Vec<u8> {
    let mut rows = Vec::with_capacity(count as usize);
    for i in 0..count {
        let open_ts = start_ms + i * MINUTE_MS;
        let close_ts = open_ts + 59_999;
        let px = 101_000 + i;
        rows.push(serde_json::json!([
            open_ts,
            format!("{px}.00"),
            format!("{}.00", px + 2),
            format!("{}.00", px - 1),
            format!("{}.00", px + 1),
            "1.00000000",
            close_ts,
            format!("{px}.00"),
            10,
            "0.60000000",
            "60000.00",
            "0"
        ]));
    }
    serde_json::to_vec(&rows).unwrap()
}

#[test]
fn offline_fetch_build_verify_end_to_end_with_rest_tail_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let cache = RawCache::new(store.raw_dir());
    let mut audit = AuditLog::create(&store.logs_dir(), "crypto_e2e_test").unwrap();

    // 2024-12-31T00:00:00Z .. 2025-01-02T04:00:00Z (52 hours)
    let dec31 = 1_735_603_200_000_i64;
    let jan01 = dec31 + DAY_MS;
    let jan02 = jan01 + DAY_MS;
    let cutoff = jan02 + 4 * 3_600_000;
    let now_ms = cutoff + 5 * MINUTE_MS;
    let d_jan01 = chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();

    let mut routes = HashMap::new();
    let mut add_zip = |url: String, fname: &str, csv: String| {
        let (zip, csum) = make_zip(fname, &csv);
        routes.insert(
            url.clone(),
            HttpResponse {
                url: url.clone(),
                status: 200,
                body: zip,
            },
        );
        let csum_url = format!("{url}.CHECKSUM");
        routes.insert(
            csum_url.clone(),
            HttpResponse {
                url: csum_url,
                status: 200,
                body: csum.into_bytes(),
            },
        );
    };

    // Spot: Dec 31 monthly snippet in ms, Jan 01 daily in µs (1 halted minute at index 10).
    add_zip(
        spot_monthly_kline_url("ETHUSDT", 2024, 12),
        "ETHUSDT-1m-2024-12.csv",
        kline_csv_lines(dec31, 1440, None, false),
    );
    add_zip(
        spot_daily_kline_url("ETHUSDT", d_jan01),
        "ETHUSDT-1m-2025-01-01.csv",
        kline_csv_lines(jan01, 1440, Some(10), true),
    );

    // Perp: Dec 31 monthly + Jan 01 daily (klines, mark, index).
    let perp_dec_csv = kline_csv_lines(dec31, 1440, None, false);
    let perp_jan_csv = kline_csv_lines(jan01, 1440, None, false);
    add_zip(
        perp_monthly_kline_url("ETHUSDT", 2024, 12),
        "ETHUSDT-1m-2024-12.csv",
        perp_dec_csv.clone(),
    );
    add_zip(
        perp_daily_kline_url("ETHUSDT", d_jan01),
        "ETHUSDT-1m-2025-01-01.csv",
        perp_jan_csv.clone(),
    );
    add_zip(
        perp_monthly_mark_url("ETHUSDT", 2024, 12),
        "mark-2024-12.csv",
        perp_dec_csv.clone(),
    );
    add_zip(
        perp_daily_mark_url("ETHUSDT", d_jan01),
        "mark-2025-01-01.csv",
        perp_jan_csv.clone(),
    );
    add_zip(
        perp_monthly_index_url("ETHUSDT", 2024, 12),
        "index-2024-12.csv",
        perp_dec_csv,
    );
    add_zip(
        perp_daily_index_url("ETHUSDT", d_jan01),
        "index-2025-01-01.csv",
        perp_jan_csv,
    );

    // Funding rate with +3ms jitter on Dec 31 UTC 00:00, 08:00, 16:00.
    let funding_csv = format!(
        "calc_time,funding_interval_hours,last_funding_rate\n\
         {},8,0.00010000\n\
         {},8,-0.00005000\n\
         {},8,0.00020000\n",
        dec31 + 3,
        dec31 + 8 * 3_600_000,
        dec31 + 16 * 3_600_000
    );
    add_zip(
        perp_monthly_funding_url("ETHUSDT", 2024, 12),
        "ETHUSDT-fundingRate-2024-12.csv",
        funding_csv,
    );

    // Metrics CSV for 2025-01-01 (5m snapshot -> rolls up PIT to 1h/4h/1d).
    let metrics_csv = "\
create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n\
2025-01-01 00:05:00,ETHUSDT,80000.5,8000050000.0,1.25,1.10,1.40,0.95\n\
2025-01-01 00:55:00,ETHUSDT,80100.0,8010000000.0,1.28,1.12,1.42,1.05\n";
    add_zip(
        perp_daily_metrics_url("ETHUSDT", d_jan01),
        "ETHUSDT-metrics-2025-01-01.csv",
        metrics_csv.to_owned(),
    );

    // REST tails for 2025-01-02T00:00:00Z .. 2025-01-02T04:00:00Z (240 minutes).
    let tail_body = kline_rest_json(jan02, 240);
    let tail_end = cutoff - MINUTE_MS;
    for url in [
        super::binance::spot_rest_klines_url("ETHUSDT", jan02, tail_end, 1000),
        super::binance::perp_rest_klines_url("ETHUSDT", jan02, tail_end, 1000),
        super::binance::perp_rest_mark_url("ETHUSDT", jan02, tail_end, 1000),
        super::binance::perp_rest_index_url("ETHUSDT", jan02, tail_end, 1000),
    ] {
        routes.insert(
            url.clone(),
            HttpResponse {
                url,
                status: 200,
                body: tail_body.clone(),
            },
        );
    }
    let funding_tail_url =
        super::binance::perp_rest_funding_url("ETHUSDT", jan01, cutoff - 1, 1000);
    let funding_tail_body = serde_json::to_vec(&serde_json::json!([
        {
            "symbol": "ETHUSDT",
            "fundingTime": jan01 + 2,
            "fundingRate": "0.00015000",
            "markPrice": "100500.00"
        },
        {
            "symbol": "ETHUSDT",
            "fundingTime": jan02,
            "fundingRate": "0.00008000"
        }
    ]))
    .unwrap();
    routes.insert(
        funding_tail_url.clone(),
        HttpResponse {
            url: funding_tail_url,
            status: 200,
            body: funding_tail_body,
        },
    );

    let transport = Arc::new(MockTransport {
        routes: Mutex::new(routes),
    });
    let cfg = HttpConfig {
        min_domain_interval: Duration::ZERO,
        max_retries: 0,
        ..HttpConfig::default()
    };
    let client = HttpClient::with_transport(cfg, transport);
    let opts = CryptoFetchOptions {
        symbols: vec!["ETHUSDT".into()],
        cutoff_time_ms: cutoff,
        now_utc_ms: now_ms,
        force: false,
    };

    // First fetch downloads all 10 Vision ZIPs + 5 REST JSON tails.
    let f1 = fetch_crypto_raw(&client, &cache, &opts, &mut audit).unwrap();
    assert_eq!(f1.downloaded_files, 15);
    assert_eq!(f1.skipped_cached, 0);

    // Second fetch is strictly idempotent: 0 downloads, 15 cached skips.
    let f2 = fetch_crypto_raw(&client, &cache, &opts, &mut audit).unwrap();
    assert_eq!(f2.downloaded_files, 0);
    assert_eq!(f2.skipped_cached, 15);

    // Build offline from raw/ (also verifies *.meta.json sidecars in rest/ are ignored).
    let (manifest, build_report) = build_crypto_snapshot(
        &store,
        &cache,
        &["ethusdt".to_owned()],
        cutoff,
        None,
        &mut audit,
    )
    .unwrap();
    assert_eq!(manifest.symbols, vec!["ETHUSDT"]);
    assert_eq!(manifest.cutoff_time_utc, "2025-01-02T04:00:00Z");
    assert_eq!(build_report.halted_gaps, 1);
    assert_eq!(build_report.funding_rates, 5);

    // Verify full snapshot passes all invariants including exact 1m->15m/1h/4h/1d conservation.
    let vreport = verify_crypto(&store).unwrap();
    let expected_m1_per_leg = 2880 + 240;
    assert_eq!(
        vreport.kline_rows.get("1m"),
        Some(&(2 * expected_m1_per_leg))
    );
    assert_eq!(vreport.kline_rows.get("1h"), Some(&(2 * 52)));
    assert_eq!(vreport.kline_rows.get("4h"), Some(&(2 * 13)));
    assert_eq!(vreport.kline_rows.get("1d"), Some(&(2 * 2)));

    let spot_m1 = store
        .read_klines(&manifest, BarInterval::M1, Some((2025, 2025)))
        .unwrap();
    let spot_id = qsuite_core::CryptoInstrumentId::parse("ETHUSDT.BINANCE").unwrap();
    let halted_row = spot_m1
        .iter()
        .find(|b| b.instrument_id == spot_id && b.open_time_ms == jan01 + 10 * MINUTE_MS)
        .unwrap();
    assert_eq!(halted_row.trade_status, CryptoTradeStatus::Halted);
    assert_eq!(halted_row.volume, Decimal::ZERO);

    // OI PIT rollup: 00:55 snapshot is the latest in (00:00, 01:00], assigned to bucket 00:00.
    let oi_1h = store
        .read_oi_metrics(&manifest, BarInterval::H1, None)
        .unwrap();
    assert_eq!(oi_1h.len(), 1);
    assert_eq!(oi_1h[0].sample_time_ms, jan01);
    assert_eq!(oi_1h[0].open_interest, Decimal::new(80_100, 0));
    let oi_1d = store
        .read_oi_metrics(&manifest, BarInterval::D1, None)
        .unwrap();
    assert_eq!(oi_1d.len(), 1);
    assert_eq!(oi_1d[0].sample_time_ms, jan01);
}

#[test]
fn build_rejects_unexplained_gap_over_24_hours() {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let cache = RawCache::new(store.raw_dir());
    let mut audit = AuditLog::create(&store.logs_dir(), "crypto_gap_test").unwrap();

    let day0 = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
    let day2 = day0 + 2 * DAY_MS; // 48h later -> > 1440m unexplained gap!
    let csv = format!(
        "{}{}",
        kline_csv_lines(day0, 2, None, true),
        kline_csv_lines(day2, 2, None, true)
    );
    let (zip, _) = make_zip("BTCUSDT-1m-2025-01.zip", &csv);
    cache
        .write(
            "binance/spot/klines_1m/BTCUSDT/monthly/2025-01.zip",
            "https://example.test",
            200,
            &zip,
        )
        .unwrap();
    cache
        .write(
            "binance/um_perp/klines_1m/BTCUSDT/monthly/2025-01.zip",
            "https://example.test",
            200,
            &zip,
        )
        .unwrap();

    let err = build_crypto_snapshot(
        &store,
        &cache,
        &["BTCUSDT".to_owned()],
        day2 + 2 * MINUTE_MS,
        None,
        &mut audit,
    )
    .unwrap_err();
    assert!(err.to_string().contains("unexplained"), "{err}");
}
