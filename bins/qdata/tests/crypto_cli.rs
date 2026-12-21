use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, NaiveDate, Utc};
use clap::Parser;
use qdata::{Cli, run_with_client};
use qsuite_core::{DAY_MS, MINUTE_MS};
use qsuite_ingest::crypto::binance::{
    perp_daily_index_url, perp_daily_kline_url, perp_daily_mark_url, perp_daily_metrics_url,
    perp_monthly_funding_url, perp_monthly_index_url, perp_monthly_kline_url,
    perp_monthly_mark_url, perp_rest_funding_url, spot_daily_kline_url, spot_monthly_kline_url,
};
use qsuite_ingest::{HttpClient, HttpConfig, HttpResponse, HttpTransport, IngestError};
use sha2::{Digest, Sha256};
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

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

fn kline_csv_lines(start_ms: i64, count: i64, microsecond: bool) -> String {
    let mut out = String::new();
    for i in 0..count {
        let raw_ts = if microsecond {
            (start_ms + i * MINUTE_MS) * 1_000
        } else {
            start_ms + i * MINUTE_MS
        };
        let px = 3_500 + i;
        let close_ts = raw_ts + if microsecond { 59_999_000 } else { 59_999 };
        out.push_str(&format!(
            "{raw_ts},{px}.00,{}.00,{}.00,{}.00,2.00000000,{close_ts},{}.00,5,1.20000000,4200.00,0\n",
            px + 2,
            px - 1,
            px + 1,
            px * 2,
        ));
    }
    out
}

fn write_test_config(dir: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let home = dir.join("home");
    let market = dir.join("market");
    let cfg_path = dir.join("qsuited.toml");
    let toml = format!(
        "[paths]\nhome_dir = {:?}\nmarket_dir = {:?}\nmarket_read_only = false\n\n[crypto]\nsymbols = [\"ETHUSDT\"]\n",
        home.to_string_lossy(),
        market.to_string_lossy(),
    );
    std::fs::write(&cfg_path, toml).unwrap();
    (cfg_path, market)
}

fn empty_client() -> HttpClient {
    let transport = Arc::new(MockTransport {
        routes: Mutex::new(HashMap::new()),
    });
    HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..HttpConfig::default()
        },
        transport,
    )
}

#[test]
fn crypto_cli_status_sync_verify_gc_isolated_from_cn_a() {
    let tmp = tempfile::tempdir().unwrap();
    let (cfg_path, market_dir) = write_test_config(tmp.path());
    let now: DateTime<Utc> = "2025-01-02T00:05:00Z".parse().unwrap();

    // Status on uninitialized crypto store.
    let cli = Cli::try_parse_from([
        "qdata",
        "--config",
        cfg_path.to_str().unwrap(),
        "--market",
        "crypto",
        "status",
    ])
    .unwrap();
    let mut out = Vec::new();
    run_with_client(cli, now, &empty_client(), &mut out).unwrap();
    assert!(String::from_utf8(out).unwrap().contains("uninitialized"));

    // Prepare mock Binance Vision routes for ETHUSDT covering 2024-12-31..2025-01-02.
    let dec31 = 1_735_603_200_000_i64;
    let jan01 = dec31 + DAY_MS;
    let jan02 = jan01 + DAY_MS;
    let d_jan01 = NaiveDate::from_ymd_opt(2025, 1, 1).unwrap();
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

    let csv_dec = kline_csv_lines(dec31, 1440, false);
    let csv_jan_us = kline_csv_lines(jan01, 1440, true);
    let csv_jan_ms = kline_csv_lines(jan01, 1440, false);
    add_zip(
        spot_monthly_kline_url("ETHUSDT", 2024, 12),
        "ETHUSDT-1m-2024-12.csv",
        csv_dec.clone(),
    );
    add_zip(
        spot_daily_kline_url("ETHUSDT", d_jan01),
        "ETHUSDT-1m-2025-01-01.csv",
        csv_jan_us,
    );
    add_zip(
        perp_monthly_kline_url("ETHUSDT", 2024, 12),
        "ETHUSDT-1m-2024-12.csv",
        csv_dec.clone(),
    );
    add_zip(
        perp_daily_kline_url("ETHUSDT", d_jan01),
        "ETHUSDT-1m-2025-01-01.csv",
        csv_jan_ms.clone(),
    );
    add_zip(
        perp_monthly_mark_url("ETHUSDT", 2024, 12),
        "mark-2024-12.csv",
        csv_dec.clone(),
    );
    add_zip(
        perp_daily_mark_url("ETHUSDT", d_jan01),
        "mark-2025-01-01.csv",
        csv_jan_ms.clone(),
    );
    add_zip(
        perp_monthly_index_url("ETHUSDT", 2024, 12),
        "index-2024-12.csv",
        csv_dec,
    );
    add_zip(
        perp_daily_index_url("ETHUSDT", d_jan01),
        "index-2025-01-01.csv",
        csv_jan_ms,
    );
    add_zip(
        perp_monthly_funding_url("ETHUSDT", 2024, 12),
        "ETHUSDT-fundingRate-2024-12.csv",
        format!(
            "calc_time,funding_interval_hours,last_funding_rate\n{},8,0.00010000\n",
            dec31
        ),
    );
    add_zip(
        perp_daily_metrics_url("ETHUSDT", d_jan01),
        "ETHUSDT-metrics-2025-01-01.csv",
        "create_time,symbol,sum_open_interest,sum_open_interest_value,count_toptrader_long_short_ratio,sum_toptrader_long_short_ratio,count_long_short_ratio,sum_taker_long_short_vol_ratio\n2025-01-01 00:05:00,ETHUSDT,1000.0,3500000.0,1.2,1.1,1.3,1.0\n".to_owned(),
    );
    let f_tail_url = perp_rest_funding_url("ETHUSDT", jan01, jan02 - 1, 1000);
    routes.insert(
        f_tail_url.clone(),
        HttpResponse {
            url: f_tail_url,
            status: 200,
            body: b"[]".to_vec(),
        },
    );

    let client = HttpClient::with_transport(
        HttpConfig {
            min_domain_interval: Duration::ZERO,
            max_retries: 0,
            ..HttpConfig::default()
        },
        Arc::new(MockTransport {
            routes: Mutex::new(routes),
        }),
    );

    let sync_cli = Cli::try_parse_from([
        "qdata",
        "--config",
        cfg_path.to_str().unwrap(),
        "--market",
        "crypto",
        "sync",
        "--until-utc",
        "2025-01-02T00:00:00Z",
        "--symbol",
        "ETHUSDT",
    ])
    .unwrap();
    let mut out = Vec::new();
    run_with_client(sync_cli, now, &client, &mut out).unwrap();
    let sync_msg = String::from_utf8(out).unwrap();
    assert!(sync_msg.contains("crypto sync ok"), "{sync_msg}");

    assert!(market_dir.join("crypto").join("manifest.json").is_file());
    assert!(!market_dir.join("manifest.json").exists());

    // Status, verify, gc.
    for args in [
        vec!["status"],
        vec!["verify"],
        vec!["gc", "--min-age-secs", "0"],
    ] {
        let mut full = vec![
            "qdata",
            "--config",
            cfg_path.to_str().unwrap(),
            "--market",
            "crypto",
        ];
        full.extend(args);
        let cli = Cli::try_parse_from(full).unwrap();
        let mut buf = Vec::new();
        run_with_client(cli, now, &empty_client(), &mut buf).unwrap();
    }
}

#[test]
fn market_flag_isolation_rejects_mismatched_options() {
    let tmp = tempfile::tempdir().unwrap();
    let (cfg_path, _) = write_test_config(tmp.path());
    let now: DateTime<Utc> = "2025-01-02T00:05:00Z".parse().unwrap();
    let cfg = cfg_path.to_str().unwrap();

    for bad_args in [
        vec!["qdata", "--config", cfg, "fetch", "--symbol", "BTCUSDT"],
        vec![
            "qdata",
            "--config",
            cfg,
            "fetch",
            "--until-utc",
            "2025-01-01T00:00:00Z",
        ],
        vec!["qdata", "--config", cfg, "fetch", "--until-latest", "1d"],
        vec![
            "qdata",
            "--config",
            cfg,
            "--market",
            "crypto",
            "fetch",
            "--until",
            "2025-01-01",
        ],
        vec![
            "qdata",
            "--config",
            cfg,
            "--market",
            "crypto",
            "fetch",
            "--include-today",
        ],
        vec![
            "qdata", "--config", cfg, "--market", "crypto", "fetch", "--only", "calendar",
        ],
        vec![
            "qdata",
            "--config",
            cfg,
            "--market",
            "crypto",
            "verify",
            "--allow-coverage-lag",
        ],
    ] {
        let cli = Cli::try_parse_from(bad_args.clone()).unwrap();
        let mut buf = Vec::new();
        assert!(
            run_with_client(cli, now, &empty_client(), &mut buf).is_err(),
            "expected error for {bad_args:?}"
        );
    }
}
