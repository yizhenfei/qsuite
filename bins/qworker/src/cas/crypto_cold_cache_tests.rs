use super::*;
use qsuite_core::{
    BarInterval, CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoFundingRate,
    CryptoInstrument, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics, CryptoTradeStatus,
    Decimal, MINUTE_MS,
};
use qsuite_data_engine::{CryptoDataRequest, load_crypto_view};
use qsuite_factor::{BuiltinField, FieldSet};
use qsuite_store::{CryptoDataStore, CryptoSnapshotInput, manifest_id_of_bytes, verify_crypto};
use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

#[cfg(unix)]
mod verify_lease_tests;

fn make_bars(inst: &CryptoInstrument, start_ms: i64, count: i64, base_px: i64) -> Vec<CryptoKline> {
    (0..count)
        .map(|i| {
            let px = Decimal::new(base_px + i, 0);
            CryptoKline {
                instrument_id: inst.instrument_id,
                open_time_ms: start_ms + i * MINUTE_MS,
                open: px,
                high: px + Decimal::new(2, 0),
                low: px - Decimal::new(1, 0),
                close: px + Decimal::new(1, 0),
                volume: Decimal::new(1_0000_0000, CRYPTO_QTY_SCALE),
                quote_amount: px,
                trade_count: 5,
                taker_buy_volume: Decimal::new(5000_0000, CRYPTO_QTY_SCALE),
                taker_buy_quote_amount: px / Decimal::new(2, 0),
                trade_status: CryptoTradeStatus::Trading,
            }
        })
        .collect()
}

fn rollup(inst: &CryptoInstrument, bars: &[CryptoKline], n: usize) -> Vec<CryptoKline> {
    bars.chunks_exact(n)
        .map(|chunk| CryptoKline {
            instrument_id: inst.instrument_id,
            open_time_ms: chunk[0].open_time_ms,
            open: chunk[0].open,
            high: chunk.iter().map(|b| b.high).max().unwrap(),
            low: chunk.iter().map(|b| b.low).min().unwrap(),
            close: chunk.last().unwrap().close,
            volume: chunk.iter().map(|b| b.volume).sum(),
            quote_amount: chunk.iter().map(|b| b.quote_amount).sum(),
            trade_count: chunk.iter().map(|b| b.trade_count).sum(),
            taker_buy_volume: chunk.iter().map(|b| b.taker_buy_volume).sum(),
            taker_buy_quote_amount: chunk.iter().map(|b| b.taker_buy_quote_amount).sum(),
            trade_status: CryptoTradeStatus::Trading,
        })
        .collect()
}

fn seed_crypto_source(root: &Path) -> (CryptoDataStore, String, Vec<u8>, HashMap<String, Vec<u8>>) {
    let start_ms = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
    let btc_spot = CryptoInstrument::binance_spot_default("BTCUSDT", start_ms).unwrap();
    let btc_perp = CryptoInstrument::binance_usdt_perp_default("BTCUSDT", start_ms).unwrap();
    let eth_perp = CryptoInstrument::binance_usdt_perp_default("ETHUSDT", start_ms).unwrap();
    let mut instruments = vec![btc_spot.clone(), btc_perp.clone(), eth_perp.clone()];
    instruments.sort_by_key(|i| i.instrument_id);

    let mut m1 = Vec::new();
    let mut m15 = Vec::new();
    let mut h1 = Vec::new();
    let mut mark_m1 = Vec::new();
    let mut oi_m5 = Vec::new();
    let mut funding = Vec::new();

    for (idx, inst) in instruments.iter().enumerate() {
        let b1 = make_bars(inst, start_ms, 120, 40_000 + (idx as i64) * 5_000);
        m15.extend(rollup(inst, &b1, 15));
        h1.extend(rollup(inst, &b1, 60));
        if inst.instrument_id.as_str().contains("PERP") {
            for b in &b1 {
                mark_m1.push(CryptoMarkIndexKline {
                    instrument_id: inst.instrument_id,
                    open_time_ms: b.open_time_ms,
                    mark_open: b.open,
                    mark_high: b.high,
                    mark_low: b.low,
                    mark_close: b.close,
                    index_open: Some(b.open),
                    index_high: Some(b.high),
                    index_low: Some(b.low),
                    index_close: Some(b.close),
                });
            }
            oi_m5.push(CryptoOiMetrics {
                instrument_id: inst.instrument_id,
                sample_time_ms: start_ms,
                open_interest: Decimal::new(250_0000_0000, CRYPTO_QTY_SCALE),
                open_interest_value: Decimal::new(250_000_000_000, CRYPTO_PRICE_SCALE),
                top_trader_ls_acc_ratio: Some(Decimal::new(1_1000_0000, CRYPTO_RATE_SCALE)),
                top_trader_ls_pos_ratio: None,
                global_ls_acc_ratio: None,
                taker_ls_vol_ratio: None,
            });
            funding.push(CryptoFundingRate {
                instrument_id: inst.instrument_id,
                funding_time_ms: start_ms,
                funding_rate: Decimal::new(10_000, CRYPTO_RATE_SCALE),
                mark_price: Some(Decimal::new(45_000, 0)),
            });
        }
        m1.extend(b1);
    }
    m1.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    m15.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    h1.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    mark_m1.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    oi_m5.sort_by_key(|b| (b.instrument_id, b.sample_time_ms));
    funding.sort_by_key(|f| (f.instrument_id, f.funding_time_ms));

    let store = CryptoDataStore::new(root);
    let manifest = store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
            cutoff_time_ms: start_ms + 120 * MINUTE_MS,
            instruments,
            funding_rates: funding,
            klines: BTreeMap::from([
                (BarInterval::M1, BTreeMap::from([(2025, m1)])),
                (BarInterval::M15, BTreeMap::from([(2025, m15)])),
                (BarInterval::H1, BTreeMap::from([(2025, h1)])),
            ]),
            mark_index: BTreeMap::from([(BarInterval::M1, BTreeMap::from([(2025, mark_m1)]))]),
            oi_metrics: BTreeMap::from([(BarInterval::M5, BTreeMap::from([(2025, oi_m5)]))]),
        })
        .unwrap();
    let manifest_bytes = fs::read(store.manifest_path()).unwrap();
    let manifest_id = manifest_id_of_bytes(&manifest_bytes);
    let mut blobs = HashMap::new();
    for (rel, _, sha) in manifest.referenced_files() {
        blobs.insert(sha.to_ascii_lowercase(), fs::read(root.join(rel)).unwrap());
    }
    (store, manifest_id, manifest_bytes, blobs)
}

struct MockServerHandle {
    addr: String,
    stop: Arc<AtomicBool>,
    manifest_hits: Arc<AtomicUsize>,
    manifest_by_id_hits: Arc<AtomicUsize>,
    blob_hits: Arc<AtomicUsize>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Drop for MockServerHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(&self.addr);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn spawn_crypto_cas_server(
    manifest_id: String,
    manifest_bytes: Vec<u8>,
    blobs: HashMap<String, Vec<u8>>,
    fail_once_truncate_manifest: bool,
    fail_once_truncate_blob: Option<String>,
    missing_blob_once: Option<String>,
) -> MockServerHandle {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = Arc::new(AtomicBool::new(false));
    let manifest_hits = Arc::new(AtomicUsize::new(0));
    let manifest_by_id_hits = Arc::new(AtomicUsize::new(0));
    let blob_hits = Arc::new(AtomicUsize::new(0));

    let stop_srv = Arc::clone(&stop);
    let m_hits = Arc::clone(&manifest_hits);
    let mid_hits = Arc::clone(&manifest_by_id_hits);
    let b_hits = Arc::clone(&blob_hits);

    let thread = thread::spawn(move || {
        let mut truncate_manifest_left = fail_once_truncate_manifest;
        let mut truncate_blob_left = fail_once_truncate_blob;
        let mut missing_blob_left = missing_blob_once;
        while !stop_srv.load(Ordering::SeqCst) {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            if stop_srv.load(Ordering::SeqCst) {
                break;
            }
            let mut header = String::new();
            let mut reader = BufReader::new(&stream);
            while !header.ends_with("\r\n\r\n") {
                match reader.read_line(&mut header) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            let req_line = header.lines().next().unwrap_or("");
            let path = req_line.split_whitespace().nth(1).unwrap_or("");
            if path == "/internal/v1/cas/crypto/manifest" {
                m_hits.fetch_add(1, Ordering::SeqCst);
                if truncate_manifest_left {
                    truncate_manifest_left = false;
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                        manifest_bytes.len()
                    );
                    let _ = stream.write_all(&manifest_bytes[..manifest_bytes.len() / 2]);
                    continue;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    manifest_bytes.len()
                );
                let _ = stream.write_all(&manifest_bytes);
            } else if let Some(id) = path.strip_prefix("/internal/v1/cas/crypto/manifests/") {
                mid_hits.fetch_add(1, Ordering::SeqCst);
                if id == manifest_id {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                        manifest_bytes.len()
                    );
                    let _ = stream.write_all(&manifest_bytes);
                } else {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
                    );
                }
            } else if let Some(sha) = path.strip_prefix("/internal/v1/cas/crypto/blobs/") {
                b_hits.fetch_add(1, Ordering::SeqCst);
                if missing_blob_left.as_deref() == Some(sha) {
                    missing_blob_left = None;
                    let _ = write!(
                        stream,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
                    );
                    continue;
                }
                let Some(body) = blobs.get(sha) else {
                    let _ = write!(
                        stream,
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
                    );
                    continue;
                };
                if truncate_blob_left.as_deref() == Some(sha) {
                    truncate_blob_left = None;
                    let _ = write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(&body[..body.len() / 2]);
                    continue;
                }
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(body);
            } else {
                let _ = write!(
                    stream,
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"
                );
            }
        }
    });

    MockServerHandle {
        addr,
        stop,
        manifest_hits,
        manifest_by_id_hits,
        blob_hits,
        thread: Some(thread),
    }
}

#[test]
fn cold_cache_crypto_cas_round_trip_all_tables_load_view_and_warm_reuse() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let (src_store, manifest_id, manifest_bytes, blobs) =
        seed_crypto_source(&src_dir.path().join("crypto"));
    let src_manifest = src_store.read_manifest().unwrap();
    let blob_count = blobs.len();
    let server = spawn_crypto_cas_server(
        manifest_id.clone(),
        manifest_bytes.clone(),
        blobs,
        false,
        None,
        None,
    );

    let crypto_cache_root = cache_dir.path().join("crypto");
    let cas = Arc::new(
        CasMarketStore::new_crypto(
            crypto_cache_root.clone(),
            64 * 1024 * 1024,
            server.addr.clone(),
            "secret".into(),
        )
        .unwrap(),
    );
    let cold_store = CryptoDataStore::with_resolver(&crypto_cache_root, cas.clone());

    // Simulate Worker::execute pre-fetching manifest into crypto/manifests/<id>.json.
    let (resolved_id, _) = cas.ensure_manifest(None).unwrap();
    assert_eq!(resolved_id, manifest_id);
    assert_eq!(server.manifest_hits.load(Ordering::SeqCst), 1);
    assert!(!crypto_cache_root.join("manifest.json").exists());
    assert!(
        crypto_cache_root
            .join("manifests")
            .join(format!("{manifest_id}.json"))
            .is_file()
    );

    // open_snapshot(Some(&resolved_id)) hits local manifests/<id>.json with 0 extra HTTP requests!
    let (_, pinned) = cold_store.open_snapshot(Some(&resolved_id)).unwrap();
    assert_eq!(server.manifest_hits.load(Ordering::SeqCst), 1);
    assert_eq!(server.manifest_by_id_hits.load(Ordering::SeqCst), 0);

    // Full verify_crypto + all 5 tables + load_crypto_view work seamlessly from cold cache.
    let report = verify_crypto(&pinned).unwrap();
    assert_eq!(report.instrument_count, 3);
    assert_eq!(report.funding_rate_rows, 2);
    assert_eq!(report.kline_rows.get("1m"), Some(&360));
    assert_eq!(report.kline_rows.get("15m"), Some(&24));
    assert_eq!(report.kline_rows.get("1h"), Some(&6));
    assert_eq!(server.blob_hits.load(Ordering::SeqCst), blob_count);

    let mut fields = FieldSet::new();
    fields.insert(BuiltinField::AdjClose);
    fields.insert(BuiltinField::AdjVolume);
    fields.insert(BuiltinField::MarkClose);
    let ids: Vec<_> = src_store
        .read_instruments(&src_manifest)
        .unwrap()
        .into_iter()
        .map(|i| i.instrument_id)
        .collect();
    let view = load_crypto_view(
        &pinned,
        &CryptoDataRequest {
            interval: BarInterval::M15,
            instrument_ids: ids,
            start_time_ms: 1_735_689_600_000,
            end_time_ms: Some(1_735_689_600_000 + 120 * MINUTE_MS),
            warmup_bars: 0,
            fields,
        },
    )
    .unwrap();
    assert_eq!(view.panel.rows(), 8);
    assert_eq!(view.instrument_ids.len(), 3);

    // Second full pass hits warm CAS cache with 0 extra HTTP requests and 0 SHA-256 re-hashes!
    let _ = verify_crypto(&pinned).unwrap();
    assert_eq!(server.blob_hits.load(Ordering::SeqCst), blob_count);
    assert_eq!(cas.verify_hash_count(), 0);
    assert!(!crypto_cache_root.join("manifest.json").exists());
    assert!(!crypto_cache_root.join("data").exists());
}

#[test]
fn partial_download_missing_blob_corrupt_cache_and_concurrent_single_flight_recovery() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let (src_store, manifest_id, manifest_bytes, blobs) =
        seed_crypto_source(&src_dir.path().join("crypto"));
    let src_manifest = src_store.read_manifest().unwrap();
    let inst_entry = src_manifest.tables.crypto_instrument.as_ref().unwrap();
    let fund_entry = src_manifest.tables.crypto_funding_rate.as_ref().unwrap();

    let server = spawn_crypto_cas_server(
        manifest_id.clone(),
        manifest_bytes.clone(),
        blobs,
        true,
        Some(inst_entry.sha256.to_ascii_lowercase()),
        Some(fund_entry.sha256.to_ascii_lowercase()),
    );

    let crypto_cache_root = cache_dir.path().join("crypto");
    let cas = Arc::new(
        CasMarketStore::new_crypto(
            crypto_cache_root.clone(),
            64 * 1024 * 1024,
            server.addr.clone(),
            "secret".into(),
        )
        .unwrap(),
    );
    let store = CryptoDataStore::with_resolver(&crypto_cache_root, cas.clone());

    // 1. First manifest pull is truncated -> fails cleanly without caching corrupt manifest.
    assert!(cas.ensure_manifest(None).is_err());
    let manifest_cache_path = crypto_cache_root
        .join("manifests")
        .join(format!("{manifest_id}.json"));
    assert!(!manifest_cache_path.exists());

    // Retry succeeds and caches valid manifest.
    let (id, _) = cas.ensure_manifest(None).unwrap();
    assert_eq!(id, manifest_id);
    assert!(manifest_cache_path.is_file());

    // 2. Corrupt cached manifest on disk -> ensure_manifest(Some(id)) self-heals from server.
    fs::write(&manifest_cache_path, b"corrupt-json").unwrap();
    let (healed_id, healed_bytes) = cas.ensure_manifest(Some(&manifest_id)).unwrap();
    assert_eq!(healed_id, manifest_id);
    assert_eq!(healed_bytes, manifest_bytes);
    assert_eq!(server.manifest_by_id_hits.load(Ordering::SeqCst), 1);

    // 3. First pull of crypto_instrument blob is truncated -> IntegrityMismatch + zero leftover files.
    let inst_blob_path = cas.blob_path(&inst_entry.sha256);
    assert!(matches!(
        store.read_instruments(&src_manifest),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert!(!inst_blob_path.exists());
    let inst_dir = inst_blob_path.parent().unwrap();
    assert_eq!(fs::read_dir(inst_dir).unwrap().count(), 0);

    // 4. 8 concurrent readers pull the recovered crypto_instrument blob via Single-Flight (1 HTTP fetch).
    let hits_before = server.blob_hits.load(Ordering::SeqCst);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                let rows = store.read_instruments(&src_manifest).unwrap();
                assert_eq!(rows.len(), 3);
            });
        }
    });
    assert_eq!(server.blob_hits.load(Ordering::SeqCst) - hits_before, 1);

    // 5. Missing blob (404 once) fails cleanly and recovers on retry.
    assert!(store.read_funding_rates(&src_manifest).is_err());
    assert_eq!(store.read_funding_rates(&src_manifest).unwrap().len(), 2);

    // 6. External corruption of a cached blob triggers re-fetch and self-heals on fresh store.
    fs::write(&inst_blob_path, b"tampered-parquet").unwrap();
    let cas_restarted = Arc::new(
        CasMarketStore::new_crypto(
            crypto_cache_root.clone(),
            64 * 1024 * 1024,
            server.addr.clone(),
            "secret".into(),
        )
        .unwrap(),
    );
    let store_restarted = CryptoDataStore::with_resolver(&crypto_cache_root, cas_restarted);
    assert_eq!(
        store_restarted
            .read_instruments(&src_manifest)
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn cn_a_and_crypto_cas_isolation_path_safety_and_fatal_status() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cn_a_bytes = b"cn_a-blob".to_vec();
    let crypto_bytes = b"crypto-blob".to_vec();
    let cn_a_sha = format!("{:x}", Sha256::digest(&cn_a_bytes));
    let crypto_sha = format!("{:x}", Sha256::digest(&crypto_bytes));
    let cn_a_sha_srv = cn_a_sha.clone();
    let crypto_sha_srv = crypto_sha.clone();
    let cn_a_srv = cn_a_bytes.clone();
    let crypto_srv = crypto_bytes.clone();

    let server = thread::spawn(move || {
        for _ in 0..4 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut header = String::new();
            let mut reader = BufReader::new(&stream);
            while !header.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut header).unwrap() > 0);
            }
            if header.contains(&format!("GET /internal/v1/cas/blobs/{cn_a_sha_srv} ")) {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    cn_a_srv.len()
                )
                .unwrap();
                stream.write_all(&cn_a_srv).unwrap();
            } else if header.contains(&format!(
                "GET /internal/v1/cas/crypto/blobs/{crypto_sha_srv} "
            )) {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    crypto_srv.len()
                )
                .unwrap();
                stream.write_all(&crypto_srv).unwrap();
            } else if header.contains("GET /internal/v1/cas/crypto/manifests/") {
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                    MAX_MANIFEST_BYTES + 1
                )
                .unwrap();
            } else if header.contains("GET /internal/v1/cas/crypto/manifest ") {
                write!(
                    stream,
                    "HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\n\r\n"
                )
                .unwrap();
            } else {
                panic!("unexpected CAS request: {header}");
            }
        }
    });

    let cn_a_cas = CasMarketStore::new(
        root.to_path_buf(),
        cn_a_bytes.len() as u64,
        addr.clone(),
        "secret".into(),
    )
    .unwrap();
    let crypto_root = root.join("crypto");
    let crypto_cas = CasMarketStore::new_crypto(
        crypto_root.clone(),
        crypto_bytes.len() as u64,
        addr,
        "secret".into(),
    )
    .unwrap();

    // Wrong root crosses isolation boundary -> InvariantViolation.
    assert!(matches!(
        crypto_cas.ensure_file(root, "data/x.parquet", 1, &crypto_sha),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        cn_a_cas.ensure_file(&crypto_root, "data/x.parquet", 1, &cn_a_sha),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        crypto_cas.read_current_manifest_bytes(root),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        crypto_cas.read_manifest_bytes(root, &crypto_sha),
        Err(StoreError::InvariantViolation(_))
    ));

    // Path traversal / invalid relative paths rejected before network I/O.
    for bad in [
        "../escape.parquet",
        "/abs/path.parquet",
        "data/bad\0.parquet",
        "data\\slash.parquet",
        "data/not_parquet.txt",
    ] {
        assert!(matches!(
            crypto_cas.ensure_file(&crypto_root, bad, 1, &crypto_sha),
            Err(StoreError::InvariantViolation(_))
        ));
    }

    // Blobs are cleanly partitioned between <root>/blobs and <root>/crypto/blobs.
    let cn_a_path = cn_a_cas
        .ensure_file(
            root,
            "data/daily_bar/2025.parquet",
            cn_a_bytes.len() as u64,
            &cn_a_sha,
        )
        .unwrap();
    let crypto_path = crypto_cas
        .ensure_file(
            &crypto_root,
            "data/crypto_instrument.parquet",
            crypto_bytes.len() as u64,
            &crypto_sha,
        )
        .unwrap();
    assert!(cn_a_path.starts_with(root.join("blobs")));
    assert!(crypto_path.starts_with(crypto_root.join("blobs")));
    assert_eq!(cn_a_cas.used_disk_bytes(), cn_a_bytes.len() as u64);
    assert_eq!(crypto_cas.used_disk_bytes(), crypto_bytes.len() as u64);

    // Restarting cn_a_cas scans ONLY <root>/blobs and never counts or evicts crypto blobs!
    let cn_a_restarted =
        CasMarketStore::new(root.to_path_buf(), 0, "127.0.0.1:1".into(), "secret".into()).unwrap();
    assert_eq!(cn_a_restarted.used_disk_bytes(), 0);
    assert!(!cn_a_path.exists());
    assert!(crypto_path.exists());

    // Oversized manifest Content-Length is rejected cleanly before buffering.
    assert!(crypto_cas.ensure_manifest(Some(&crypto_sha)).is_err());

    // Fatal 426 on crypto_cas is tracked independently by crypto_cas.check_status().
    assert!(crypto_cas.ensure_manifest(None).is_err());
    assert!(matches!(
        crypto_cas.check_status(),
        Err(ProtoError::UpgradeRequired { status: 426, .. })
    ));
    assert!(cn_a_cas.check_status().is_ok());

    server.join().unwrap();
}
