use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use qsuite_core::{
    BarInterval, CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoFundingRate,
    CryptoInstrument, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics, CryptoTradeStatus,
    Decimal, MINUTE_MS,
};
use qsuite_store::{
    CryptoDataStore, CryptoSnapshotInput, MarketFileResolver, ResolvedMarketFile, StoreError,
    manifest_id_of_bytes, read_crypto_funding_rates_parquet, read_crypto_instruments_parquet,
    read_crypto_klines_parquet, read_crypto_mark_index_parquet, read_crypto_oi_metrics_parquet,
    verify_crypto,
};

fn make_1m_bars(
    inst: &CryptoInstrument,
    start_ms: i64,
    count: i64,
    base_px: i64,
) -> Vec<CryptoKline> {
    (0..count)
        .map(|i| {
            let base = Decimal::new(base_px + i, 0);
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
                taker_buy_quote_amount: base / Decimal::new(2, 0),
                trade_status: CryptoTradeStatus::Trading,
            }
        })
        .collect()
}

fn rollup_bars(
    inst: &CryptoInstrument,
    bars_1m: &[CryptoKline],
    bars_per_bucket: usize,
) -> Vec<CryptoKline> {
    bars_1m
        .chunks_exact(bars_per_bucket)
        .map(|chunk| CryptoKline {
            instrument_id: inst.instrument_id,
            open_time_ms: chunk[0].open_time_ms,
            open: chunk.first().unwrap().open,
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

fn seed_multi_symbol_crypto_store(root: &Path, price_offset: i64) -> CryptoSnapshotInput {
    // 2024-12-31T23:00:00Z -> spans 2024 (60m) and 2025 (60m) for multi-year partitions.
    let start_2024_ms = 1_735_686_000_000_i64;
    let start_2025_ms = 1_735_689_600_000_i64;
    let btc_spot = CryptoInstrument::binance_spot_default("BTCUSDT", start_2024_ms).unwrap();
    let btc_perp = CryptoInstrument::binance_usdt_perp_default("BTCUSDT", start_2024_ms).unwrap();
    let eth_spot = CryptoInstrument::binance_spot_default("ETHUSDT", start_2024_ms).unwrap();
    let eth_perp = CryptoInstrument::binance_usdt_perp_default("ETHUSDT", start_2024_ms).unwrap();

    let mut instruments = vec![
        btc_spot.clone(),
        btc_perp.clone(),
        eth_spot.clone(),
        eth_perp.clone(),
    ];
    instruments.sort_by_key(|i| i.instrument_id);

    let mut m1_2024 = Vec::new();
    let mut m1_2025 = Vec::new();
    let mut m15_2024 = Vec::new();
    let mut m15_2025 = Vec::new();
    let mut h1_2024 = Vec::new();
    let mut h1_2025 = Vec::new();
    let mut mark_m1_2024 = Vec::new();
    let mut mark_m1_2025 = Vec::new();
    let mut oi_m5_2024 = Vec::new();
    let mut oi_m5_2025 = Vec::new();
    let mut funding = Vec::new();

    for (idx, inst) in instruments.iter().enumerate() {
        let px = 50_000 + price_offset + (idx as i64) * 1_000;
        let b24 = make_1m_bars(inst, start_2024_ms, 60, px);
        let b25 = make_1m_bars(inst, start_2025_ms, 60, px + 100);
        m15_2024.extend(rollup_bars(inst, &b24, 15));
        m15_2025.extend(rollup_bars(inst, &b25, 15));
        h1_2024.extend(rollup_bars(inst, &b24, 60));
        h1_2025.extend(rollup_bars(inst, &b25, 60));
        if inst.instrument_id.as_str().contains("PERP") {
            for b in &b24 {
                mark_m1_2024.push(CryptoMarkIndexKline {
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
            for b in &b25 {
                mark_m1_2025.push(CryptoMarkIndexKline {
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
            oi_m5_2024.push(CryptoOiMetrics {
                instrument_id: inst.instrument_id,
                sample_time_ms: start_2024_ms,
                open_interest: Decimal::new(500_0000_0000, CRYPTO_QTY_SCALE),
                open_interest_value: Decimal::new(500_000_000_000, CRYPTO_PRICE_SCALE),
                top_trader_ls_acc_ratio: Some(Decimal::new(1_2000_0000, CRYPTO_RATE_SCALE)),
                top_trader_ls_pos_ratio: None,
                global_ls_acc_ratio: None,
                taker_ls_vol_ratio: None,
            });
            oi_m5_2025.push(CryptoOiMetrics {
                instrument_id: inst.instrument_id,
                sample_time_ms: start_2025_ms,
                open_interest: Decimal::new(600_0000_0000, CRYPTO_QTY_SCALE),
                open_interest_value: Decimal::new(600_000_000_000, CRYPTO_PRICE_SCALE),
                top_trader_ls_acc_ratio: Some(Decimal::new(1_3000_0000, CRYPTO_RATE_SCALE)),
                top_trader_ls_pos_ratio: None,
                global_ls_acc_ratio: None,
                taker_ls_vol_ratio: None,
            });
            funding.push(CryptoFundingRate {
                instrument_id: inst.instrument_id,
                funding_time_ms: start_2025_ms,
                funding_rate: Decimal::new(10_000, CRYPTO_RATE_SCALE),
                mark_price: Some(Decimal::new(px, 0)),
            });
        }
        m1_2024.extend(b24);
        m1_2025.extend(b25);
    }

    for v in [
        &mut m1_2024,
        &mut m1_2025,
        &mut m15_2024,
        &mut m15_2025,
        &mut h1_2024,
        &mut h1_2025,
    ] {
        v.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    }
    mark_m1_2024.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    mark_m1_2025.sort_by_key(|b| (b.instrument_id, b.open_time_ms));
    oi_m5_2024.sort_by_key(|b| (b.instrument_id, b.sample_time_ms));
    oi_m5_2025.sort_by_key(|b| (b.instrument_id, b.sample_time_ms));
    funding.sort_by_key(|f| (f.instrument_id, f.funding_time_ms));

    let mut klines = BTreeMap::new();
    klines.insert(
        BarInterval::M1,
        BTreeMap::from([(2024, m1_2024), (2025, m1_2025)]),
    );
    klines.insert(
        BarInterval::M15,
        BTreeMap::from([(2024, m15_2024), (2025, m15_2025)]),
    );
    klines.insert(
        BarInterval::H1,
        BTreeMap::from([(2024, h1_2024), (2025, h1_2025)]),
    );

    let mut mark_index = BTreeMap::new();
    mark_index.insert(
        BarInterval::M1,
        BTreeMap::from([(2024, mark_m1_2024), (2025, mark_m1_2025)]),
    );

    let mut oi_metrics = BTreeMap::new();
    oi_metrics.insert(
        BarInterval::M5,
        BTreeMap::from([(2024, oi_m5_2024), (2025, oi_m5_2025)]),
    );

    let input = CryptoSnapshotInput {
        symbols: vec!["BTCUSDT".into(), "ETHUSDT".into()],
        cutoff_time_ms: start_2025_ms + 60 * MINUTE_MS,
        instruments,
        funding_rates: funding,
        klines,
        mark_index,
        oi_metrics,
    };
    let store = CryptoDataStore::new(root);
    store.publish_snapshot(&input).unwrap();
    input
}

#[derive(Debug)]
struct MockCasResolver {
    source_root: PathBuf,
    cache_root: PathBuf,
    blobs_by_sha: HashMap<String, PathBuf>,
    manifest_bytes: Vec<u8>,
    manifest_id: String,
    calls: AtomicUsize,
    tamper_manifest_id: bool,
    tamper_verified_size: bool,
}

impl MockCasResolver {
    fn from_source(source_root: &Path, cache_root: &Path) -> Self {
        let store = CryptoDataStore::new(source_root);
        let manifest_bytes = fs::read(store.manifest_path()).unwrap();
        let manifest_id = manifest_id_of_bytes(&manifest_bytes);
        let manifest = store.read_manifest().unwrap();
        let mut blobs_by_sha = HashMap::new();
        for (rel, _, sha) in manifest.referenced_files() {
            blobs_by_sha.insert(sha.to_ascii_lowercase(), source_root.join(rel));
        }
        Self {
            source_root: source_root.to_path_buf(),
            cache_root: cache_root.to_path_buf(),
            blobs_by_sha,
            manifest_bytes,
            manifest_id,
            calls: AtomicUsize::new(0),
            tamper_manifest_id: false,
            tamper_verified_size: false,
        }
    }

    fn materialize_blob(&self, sha: &str) -> Result<PathBuf, StoreError> {
        let lower = sha.to_ascii_lowercase();
        let src = self
            .blobs_by_sha
            .get(&lower)
            .ok_or_else(|| StoreError::IntegrityMismatch {
                path: lower.clone(),
                detail: "blob missing on mock CAS".into(),
            })?;
        let dest = self
            .cache_root
            .join("blobs")
            .join(&lower[..2])
            .join(format!("{lower}.parquet"));
        if !dest.exists() {
            fs::create_dir_all(dest.parent().unwrap())?;
            fs::copy(src, &dest)?;
        }
        Ok(dest)
    }
}

impl MarketFileResolver for MockCasResolver {
    fn ensure_file(
        &self,
        root: &Path,
        _rel_path: &str,
        _expected_size: u64,
        expected_sha256: &str,
    ) -> Result<PathBuf, StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(root, self.cache_root);
        self.materialize_blob(expected_sha256)
    }

    fn resolve_file(
        &self,
        root: &Path,
        rel_path: &str,
        expected_size: u64,
        expected_sha256: &str,
    ) -> Result<ResolvedMarketFile, StoreError> {
        let path = self.ensure_file(root, rel_path, expected_size, expected_sha256)?;
        if self.tamper_verified_size {
            let short = self.cache_root.join("short.parquet");
            fs::write(&short, b"x")?;
            return Ok(ResolvedMarketFile::Verified {
                file: File::open(&short)?,
                path: short,
                lease: Box::new(()),
            });
        }
        Ok(ResolvedMarketFile::Verified {
            file: File::open(&path)?,
            path,
            lease: Box::new(()),
        })
    }

    fn read_manifest_bytes(&self, root: &Path, manifest_id: &str) -> Result<Vec<u8>, StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(root, self.cache_root);
        if self.tamper_manifest_id {
            return Ok(b"{\"tampered\":true}".to_vec());
        }
        if manifest_id == self.manifest_id {
            let dest = self
                .cache_root
                .join("manifests")
                .join(format!("{manifest_id}.json"));
            fs::create_dir_all(dest.parent().unwrap())?;
            fs::write(&dest, &self.manifest_bytes)?;
            return Ok(self.manifest_bytes.clone());
        }
        Err(StoreError::ManifestNotFound(
            self.source_root.join("manifest.history").join(manifest_id),
        ))
    }

    fn read_current_manifest_bytes(&self, root: &Path) -> Result<(String, Vec<u8>), StoreError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(root, self.cache_root);
        let id = if self.tamper_manifest_id {
            "0".repeat(64)
        } else {
            self.manifest_id.clone()
        };
        Ok((id, self.manifest_bytes.clone()))
    }
}

#[test]
fn cold_cache_reads_all_five_tables_multi_symbol_and_multi_interval() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let src_root = src_dir.path().join("crypto");
    let cache_root = cache_dir.path().join("crypto");
    fs::create_dir_all(&cache_root).unwrap();

    let input = seed_multi_symbol_crypto_store(&src_root, 0);
    let local_store = CryptoDataStore::new(&src_root);
    let local_manifest = local_store.read_manifest().unwrap();

    let resolver = Arc::new(MockCasResolver::from_source(&src_root, &cache_root));
    let expected_id = resolver.manifest_id.clone();
    let cold_store = CryptoDataStore::with_resolver(&cache_root, resolver.clone());

    assert!(!cold_store.exists());
    assert!(!cache_root.join("manifest.json").exists());

    // 1. Direct read_manifest works on a cold CAS cache without manifest.json on disk.
    let manifest = cold_store.read_manifest().unwrap();
    assert_eq!(manifest, local_manifest);
    assert!(!cache_root.join("manifest.json").exists());

    // 2. open_snapshot pins the manifest (idempotent on re-open) and forbids publishing.
    let (opened_id, pinned) = cold_store.open_snapshot(None).unwrap();
    assert_eq!(opened_id, expected_id);
    assert_eq!(pinned.pinned_manifest_id(), Some(expected_id.as_str()));
    assert!(pinned.exists());
    let (same_id, pinned_again) = pinned.open_snapshot(Some(&expected_id)).unwrap();
    assert_eq!(same_id, expected_id);
    assert_eq!(
        pinned_again.pinned_manifest_id(),
        Some(expected_id.as_str())
    );
    let (same_none, _) = pinned.open_snapshot(None).unwrap();
    assert_eq!(same_none, expected_id);
    assert!(matches!(
        pinned.publish_snapshot(&input),
        Err(StoreError::InvariantViolation(_))
    ));

    // 3. resolve_file returns the CAS blob path under blobs/<2hex>/<sha>.parquet, NOT data/...,
    //    and every public read_crypto_*_parquet helper decodes directly from those blob paths.
    let inst_entry = manifest.tables.crypto_instrument.as_ref().unwrap();
    let resolved_path = pinned
        .resolve_file(&inst_entry.path, inst_entry.byte_size, &inst_entry.sha256)
        .unwrap();
    assert!(resolved_path.starts_with(cache_root.join("blobs")));
    assert!(resolved_path.is_file());
    assert!(!cache_root.join(&inst_entry.path).exists());
    assert_eq!(
        read_crypto_instruments_parquet(&resolved_path)
            .unwrap()
            .len(),
        4
    );

    let fund_entry = manifest.tables.crypto_funding_rate.as_ref().unwrap();
    let fund_blob = pinned
        .resolve_file(&fund_entry.path, fund_entry.byte_size, &fund_entry.sha256)
        .unwrap();
    assert_eq!(
        read_crypto_funding_rates_parquet(&fund_blob).unwrap().len(),
        2
    );

    let kline_part = &manifest.tables.crypto_kline["1h"].partitions[0];
    let kline_blob = pinned
        .resolve_file(&kline_part.path, kline_part.byte_size, &kline_part.sha256)
        .unwrap();
    assert_eq!(read_crypto_klines_parquet(&kline_blob).unwrap().len(), 4);

    let mark_part = &manifest.tables.crypto_mark_index["1m"].partitions[0];
    let mark_blob = pinned
        .resolve_file(&mark_part.path, mark_part.byte_size, &mark_part.sha256)
        .unwrap();
    assert_eq!(
        read_crypto_mark_index_parquet(&mark_blob).unwrap().len(),
        120
    );

    let oi_part = &manifest.tables.crypto_oi_metrics["5m"].partitions[0];
    let oi_blob = pinned
        .resolve_file(&oi_part.path, oi_part.byte_size, &oi_part.sha256)
        .unwrap();
    assert_eq!(read_crypto_oi_metrics_parquet(&oi_blob).unwrap().len(), 2);

    // 4. All 5 tables decode identically across multiple symbols, intervals, and years.
    assert_eq!(
        pinned.read_instruments(&manifest).unwrap(),
        local_store.read_instruments(&local_manifest).unwrap()
    );
    assert_eq!(
        pinned.read_funding_rates(&manifest).unwrap(),
        local_store.read_funding_rates(&local_manifest).unwrap()
    );
    for iv in [BarInterval::M1, BarInterval::M15, BarInterval::H1] {
        assert_eq!(
            pinned.read_klines(&manifest, iv, None).unwrap(),
            local_store.read_klines(&local_manifest, iv, None).unwrap()
        );
        assert_eq!(
            pinned
                .read_klines(&manifest, iv, Some((2025, 2025)))
                .unwrap(),
            local_store
                .read_klines(&local_manifest, iv, Some((2025, 2025)))
                .unwrap()
        );
    }
    assert_eq!(
        pinned
            .read_mark_index(&manifest, BarInterval::M1, None)
            .unwrap(),
        local_store
            .read_mark_index(&local_manifest, BarInterval::M1, None)
            .unwrap()
    );
    assert_eq!(
        pinned
            .read_oi_metrics(&manifest, BarInterval::M5, None)
            .unwrap(),
        local_store
            .read_oi_metrics(&local_manifest, BarInterval::M5, None)
            .unwrap()
    );

    // 5. verify_crypto succeeds cleanly against the cold CAS-backed CryptoDataStore.
    let report = verify_crypto(&pinned).unwrap();
    assert_eq!(report.instrument_count, 4);
    assert_eq!(report.funding_rate_rows, 2);
    assert_eq!(report.kline_rows.get("1m"), Some(&480));
    assert_eq!(report.kline_rows.get("15m"), Some(&32));
    assert_eq!(report.kline_rows.get("1h"), Some(&8));
    assert!(!cache_root.join("manifest.json").exists());
    assert!(!cache_root.join("data").exists());
}

#[test]
fn rejects_path_traversal_illegal_paths_and_invalid_digests() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let src_root = src_dir.path().join("crypto");
    let cache_root = cache_dir.path().join("crypto");
    fs::create_dir_all(&cache_root).unwrap();

    seed_multi_symbol_crypto_store(&src_root, 0);
    let resolver = Arc::new(MockCasResolver::from_source(&src_root, &cache_root));
    let cas_store = CryptoDataStore::with_resolver(&cache_root, resolver.clone());
    let local_store = CryptoDataStore::new(&src_root);
    let valid_sha = "a".repeat(64);

    let bad_paths = [
        "",
        "../secret.parquet",
        "data/../../etc/passwd.parquet",
        "/etc/passwd.parquet",
        "./data/crypto_instrument.parquet",
        "data/not_parquet.json",
        "data/bad\0null.parquet",
        "data\\backslash.parquet",
    ];

    for bad in bad_paths {
        assert!(
            matches!(
                cas_store.resolve_file(bad, 10, &valid_sha),
                Err(StoreError::InvariantViolation(_))
            ),
            "CAS store must reject illegal path {bad:?}"
        );
        assert!(
            matches!(
                local_store.resolve_file(bad, 10, &valid_sha),
                Err(StoreError::InvariantViolation(_))
            ),
            "local store must reject illegal path {bad:?}"
        );
    }

    for bad_sha in ["", "short", &"g".repeat(64)] {
        assert!(matches!(
            cas_store.resolve_file("data/x.parquet", 10, bad_sha),
            Err(StoreError::InvariantViolation(_))
        ));
    }

    // Resolver must NEVER be called for invalid paths or digests.
    assert_eq!(resolver.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn rejects_digest_mismatch_verified_size_mismatch_and_resolves_local_history() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let src_root = src_dir.path().join("crypto");
    let cache_root = cache_dir.path().join("crypto");
    fs::create_dir_all(&cache_root).unwrap();

    // Missing local manifest -> ManifestNotFound.
    let empty_local = CryptoDataStore::new(src_dir.path().join("absent"));
    assert!(matches!(
        empty_local.read_manifest(),
        Err(StoreError::ManifestNotFound(_))
    ));

    // Directory in place of manifest.json -> InvariantViolation.
    let dir_manifest_root = src_dir.path().join("dir_manifest");
    fs::create_dir_all(dir_manifest_root.join("manifest.json")).unwrap();
    let dir_store = CryptoDataStore::new(&dir_manifest_root);
    assert!(matches!(
        dir_store.read_manifest(),
        Err(StoreError::InvariantViolation(_))
    ));
    assert!(matches!(
        dir_store.resolve_manifest_bytes(&"a".repeat(64)),
        Err(StoreError::InvariantViolation(_))
    ));

    // Publish v1 then v2 so v1 is archived into manifest.history/<v1_id>.json.
    seed_multi_symbol_crypto_store(&src_root, 0);
    let local_store = CryptoDataStore::new(&src_root);
    let v1_bytes = fs::read(local_store.manifest_path()).unwrap();
    let v1_id = manifest_id_of_bytes(&v1_bytes);

    seed_multi_symbol_crypto_store(&src_root, 500);
    let v2_bytes = fs::read(local_store.manifest_path()).unwrap();
    let v2_id = manifest_id_of_bytes(&v2_bytes);
    assert_ne!(v1_id, v2_id);

    // Local resolve_manifest_bytes & open_snapshot resolve both current v2 and archived v1.
    assert_eq!(
        local_store.resolve_manifest_bytes(&v2_id).unwrap(),
        v2_bytes
    );
    assert_eq!(
        local_store.resolve_manifest_bytes(&v1_id).unwrap(),
        v1_bytes
    );
    let (pinned_v1_id, pinned_v1) = local_store.open_snapshot(Some(&v1_id)).unwrap();
    assert_eq!(pinned_v1_id, v1_id);
    assert_eq!(
        pinned_v1.read_manifest().unwrap().tables,
        serde_json::from_slice::<qsuite_store::CryptoManifest>(&v1_bytes)
            .unwrap()
            .tables
    );
    assert!(matches!(
        local_store.resolve_manifest_bytes(&"f".repeat(64)),
        Err(StoreError::ManifestNotFound(_))
    ));

    // Corrupt archived v1 manifest -> IntegrityMismatch.
    let v1_hist = src_root
        .join("manifest.history")
        .join(format!("{v1_id}.json"));
    fs::write(&v1_hist, b"{}").unwrap();
    assert!(matches!(
        local_store.resolve_manifest_bytes(&v1_id),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    fs::remove_file(&v1_hist).unwrap();
    fs::create_dir(&v1_hist).unwrap();
    assert!(matches!(
        local_store.resolve_manifest_bytes(&v1_id),
        Err(StoreError::IntegrityMismatch { .. })
    ));

    // Resolver returning mismatched manifest digest -> IntegrityMismatch.
    let mut bad_manifest_resolver = MockCasResolver::from_source(&src_root, &cache_root);
    bad_manifest_resolver.tamper_manifest_id = true;
    let bad_manifest_store =
        CryptoDataStore::with_resolver(&cache_root, Arc::new(bad_manifest_resolver));
    assert!(matches!(
        bad_manifest_store.read_manifest(),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert!(matches!(
        bad_manifest_store.resolve_manifest_bytes(&v2_id),
        Err(StoreError::IntegrityMismatch { .. })
    ));

    // Resolver returning Verified handle whose file size disagrees with expected size -> IntegrityMismatch.
    let mut bad_size_resolver = MockCasResolver::from_source(&src_root, &cache_root);
    bad_size_resolver.tamper_verified_size = true;
    let bad_size_store = CryptoDataStore::with_resolver(&cache_root, Arc::new(bad_size_resolver));
    let manifest = bad_size_store.read_manifest().unwrap();
    assert!(matches!(
        bad_size_store.read_instruments(&manifest),
        Err(StoreError::IntegrityMismatch { .. })
    ));
}
