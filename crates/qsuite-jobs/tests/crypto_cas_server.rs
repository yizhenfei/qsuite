use std::collections::BTreeMap;
use std::fs;
use std::time::Duration;

use qsuite_core::{
    BarInterval, CRYPTO_QTY_SCALE, CryptoInstrument, CryptoKline, CryptoTradeStatus, Decimal,
    MINUTE_MS,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::config::WorkerServerConfig;
use qsuite_storage::{PathSource, StorageLayout};
use qsuite_store::{CryptoDataStore, CryptoSnapshotInput, manifest_id_of_bytes};
use qsuite_worker_proto::QSUITE_BUILD_ID;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{sleep, timeout};

fn publish_crypto_snapshot(
    root: &std::path::Path,
    base_px: i64,
) -> (String, Vec<u8>, String, Vec<u8>) {
    let start_ms = 1_735_689_600_000_i64;
    let inst = CryptoInstrument::binance_spot_default("BTCUSDT", start_ms).unwrap();
    let bar = CryptoKline {
        instrument_id: inst.instrument_id,
        open_time_ms: start_ms,
        open: Decimal::new(base_px, 0),
        high: Decimal::new(base_px + 10, 0),
        low: Decimal::new(base_px - 10, 0),
        close: Decimal::new(base_px + 5, 0),
        volume: Decimal::new(1_0000_0000, CRYPTO_QTY_SCALE),
        quote_amount: Decimal::new(base_px, 0),
        trade_count: 10,
        taker_buy_volume: Decimal::new(5000_0000, CRYPTO_QTY_SCALE),
        taker_buy_quote_amount: Decimal::new(base_px / 2, 0),
        trade_status: CryptoTradeStatus::Trading,
    };
    let store = CryptoDataStore::new(root);
    let manifest = store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start_ms + 60 * MINUTE_MS,
            instruments: vec![inst],
            funding_rates: vec![],
            klines: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2025, vec![bar])]))]),
            mark_index: BTreeMap::new(),
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();
    let manifest_bytes = fs::read(store.manifest_path()).unwrap();
    let manifest_id = manifest_id_of_bytes(&manifest_bytes);
    let kline_part = &manifest.tables.crypto_kline["1h"].partitions[0];
    let blob_bytes = fs::read(root.join(&kline_part.path)).unwrap();
    (
        manifest_id,
        manifest_bytes,
        kline_part.sha256.to_ascii_lowercase(),
        blob_bytes,
    )
}

async fn http_get(addr: std::net::SocketAddr, path: &str, token: &str) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nX-QSuite-Build-Id: {QSUITE_BUILD_ID}\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header separator");
    let header = String::from_utf8_lossy(&raw[..split]);
    let status = header
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    (status, raw[split + 4..].to_vec())
}

#[tokio::test]
async fn crypto_cas_server_serves_current_historical_manifests_and_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_path_buf(), PathSource::Derived);
    let crypto_dir = layout.market_dir().join("crypto");
    let (v1_id, v1_bytes, v1_blob_sha, v1_blob_bytes) =
        publish_crypto_snapshot(&crypto_dir, 50_000);
    let (v2_id, v2_bytes, v2_blob_sha, v2_blob_bytes) =
        publish_crypto_snapshot(&crypto_dir, 60_000);
    assert_ne!(v1_id, v2_id);
    assert_ne!(v1_blob_sha, v2_blob_sha);

    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("cluster-secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 4,
        ..Default::default()
    });
    let manager = JobManager::new(cfg).unwrap();
    let (stop, rx) = watch::channel(false);
    let scheduler = tokio::spawn({
        let m = manager.clone();
        async move { m.run_scheduler(rx).await }
    });
    timeout(Duration::from_secs(10), async {
        while manager.cluster_status().worker_server_addr.is_none() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let addr = manager.cluster_status().worker_server_addr.unwrap();

    // Current manifest endpoint serves v2.
    let (status, body) = http_get(addr, "/internal/v1/cas/crypto/manifest", "cluster-secret").await;
    assert_eq!(status, 200);
    assert_eq!(body, v2_bytes);

    // Historical manifest-by-id endpoint resolves BOTH archived v1 and current v2.
    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/manifests/{v1_id}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v1_bytes);

    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/manifests/{v2_id}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v2_bytes);

    let (status, _) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/manifests/{}", "f".repeat(64)),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 404);

    // Blob endpoint serves both v1 and v2 blobs accurately, and returns 404 for unknown sha.
    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/blobs/{v1_blob_sha}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v1_blob_bytes);

    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/blobs/{v2_blob_sha}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v2_blob_bytes);

    // Reloading after a v3 publish immediately serves v3 manifest and v3 blob.
    let (v3_id, v3_bytes, v3_blob_sha, v3_blob_bytes) =
        publish_crypto_snapshot(&crypto_dir, 70_000);
    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/blobs/{v3_blob_sha}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v3_blob_bytes);

    let (status, body) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/manifests/{v3_id}"),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body, v3_bytes);

    let (status, _) = http_get(
        addr,
        &format!("/internal/v1/cas/crypto/blobs/{}", "0".repeat(64)),
        "cluster-secret",
    )
    .await;
    assert_eq!(status, 404);

    stop.send_replace(true);
    timeout(Duration::from_secs(8), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
