use qsuite_core::{
    BarInterval, CRYPTO_QTY_SCALE, CryptoInstrument, CryptoKline, CryptoTradeStatus, Decimal,
    MINUTE_MS,
};
use qsuite_factor_types::eval::TimeSeriesEvalConfig;
use qsuite_store::{CryptoDataStore, CryptoSnapshotInput, manifest_id_of_bytes};
use qsuite_worker_proto::{ws::*, *};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    time::timeout,
};

fn seed_crypto_fixture(root: &std::path::Path) -> (String, Vec<u8>, HashMap<String, Vec<u8>>, i64) {
    let start_ms = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
    let inst = CryptoInstrument::binance_spot_default("BTCUSDT", start_ms).unwrap();
    let count = 96_i64;
    let bars_1h: Vec<CryptoKline> = (0..count)
        .map(|i| {
            let px = Decimal::new(50_000 + (i % 12) * 100 + i * 10, 0);
            CryptoKline {
                instrument_id: inst.instrument_id,
                open_time_ms: start_ms + i * 60 * MINUTE_MS,
                open: px,
                high: px + Decimal::new(50, 0),
                low: px - Decimal::new(30, 0),
                close: px + Decimal::new(20, 0),
                volume: Decimal::new(2_0000_0000, CRYPTO_QTY_SCALE),
                quote_amount: px * Decimal::new(2, 0),
                trade_count: 100,
                taker_buy_volume: Decimal::new(1_1000_0000, CRYPTO_QTY_SCALE),
                taker_buy_quote_amount: px,
                trade_status: CryptoTradeStatus::Trading,
            }
        })
        .collect();
    let store = CryptoDataStore::new(root);
    let manifest = store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start_ms + count * 60 * MINUTE_MS,
            instruments: vec![inst],
            funding_rates: vec![],
            klines: BTreeMap::from([(BarInterval::H1, BTreeMap::from([(2025, bars_1h)]))]),
            mark_index: BTreeMap::new(),
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();
    let manifest_bytes = fs::read(store.manifest_path()).unwrap();
    let manifest_id = manifest_id_of_bytes(&manifest_bytes);
    let mut blobs = HashMap::new();
    for (rel, _, sha) in manifest.referenced_files() {
        blobs.insert(sha.to_ascii_lowercase(), fs::read(root.join(rel)).unwrap());
    }
    (manifest_id, manifest_bytes, blobs, start_ms)
}

async fn launch_qworker(
    addr: std::net::SocketAddr,
    cache_dir: &std::path::Path,
) -> (tokio::process::Child, tempfile::TempDir) {
    let cfg_dir = tempfile::tempdir().unwrap();
    let cfg_path = cfg_dir.path().join("worker.toml");
    qsuite_storage::fs::atomic_write_str(
        &cfg_path,
        &format!(
            "[node]\nmaster='ws://{addr}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\nidle_timeout_secs=30\n",
            cache_dir.display()
        ),
    )
    .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("--config")
        .arg(cfg_path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (child, cfg_dir)
}

#[tokio::test]
async fn remote_qworker_cold_cache_evaluates_crypto_factor_end_to_end() {
    let src_dir = tempfile::tempdir().unwrap();
    let cache_dir = tempfile::tempdir().unwrap();
    let cold_cache = cache_dir.path().join("cold-cache");
    let (manifest_id, manifest_bytes, blobs, start_ms) =
        seed_crypto_fixture(&src_dir.path().join("crypto"));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (mut child, _cfg_dir) = launch_qworker(addr, &cold_cache).await;

    let manifest_hits = Arc::new(AtomicUsize::new(0));
    let blob_hits = Arc::new(AtomicUsize::new(0));
    let m_hits_srv = Arc::clone(&manifest_hits);
    let b_hits_srv = Arc::clone(&blob_hits);

    timeout(Duration::from_secs(20), async {
        // First connection is the WebSocket channel.
        let (ws_stream, _) = listener.accept().await.unwrap();
        let mut ws = WebSocket::server(ws_stream).await.unwrap();
        let WsMessage::Binary(hello_frame) = ws.recv().await.unwrap() else {
            panic!("expected worker hello");
        };
        assert!(matches!(
            WorkerToMaster::decode(&hello_frame).unwrap(),
            WorkerToMaster::Hello(_)
        ));

        // Spawn CAS HTTP responder on the same listener for subsequent connections.
        let cas_task = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = Vec::new();
                while !buf.ends_with(b"\r\n\r\n") {
                    let Ok(byte) = stream.read_u8().await else {
                        break;
                    };
                    buf.push(byte);
                }
                let header = String::from_utf8_lossy(&buf);
                let path = header
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("");
                if path == "/internal/v1/cas/crypto/manifest" {
                    m_hits_srv.fetch_add(1, Ordering::SeqCst);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                        manifest_bytes.len()
                    );
                    stream.write_all(resp.as_bytes()).await.unwrap();
                    stream.write_all(&manifest_bytes).await.unwrap();
                } else if let Some(sha) = path.strip_prefix("/internal/v1/cas/crypto/blobs/")
                    && let Some(body) = blobs.get(sha)
                {
                    b_hits_srv.fetch_add(1, Ordering::SeqCst);
                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
                    stream.write_all(resp.as_bytes()).await.unwrap();
                    stream.write_all(body).await.unwrap();
                } else {
                    stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                        .await
                        .unwrap();
                }
            }
        });

        let make_eval_req = |req_id: u64| MasterToWorker::Request {
            req_id,
            // Pass a CN_A-style manifest ID to verify crypto tasks never confuse CN_A & crypto manifests.
            manifest_id: Some("a".repeat(64)),
            estimated_core_secs: None,
            payload: ComputeRequest::EvalCryptoFactor(Box::new(EvalCryptoFactorRequest {
                spec_toml: "[steps]\noutput = \"close / ts_delay(close, 1) - 1\"\n".into(),
                params: BTreeMap::new(),
                instruments: vec!["BTCUSDT.BINANCE".into()],
                eval_config: TimeSeriesEvalConfig {
                    end_time_ms: Some(start_ms + 96 * 60 * MINUTE_MS),
                    norm_window_bars: Some(12),
                    ..TimeSeriesEvalConfig::new(BarInterval::H1, start_ms + 24 * 60 * MINUTE_MS)
                },
                include_series: false,
            })),
        };

        // Cold request: pulls crypto manifest once + kline blob once, succeeds with zero ENOENT!
        ws.send(WsMessage::Binary(
            encode_frame(&make_eval_req(1), &[]).unwrap(),
        ))
        .await
        .unwrap();
        loop {
            let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
                continue;
            };
            let decoded = WorkerToMaster::decode(&frame).unwrap();
            if let WorkerToMaster::Response { req_id, result, .. } = decoded {
                assert_eq!(req_id, 1);
                let resp = result.expect("cold-cache crypto eval must succeed without ENOENT");
                let ComputeResponse::CryptoFactorEvaluated(report) = resp else {
                    panic!("unexpected response variant");
                };
                assert_eq!(report.interval, "1h");
                assert!(report.metrics.ann_net_return.is_finite());
                assert!(report.metrics.valid_coverage_ratio > 0.0);
                break;
            }
        }
        assert_eq!(manifest_hits.load(Ordering::SeqCst), 1);
        let blobs_after_cold = blob_hits.load(Ordering::SeqCst);
        assert_eq!(blobs_after_cold, 1);
        assert!(
            cold_cache
                .join("crypto")
                .join("manifests")
                .join(format!("{manifest_id}.json"))
                .is_file()
        );
        assert!(!cold_cache.join("crypto").join("manifest.json").exists());
        assert!(!cold_cache.join("crypto").join("data").exists());

        // Second request reuses cached blob (0 extra blob fetches).
        ws.send(WsMessage::Binary(
            encode_frame(&make_eval_req(2), &[]).unwrap(),
        ))
        .await
        .unwrap();
        loop {
            let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
                continue;
            };
            let decoded = WorkerToMaster::decode(&frame).unwrap();
            if let WorkerToMaster::Response { req_id, result, .. } = decoded {
                assert_eq!(req_id, 2);
                assert!(matches!(
                    result,
                    Ok(ComputeResponse::CryptoFactorEvaluated(_))
                ));
                break;
            }
        }
        assert_eq!(blob_hits.load(Ordering::SeqCst), blobs_after_cold);

        ws.send(WsMessage::Binary(
            encode_frame(&MasterToWorker::Drain { grace_secs: 1 }, &[]).unwrap(),
        ))
        .await
        .unwrap();
        assert!(child.wait().await.unwrap().success());
        cas_task.abort();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn crypto_cas_upgrade_required_is_terminal() {
    let cache_dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (mut child, _cfg_dir) = launch_qworker(addr, &cache_dir.path().join("cold")).await;

    timeout(Duration::from_secs(10), async {
        let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert!(matches!(ws.recv().await.unwrap(), WsMessage::Binary(_)));
        let request = MasterToWorker::Request {
            req_id: 21,
            manifest_id: None,
            estimated_core_secs: None,
            payload: ComputeRequest::EvalCryptoFactor(Box::new(EvalCryptoFactorRequest {
                spec_toml: "[steps]\noutput = \"close / ts_delay(close, 1) - 1\"\n".into(),
                params: BTreeMap::new(),
                instruments: vec!["BTCUSDT.BINANCE".into()],
                eval_config: TimeSeriesEvalConfig::new(BarInterval::H1, 1_735_689_600_000),
                include_series: false,
            })),
        };
        ws.send(WsMessage::Binary(encode_frame(&request, &[]).unwrap()))
            .await
            .unwrap();
        let mut stream = listener.accept().await.unwrap().0;
        let mut buf = vec![];
        while !buf.ends_with(b"\r\n\r\n") {
            buf.push(stream.read_u8().await.unwrap());
        }
        assert!(buf.starts_with(b"GET /internal/v1/cas/crypto/manifest "));
        stream
            .write_all(b"HTTP/1.1 426 Upgrade Required\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        assert_eq!(
            child.wait().await.unwrap().code(),
            Some(EXIT_UPGRADE_REQUIRED)
        );
    })
    .await
    .unwrap();
}
