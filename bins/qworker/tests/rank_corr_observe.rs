use qsuite_eval::{EvalConfig, FingerprintConfig};
use qsuite_worker_proto::{ws::*, *};
use serde_json::Value;
use std::{process::Stdio, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    time::timeout,
};

fn corr_payload() -> ComputeRequest {
    ComputeRequest::EvalGru(EvalGruRequest {
        eval: EvalConfig::new("2024-01-02".parse().unwrap()),
        fp: FingerprintConfig::default(),
        task: GruEvalTask::CorrMatrix {
            queries: vec![(
                1,
                WireFactorSource::Expr {
                    expr_toml: "[steps]\noutput = 'close'".into(),
                },
            )],
            targets: vec![],
        },
        blobs: Vec::new(),
    })
}

async fn spawn_observed_worker(
    idle: u64,
) -> (TcpListener, tokio::process::Child, tempfile::TempDir) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.toml");
    qsuite_storage::fs::atomic_write_str(
        &path,
        &format!(
            "[node]\nmaster='ws://{}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\nidle_timeout_secs={idle}\n",
            listener.local_addr().unwrap(),
            dir.path().join("cache").display()
        ),
    )
    .unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("--config")
        .arg(path)
        .env("QSUITE_TAIL_SECS", "300")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (listener, child, dir)
}

fn parse_rank_rows(stderr: &[u8]) -> Vec<Value> {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|v| v["qsuite_tail"] == 1 && v["data"]["event"] == "worker")
        .collect()
}

#[tokio::test]
async fn qworker_emits_manifest_failure_and_draining_rejection_rank_corr_rows() {
    // 1. CAS HTTP 500 during manifest resolution records failed_phase = "manifest".
    {
        let (listener, mut child, _dir) = spawn_observed_worker(0).await;
        let stderr = timeout(Duration::from_secs(10), async {
            let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            assert!(matches!(ws.recv().await.unwrap(), WsMessage::Binary(_)));
            let req = MasterToWorker::Request {
                req_id: 21,
                manifest_id: None,
                estimated_core_secs: None,
                payload: corr_payload(),
            };
            ws.send(WsMessage::Binary(encode_frame(&req, &[]).unwrap()))
                .await
                .unwrap();
            let mut http = listener.accept().await.unwrap().0;
            let mut buf = Vec::new();
            while !buf.ends_with(b"\r\n\r\n") {
                buf.push(http.read_u8().await.unwrap());
            }
            assert!(buf.starts_with(b"GET /internal/v1/cas/manifest "));
            http.write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail",
            )
            .await
            .unwrap();
            let mut got_err = false;
            while let Ok(WsMessage::Binary(resp_bytes)) = ws.recv().await {
                if let WorkerToMaster::Response { req_id, result, .. } =
                    WorkerToMaster::decode(&resp_bytes).unwrap()
                {
                    assert_eq!(req_id, 21);
                    assert!(result.is_err());
                    got_err = true;
                    break;
                }
            }
            assert!(got_err, "expected error response for req 21");
            // Wait briefly for detached tail-log thread to flush before graceful drain.
            tokio::time::sleep(Duration::from_millis(150)).await;
            ws.send(WsMessage::Binary(
                encode_frame(&MasterToWorker::Drain { grace_secs: 1 }, &[]).unwrap(),
            ))
            .await
            .unwrap();
            while let Ok(msg) = ws.recv().await {
                if matches!(msg, WsMessage::Close(_)) {
                    break;
                }
            }
            assert!(child.wait().await.unwrap().success());
            let mut stderr = Vec::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_end(&mut stderr)
                .await
                .unwrap();
            stderr
        })
        .await
        .unwrap();
        let rows = parse_rank_rows(&stderr);
        let row = rows
            .iter()
            .find(|r| r["data"]["fields"]["key"]["req_id"] == 21)
            .unwrap_or_else(|| panic!("missing req 21 in {}", String::from_utf8_lossy(&stderr)));
        let rc = &row["data"]["fields"]["rank_corr"];
        assert_eq!(rc["failed_phase"], "manifest");
        assert!(rc["manifest_wall_us"].as_u64().is_some());
        assert_eq!(rc["error_kind"], "Transient");
        let stderr_str = String::from_utf8_lossy(&stderr);
        assert!(!stderr_str.contains("CAS HTTP 500"));
        assert!(!stderr_str.contains("127.0.0.1"));
        assert!(!stderr_str.contains("secret"));
    }

    // 2. Keep an in-flight request (req_id 20) parked on CAS HTTP during Drain
    // so qworker stays alive and rejects req_id 22 with draining/DrainingRejected.
    {
        let (listener, mut child, _dir) = spawn_observed_worker(0).await;
        let stderr = timeout(Duration::from_secs(10), async {
            let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            assert!(matches!(ws.recv().await.unwrap(), WsMessage::Binary(_)));
            let hold_req = MasterToWorker::Request {
                req_id: 20,
                manifest_id: None,
                estimated_core_secs: None,
                payload: corr_payload(),
            };
            ws.send(WsMessage::Binary(encode_frame(&hold_req, &[]).unwrap()))
                .await
                .unwrap();
            let mut http = listener.accept().await.unwrap().0;
            let mut buf = Vec::new();
            while !buf.ends_with(b"\r\n\r\n") {
                buf.push(http.read_u8().await.unwrap());
            }
            assert!(buf.starts_with(b"GET /internal/v1/cas/manifest "));
            ws.send(WsMessage::Binary(
                encode_frame(&MasterToWorker::Drain { grace_secs: 5 }, &[]).unwrap(),
            ))
            .await
            .unwrap();
            let mut got_draining = false;
            while let Ok(WsMessage::Binary(frame)) = ws.recv().await {
                if matches!(
                    WorkerToMaster::decode(&frame).unwrap(),
                    WorkerToMaster::Draining
                ) {
                    got_draining = true;
                    break;
                }
            }
            assert!(got_draining, "expected Draining ack");
            let req = MasterToWorker::Request {
                req_id: 22,
                manifest_id: None,
                estimated_core_secs: None,
                payload: corr_payload(),
            };
            ws.send(WsMessage::Binary(encode_frame(&req, &[]).unwrap()))
                .await
                .unwrap();
            let mut got_reject = false;
            while let Ok(WsMessage::Binary(frame)) = ws.recv().await {
                if let WorkerToMaster::Response { req_id, result, .. } =
                    WorkerToMaster::decode(&frame).unwrap()
                {
                    assert_eq!(req_id, 22);
                    let err = result.unwrap_err();
                    assert_eq!(err.kind, ErrorKind::DrainingRejected);
                    got_reject = true;
                    break;
                }
            }
            assert!(got_reject, "expected DrainingRejected response");
            // Wait for req 22 tail row to flush while req 20 keeps qworker alive.
            tokio::time::sleep(Duration::from_millis(150)).await;
            http.write_all(
                b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 4\r\nConnection: close\r\n\r\nfail",
            )
            .await
            .unwrap();
            let mut got_hold_err = false;
            while let Ok(msg) = ws.recv().await {
                match msg {
                    WsMessage::Binary(frame) => {
                        if let WorkerToMaster::Response { req_id, result, .. } =
                            WorkerToMaster::decode(&frame).unwrap()
                        {
                            assert_eq!(req_id, 20);
                            assert!(result.is_err());
                            got_hold_err = true;
                        }
                    }
                    WsMessage::Close(_) => break,
                    _ => {}
                }
            }
            assert!(got_hold_err, "expected error response for req 20");
            assert!(child.wait().await.unwrap().success());
            let mut stderr = Vec::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_end(&mut stderr)
                .await
                .unwrap();
            stderr
        })
        .await
        .unwrap();
        let rows = parse_rank_rows(&stderr);
        let row22 = rows
            .iter()
            .find(|r| r["data"]["fields"]["key"]["req_id"] == 22)
            .unwrap_or_else(|| panic!("missing req 22 in {}", String::from_utf8_lossy(&stderr)));
        let rc22 = &row22["data"]["fields"]["rank_corr"];
        assert_eq!(rc22["failed_phase"], "draining");
        assert_eq!(rc22["error_kind"], "DrainingRejected");
    }

    // 3. Unsupported LightGBM Combine source records failed_phase = "pre_kernel" and CapabilityUnavailable.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("worker-nolgbm.toml");
        qsuite_storage::fs::atomic_write_str(
            &path,
            &format!(
                "[node]\nmaster='ws://{}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[lightgbm]\nlibrary_path='/nonexistent/qsuite.so'\n[worker]\ncompute_threads=2\nidle_timeout_secs=0\n",
                listener.local_addr().unwrap(),
                dir.path().join("cache").display()
            ),
        )
        .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_qworker"))
            .arg("--config")
            .arg(path)
            .env("QSUITE_TAIL_SECS", "300")
            .env("QSUITE_TAIL_EVERY", "1")
            .env("QSUITE_TAIL_RANK", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let eval = EvalConfig::new("2024-01-02".parse().unwrap());
        let train_benchmark = eval.resolved_benchmark();
        let lgbm_payload = ComputeRequest::EvalGru(EvalGruRequest {
            eval,
            fp: FingerprintConfig::default(),
            task: GruEvalTask::CorrMatrix {
                queries: vec![(
                    1,
                    WireFactorSource::Combine {
                        model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
                        preprocess: qsuite_factor_types::combine::FeaturePreprocess::None,
                        sampling: None,
                        signal_ema_halflife: None,
                        post_neutralize: None,
                        winsor_clip_sigma: None,
                        train_universe: qsuite_eval::UniverseSpec::AllStock,
                        train_benchmark,
                        train_min_list_days: 0,
                        input_exprs: vec!["[steps]\noutput = 'close'".into()],
                        extra_exprs: vec![],
                        ts_norm_window: None,
                        ts_zscore_col_indices: vec![],
                        model_sha256: "0".repeat(64),
                        model_blob: BlobRef { offset: 0, len: 0 },
                    },
                )],
                targets: vec![],
            },
            blobs: Vec::new(),
        });
        let stderr = timeout(Duration::from_secs(10), async {
            let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            assert!(matches!(ws.recv().await.unwrap(), WsMessage::Binary(_)));
            let req = MasterToWorker::Request {
                req_id: 23,
                manifest_id: None,
                estimated_core_secs: None,
                payload: lgbm_payload,
            };
            ws.send(WsMessage::Binary(encode_frame(&req, &[]).unwrap()))
                .await
                .unwrap();
            let mut got_cap_err = false;
            while let Ok(WsMessage::Binary(frame)) = ws.recv().await {
                if let WorkerToMaster::Response { req_id, result, .. } =
                    WorkerToMaster::decode(&frame).unwrap()
                {
                    assert_eq!(req_id, 23);
                    assert_eq!(result.unwrap_err().kind, ErrorKind::CapabilityUnavailable);
                    got_cap_err = true;
                    break;
                }
            }
            assert!(got_cap_err, "expected CapabilityUnavailable response");
            tokio::time::sleep(Duration::from_millis(150)).await;
            ws.send(WsMessage::Binary(
                encode_frame(&MasterToWorker::Drain { grace_secs: 1 }, &[]).unwrap(),
            ))
            .await
            .unwrap();
            while let Ok(msg) = ws.recv().await {
                if matches!(msg, WsMessage::Close(_)) {
                    break;
                }
            }
            assert!(child.wait().await.unwrap().success());
            let mut stderr = Vec::new();
            child
                .stderr
                .take()
                .unwrap()
                .read_to_end(&mut stderr)
                .await
                .unwrap();
            stderr
        })
        .await
        .unwrap();
        let rows = parse_rank_rows(&stderr);
        let row23 = rows
            .iter()
            .find(|r| r["data"]["fields"]["key"]["req_id"] == 23)
            .unwrap_or_else(|| panic!("missing req 23 in {}", String::from_utf8_lossy(&stderr)));
        let rc23 = &row23["data"]["fields"]["rank_corr"];
        assert_eq!(rc23["failed_phase"], "pre_kernel");
        assert_eq!(rc23["error_kind"], "CapabilityUnavailable");
    }
}
