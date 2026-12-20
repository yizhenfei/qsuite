use qsuite_worker_proto::{ws::*, *};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    time::timeout,
};

async fn launch(idle: u64) -> (TcpListener, tokio::process::Child, tempfile::TempDir) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("worker.toml");
    qsuite_storage::fs::atomic_write_str(&path,&format!("[node]\nmaster='ws://{}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\nidle_timeout_secs={idle}\n",listener.local_addr().unwrap(),dir.path().join("cache").display())).unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("--config")
        .arg(path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    (listener, child, dir)
}
#[tokio::test]
async fn upgrade_and_bad_credentials_are_terminal() {
    for (status, code) in [(426, EXIT_UPGRADE_REQUIRED), (401, 1)] {
        let (listener, mut child, _dir) = launch(0).await;
        let (mut stream, _) = timeout(Duration::from_secs(10), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut buf = vec![];
        while !buf.ends_with(b"\r\n\r\n") {
            buf.push(stream.read_u8().await.unwrap());
        }
        let req = String::from_utf8(buf).unwrap();
        assert!(req.contains("Authorization: Bearer secret"));
        assert!(req.contains(&format!("X-QSuite-Build-Id: {QSUITE_BUILD_ID}")));
        stream
            .write_all(
                format!("HTTP/1.1 {status} Error\r\nContent-Length: 4\r\n\r\noops").as_bytes(),
            )
            .await
            .unwrap();
        assert_eq!(
            timeout(Duration::from_secs(5), child.wait())
                .await
                .unwrap()
                .unwrap()
                .code(),
            Some(code)
        );
    }
}
#[tokio::test]
async fn cas_upgrade_is_terminal() {
    let (listener, mut child, _dir) = launch(0).await;
    timeout(Duration::from_secs(8), async {
        let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        assert!(matches!(ws.recv().await.unwrap(), WsMessage::Binary(_)));
        let request = MasterToWorker::Request {
            req_id: 11,
            manifest_id: None,
            estimated_core_secs: None,
            payload: ComputeRequest::FinalizeRound(Default::default()),
        };
        ws.send(WsMessage::Binary(encode_frame(&request, &[]).unwrap()))
            .await
            .unwrap();
        let mut stream = listener.accept().await.unwrap().0;
        let mut buf = vec![];
        while !buf.ends_with(b"\r\n\r\n") {
            buf.push(stream.read_u8().await.unwrap())
        }
        assert!(buf.starts_with(b"GET /internal/v1/cas/manifest "));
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
    .unwrap()
}
#[tokio::test]
async fn hello_ping_and_graceful_idle_or_drain() {
    for idle in [0, 1] {
        let (listener, mut child, _dir) = launch(idle).await;
        timeout(Duration::from_secs(8), async {
            let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
                panic!()
            };
            let WorkerToMaster::Hello(h) = WorkerToMaster::decode(&frame).unwrap() else {
                panic!()
            };
            assert_eq!(h.compute_threads, 2);
            assert!(!h.worker_id.is_empty() && !h.session_id.is_empty());
            assert_eq!(
                h.capabilities.lightgbm_available,
                WorkerCapabilities::probe(None).lightgbm_available
            );
            assert!(
                h.capabilities
                    .compute_kinds
                    .contains(&ComputeKind::RunGruTrain)
            );
            assert!(h.capabilities.compute_kinds.contains(&ComputeKind::EvalGru));
            assert_eq!(
                h.capabilities.gru_backend,
                WorkerCapabilities::probe(None).gru_backend
            );
            assert_eq!(h.kind, WorkerKind::Remote);
            ws.send(WsMessage::Ping(vec![5])).await.unwrap();
            assert_eq!(ws.recv().await.unwrap(), WsMessage::Pong(vec![5]));
            if idle == 0 {
                ws.send(WsMessage::Binary(
                    encode_frame(&MasterToWorker::Drain { grace_secs: 1 }, &[]).unwrap(),
                ))
                .await
                .unwrap();
            }
            let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
                panic!()
            };
            assert!(matches!(
                WorkerToMaster::decode(&frame).unwrap(),
                WorkerToMaster::Draining
            ));
            assert!(matches!(ws.recv().await.unwrap(), WsMessage::Close(_)));
            assert!(child.wait().await.unwrap().success());
        })
        .await
        .unwrap();
    }
}

#[test]
fn qworker_binary_links_no_sqlite_or_outbound_llm_http_client() {
    let cargo = option_env!("CARGO").unwrap_or("cargo");
    let output = std::process::Command::new(cargo)
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args([
            "tree", "--locked", "-p", "qworker", "--edges", "normal", "--prefix", "depth",
        ])
        .output()
        .expect("run cargo tree for qworker");
    assert!(
        output.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let mut stack: Vec<&str> = Vec::new();
    for line in stdout.lines() {
        let digits_len = line.bytes().take_while(u8::is_ascii_digit).count();
        if digits_len == 0 {
            continue;
        }
        let depth: usize = line[..digits_len].parse().unwrap();
        let pkg = line[digits_len..].split_whitespace().next().unwrap();
        stack.truncate(depth);
        stack.push(pkg);
        assert!(
            ![
                "libsqlite3-sys",
                "rusqlite",
                "ureq",
                "qsuite-factor-store",
                "qsuite-llm-client",
                "reqwest",
                "hyper"
            ]
            .contains(&pkg),
            "stateless qworker binary must not link SQLite or outbound LLM HTTP clients; offending chain: {}",
            stack.join(" -> ")
        );
    }
    assert!(!stack.is_empty(), "empty dependency tree for qworker");
}

#[tokio::test]
async fn reconnect_changes_session_and_preserves_identity() {
    let (listener, mut child, _dir) = launch(0).await;
    timeout(Duration::from_secs(12), async {
        let mut first = None;
        for _ in 0..2 {
            let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
                panic!()
            };
            let WorkerToMaster::Hello(h) = WorkerToMaster::decode(&frame).unwrap() else {
                panic!()
            };
            if let Some((worker, session)) = first.take() {
                assert_eq!(h.worker_id, worker);
                assert_ne!(h.session_id, session);
            }
            first = Some((h.worker_id, h.session_id));
            ws.send(WsMessage::Close(None)).await.unwrap();
        }
    })
    .await
    .unwrap();
    child.kill().await.unwrap();
}

#[tokio::test]
async fn remote_strategy_compile_requires_explicit_opt_in_and_returns_binary_attachment() {
    use sha2::{Digest, Sha256};

    let source =
        include_str!("../../../crates/qsuite-strategy-compiler/src/templates/blank_skeleton.rs");
    let source_sha = format!("{:x}", Sha256::digest(source.as_bytes()));
    let make_req = |req_id: u64| MasterToWorker::Request {
        req_id,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::CompileStrategy(Box::new(CompileStrategyRequest {
            request_id: format!("req-{req_id}"),
            target_abi: WorkerTargetAbi::current(),
            sdk_fingerprint: strategy_sdk_fingerprint(),
            source_sha256: source_sha.clone(),
            source_code: source.to_owned(),
            timeout_secs: 60,
        })),
    };

    // 1. Ordinary worker (strategy_builder disabled) does not advertise and rejects compile requests.
    let (listener, mut child, _dir) = launch(0).await;
    timeout(Duration::from_secs(10), async {
        let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
            panic!()
        };
        let WorkerToMaster::Hello(h) = WorkerToMaster::decode(&frame).unwrap() else {
            panic!()
        };
        assert!(!h.capabilities.supports_strategy_compile);
        ws.send(WsMessage::Binary(make_req(1).encode().unwrap()))
            .await
            .unwrap();
        let err = loop {
            let WsMessage::Binary(resp_frame) = ws.recv().await.unwrap() else {
                continue;
            };
            match WorkerToMaster::decode(&resp_frame).unwrap() {
                WorkerToMaster::Telemetry(_)
                | WorkerToMaster::Progress { .. }
                | WorkerToMaster::Log { .. } => continue,
                WorkerToMaster::Response { result, .. } => break result.unwrap_err(),
                other => panic!("expected error Response, got {other:?}"),
            }
        };
        assert_eq!(err.kind, ErrorKind::CapabilityUnavailable);
    })
    .await
    .unwrap();
    child.kill().await.unwrap();

    // 2. Explicitly opted-in build worker compiles offline and returns verified binary attachment.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("builder.toml");
    let cargo_bin = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    qsuite_storage::fs::atomic_write_str(
        &path,
        &format!(
            "[node]\nmaster='ws://{}'\nauth_token='secret'\nworker_id='builder-1'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\n[strategy_builder]\nenabled=true\nwork_dir='{}'\ncargo_bin='{}'\n",
            listener.local_addr().unwrap(),
            dir.path().join("cas").display(),
            dir.path().join("build").display(),
            cargo_bin,
        ),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_qworker"))
        .arg("--config")
        .arg(&path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(90), async {
        let mut ws = WebSocket::server(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        let WsMessage::Binary(frame) = ws.recv().await.unwrap() else {
            panic!()
        };
        let WorkerToMaster::Hello(h) = WorkerToMaster::decode(&frame).unwrap() else {
            panic!()
        };
        assert!(h.capabilities.supports_strategy_compile);
        assert_eq!(
            h.capabilities.strategy_sdk_fingerprint.as_deref(),
            Some(strategy_sdk_fingerprint().as_str())
        );
        ws.send(WsMessage::Binary(make_req(2).encode().unwrap()))
            .await
            .unwrap();
        let out = loop {
            let WsMessage::Binary(resp_frame) = ws.recv().await.unwrap() else {
                continue;
            };
            match WorkerToMaster::decode(&resp_frame).unwrap() {
                WorkerToMaster::Telemetry(_)
                | WorkerToMaster::Progress { .. }
                | WorkerToMaster::Log { .. } => continue,
                WorkerToMaster::Response {
                    result: Ok(ComputeResponse::StrategyCompiled(out)),
                    ..
                } => break out,
                other => panic!("expected StrategyCompiled response, got {other:?}"),
            }
        };
        assert_eq!(out.request_id, "req-2");
        assert_eq!(out.source_sha256, source_sha);
        let CompileStrategyOutcome::Succeeded {
            plugin_sha256,
            plugin_blob,
            ..
        } = out.outcome
        else {
            panic!("expected compile success: {:?}", out.outcome)
        };
        let bytes = plugin_blob.bytes(&out.blobs).unwrap();
        assert!(!bytes.is_empty());
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), plugin_sha256);
    })
    .await
    .unwrap();
    child.kill().await.unwrap();
}
