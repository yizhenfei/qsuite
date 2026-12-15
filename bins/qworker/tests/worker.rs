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
