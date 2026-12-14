use super::*;
use std::{net::TcpListener, thread};
fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
#[test]
fn single_flight_integrity_pins_and_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let store = CasMarketStore::new(
        root.into(),
        6,
        listener.local_addr().unwrap().to_string(),
        "secret".into(),
    )
    .unwrap();
    let server = thread::spawn(move || {
        for data in ["aaa", "bbb", "ccc", "bad", "aaa"] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut header = String::new();
            let mut reader = BufReader::new(&stream);
            while !header.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut header).unwrap() > 0);
            }
            assert!(header.contains("Authorization: Bearer secret"));
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n{data}").unwrap();
        }
    });
    let fetch = |name: &str| {
        store.ensure_file(
            root,
            &format!("{name}.parquet"),
            3,
            &digest(name.as_bytes()),
        )
    };
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| fetch("aaa").unwrap());
        }
    });
    fetch("bbb").unwrap();
    let pin = store.pin();
    fetch("aaa").unwrap();
    fetch("bbb").unwrap();
    fetch("ccc").unwrap();
    assert_eq!(store.used_disk_bytes(), 9);
    drop(pin);
    assert!(!root.join("aaa.parquet").exists());
    assert_eq!(store.used_disk_bytes(), 6);
    assert!(matches!(
        fetch("ddd"),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert_eq!(fs::read_dir(root).unwrap().count(), 2);
    fs::write(root.join("aaa.parquet"), b"wrong").unwrap();
    fetch("aaa").unwrap();
    assert_eq!(fs::read(root.join("aaa.parquet")).unwrap(), b"aaa");
    assert!(!root.join("bbb.parquet").exists());
    server.join().unwrap();
}
