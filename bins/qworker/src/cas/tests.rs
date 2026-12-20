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
    let addr = listener.local_addr().unwrap().to_string();
    let store = CasMarketStore::new(root.into(), 6, addr, "secret".into()).unwrap();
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
    let bbb_path = fetch("bbb").unwrap();
    let aaa_path = store.blob_path(&digest(b"aaa"));
    assert!(aaa_path.exists());
    assert!(bbb_path.exists());
    let pin = store.pin();
    fetch("aaa").unwrap();
    fetch("bbb").unwrap();
    fetch("ccc").unwrap();
    assert_eq!(store.used_disk_bytes(), 9);
    drop(pin);
    assert!(!aaa_path.exists());
    assert_eq!(store.used_disk_bytes(), 6);
    assert!(matches!(
        fetch("ddd"),
        Err(StoreError::IntegrityMismatch { .. })
    ));
    assert_eq!(store.used_disk_bytes(), 6);
    fs::write(&aaa_path, b"wrong").unwrap();
    let aaa_reloaded = fetch("aaa").unwrap();
    assert_eq!(aaa_reloaded, aaa_path);
    assert_eq!(fs::read(&aaa_path).unwrap(), b"aaa");
    assert!(!bbb_path.exists());
    server.join().unwrap();
}

#[test]
fn content_addressed_multi_generation_same_logical_path_never_evicts_active_blob() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let store = CasMarketStore::new(root.into(), 6, addr, "secret".into()).unwrap();
    let server = thread::spawn(move || {
        for data in ["v11", "v22", "v33"] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut header = String::new();
            let mut reader = BufReader::new(&stream);
            while !header.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut header).unwrap() > 0);
            }
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n{data}").unwrap();
        }
    });
    let rel = "data/daily_bar/2025.parquet";
    let sha1 = digest(b"v11");
    let sha2 = digest(b"v22");
    let sha3 = digest(b"v33");

    let p1 = store.ensure_file(root, rel, 3, &sha1).unwrap();
    let p2 = store.ensure_file(root, rel, 3, &sha2).unwrap();
    // Different generations sharing the exact same logical relative path occupy distinct immutable blobs.
    assert_ne!(p1, p2);
    assert_eq!(fs::read(&p1).unwrap(), b"v11");
    assert_eq!(fs::read(&p2).unwrap(), b"v22");

    // Fetching v33 triggers LRU eviction of v11; v22 MUST remain intact!
    let p3 = store.ensure_file(root, rel, 3, &sha3).unwrap();
    assert!(!p1.exists());
    assert!(p2.exists());
    assert!(p3.exists());
    assert_eq!(fs::read(&p2).unwrap(), b"v22");
    assert_eq!(fs::read(&p3).unwrap(), b"v33");
    assert_eq!(store.used_disk_bytes(), 6);
    server.join().unwrap();
}

#[test]
fn sync_manifest_fetches_historical_manifest_by_id_and_caches_locally() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let m1 = Manifest {
        schema_version: qsuite_store::CURRENT_SCHEMA_VERSION,
        generated_at: "2024-01-02T00:00:00Z".into(),
        calendar_start_date: "1990-12-19".into(),
        latest_trade_date: "2024-01-02".into(),
        tables: Default::default(),
    };
    let m2 = Manifest {
        latest_trade_date: "2024-01-03".into(),
        ..m1.clone()
    };
    let m1_bytes = serde_json::to_vec(&m1).unwrap();
    let m2_bytes = serde_json::to_vec(&m2).unwrap();
    let m1_id = digest(&m1_bytes);
    let m2_id = digest(&m2_bytes);
    let requests = Arc::new(AtomicUsize::new(0));
    let req_counter = requests.clone();
    let m1_clone = m1_bytes.clone();
    let m2_clone = m2_bytes.clone();
    let m1_id_srv = m1_id.clone();
    let m2_id_srv = m2_id.clone();
    let server = thread::spawn(move || {
        // Expect exactly 2 HTTP fetches: one for m1_id, one for m2_id; switching back to m1_id hits local cache!
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            req_counter.fetch_add(1, Ordering::SeqCst);
            let mut header = String::new();
            let mut reader = BufReader::new(&stream);
            while !header.ends_with("\r\n\r\n") {
                assert!(reader.read_line(&mut header).unwrap() > 0);
            }
            let body = if header.contains(&format!("GET /internal/v1/cas/manifests/{m1_id_srv} ")) {
                &m1_clone
            } else if header.contains(&format!("GET /internal/v1/cas/manifests/{m2_id_srv} ")) {
                &m2_clone
            } else {
                panic!("unexpected CAS manifest request: {header}");
            };
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .unwrap();
            stream.write_all(body).unwrap();
        }
    });

    let store = CasMarketStore::new(root.into(), 1024 * 1024, addr, "secret".into()).unwrap();
    let (id1, bytes1) = store.ensure_manifest(Some(&m1_id)).unwrap();
    assert_eq!(id1, m1_id);
    assert_eq!(bytes1, m1_bytes);
    assert_eq!(
        fs::read(root.join("manifests").join(format!("{m1_id}.json"))).unwrap(),
        m1_bytes
    );
    assert!(!root.join("manifest.json").exists());

    let (id2, bytes2) = store.ensure_manifest(Some(&m2_id)).unwrap();
    assert_eq!(id2, m2_id);
    assert_eq!(bytes2, m2_bytes);
    assert_eq!(
        fs::read(root.join("manifests").join(format!("{m2_id}.json"))).unwrap(),
        m2_bytes
    );
    assert!(!root.join("manifest.json").exists());

    // Switching back to historical m1_id hits local manifests/<m1_id>.json cache with zero extra HTTP call!
    let (id1_again, bytes1_again) = store.ensure_manifest(Some(&m1_id)).unwrap();
    assert_eq!(id1_again, m1_id);
    assert_eq!(bytes1_again, m1_bytes);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    server.join().unwrap();
}
