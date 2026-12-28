use super::*;

/// Finish an unrelated batch between CAS resolution and the caller's first read.
/// The real eviction policy runs synchronously, without sleeps or manual unlink.
#[derive(Debug)]
struct EvictingResolver(CasMarketStore);

impl MarketFileResolver for EvictingResolver {
    fn ensure_file(
        &self,
        root: &Path,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<PathBuf, StoreError> {
        let path = self.0.ensure_file(root, rel, size, sha)?;
        drop(self.0.pin());
        Ok(path)
    }

    fn resolve_file(
        &self,
        root: &Path,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<ResolvedMarketFile, StoreError> {
        let resolved = self.0.resolve_file(root, rel, size, sha)?;
        drop(self.0.pin());
        assert!(self.0.blob_path(sha).is_file());
        assert_eq!(self.0.index.lock().unwrap().active_reads.len(), 1);
        Ok(resolved)
    }

    fn read_current_manifest_bytes(&self, root: &Path) -> Result<(String, Vec<u8>), StoreError> {
        self.0.read_current_manifest_bytes(root)
    }
}

fn open_tiny_cache(
    cache: PathBuf,
    server: &MockServerHandle,
) -> (Arc<EvictingResolver>, CryptoDataStore) {
    let resolver = Arc::new(EvictingResolver(
        CasMarketStore::new_crypto(cache.clone(), 1, server.addr.clone(), "secret".into()).unwrap(),
    ));
    let (_, store) = CryptoDataStore::with_resolver(cache, resolver.clone())
        .open_snapshot(None)
        .unwrap();
    (resolver, store)
}

#[test]
fn verify_survives_passive_eviction_and_releases_each_read() {
    let dir = tempfile::tempdir().unwrap();
    let (source, id, bytes, blobs) = seed_crypto_source(&dir.path().join("source"));
    let expected = verify_crypto(&source).unwrap();
    let server = spawn_crypto_cas_server(id, bytes, blobs, false, None, None);
    let (resolver, store) = open_tiny_cache(dir.path().join("cache"), &server);
    let cas = &resolver.0;

    // Every blob exceeds the budget. Each decode must refetch its evicted preflight input.
    assert_eq!(verify_crypto(&store).unwrap(), expected);
    assert_eq!(
        server.blob_hits.load(Ordering::SeqCst),
        2 * expected.verified_files
    );
    assert!(cas.index.lock().unwrap().active_reads.is_empty());
    drop(cas.pin());
    assert_eq!(cas.used_disk_bytes(), 0);

    // Worker::execute also pins the whole batch. Cold, then warm, use one fetch per SHA.
    let batch = cas.pin();
    assert_eq!(verify_crypto(&store).unwrap(), expected);
    assert_eq!(verify_crypto(&store).unwrap(), expected);
    assert_same_panel(&source, &store);
    assert_eq!(
        server.blob_hits.load(Ordering::SeqCst),
        3 * expected.verified_files
    );
    let manifest = source.read_manifest().unwrap();
    for (rel, _, sha) in manifest.referenced_files() {
        assert_eq!(
            fs::read(cas.blob_path(sha)).unwrap(),
            fs::read(source.root().join(rel)).unwrap()
        );
    }
    drop(batch);
    assert_eq!(cas.used_disk_bytes(), 0);
    assert!(cas.index.lock().unwrap().active_reads.is_empty());
}

fn assert_same_panel(source: &CryptoDataStore, cached: &CryptoDataStore) {
    let manifest = source.read_manifest().unwrap();
    let request = CryptoDataRequest {
        interval: BarInterval::M1,
        instrument_ids: source
            .read_instruments(&manifest)
            .unwrap()
            .into_iter()
            .map(|i| i.instrument_id)
            .collect(),
        start_time_ms: manifest.cutoff_time_ms - 120 * MINUTE_MS,
        end_time_ms: None,
        warmup_bars: 0,
        fields: [
            BuiltinField::AdjClose,
            BuiltinField::AdjVolume,
            BuiltinField::MarkClose,
            BuiltinField::IndexClose,
            BuiltinField::FundingRate,
            BuiltinField::OpenInterest,
        ]
        .into_iter()
        .collect(),
    };
    let local = load_crypto_view(source, &request).unwrap().panel;
    let remote = load_crypto_view(cached, &request).unwrap().panel;
    assert_eq!(remote.asset_ids, local.asset_ids);
    assert_eq!(remote.bar_times, local.bar_times);
    for field in request.fields.iter() {
        let expected = &local.loaded.numeric[field];
        let actual = &remote.loaded.numeric[field];
        assert_eq!(actual.len(), 360);
        assert!(
            actual
                .iter()
                .map(|v| v.to_bits())
                .eq(expected.iter().map(|v| v.to_bits())),
            "different bits for {field:?}"
        );
    }
}

#[test]
fn preflight_releases_reads_on_truncated_download_and_same_size_corruption() {
    let dir = tempfile::tempdir().unwrap();
    let (source, id, bytes, blobs) = seed_crypto_source(&dir.path().join("source"));
    let manifest = source.read_manifest().unwrap();
    let inst = manifest.tables.crypto_instrument.unwrap();
    let fund = manifest.tables.crypto_funding_rate.unwrap();
    let server = spawn_crypto_cas_server(id, bytes, blobs, false, Some(fund.sha256.clone()), None);
    let (resolver, store) = open_tiny_cache(dir.path().join("cache"), &server);
    let cas = &resolver.0;

    let batch = cas.pin();
    assert!(matches!(
        verify_crypto(&store),
        Err(StoreError::IntegrityMismatch { path, .. }) if path == fund.path
    ));
    assert!(!cas.blob_path(&fund.sha256).exists());
    assert!(cas.index.lock().unwrap().active_reads.is_empty());

    // Preserve the warm-hit identity and mtime. Explicit verification must still hash the bytes.
    let path = cas.blob_path(&inst.sha256);
    let mut file = fs::OpenOptions::new().write(true).open(&path).unwrap();
    let modified = file.metadata().unwrap().modified().unwrap();
    file.write_all(b"X").unwrap();
    file.set_modified(modified).unwrap();
    drop(file);
    assert!(matches!(
        verify_crypto(&store),
        Err(StoreError::IntegrityMismatch { path, detail })
            if path == inst.path && detail.starts_with("sha256 ")
    ));
    assert_eq!(cas.verify_hash_count(), 0);
    assert!(cas.index.lock().unwrap().active_reads.is_empty());
    drop(batch);
    assert!(!path.exists());
    assert_eq!(cas.used_disk_bytes(), 0);

    assert_eq!(
        verify_crypto(&store).unwrap(),
        verify_crypto(&source).unwrap()
    );
    drop(cas.pin());
    assert_eq!(cas.used_disk_bytes(), 0);
}
