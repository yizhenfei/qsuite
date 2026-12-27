use qsuite_store::{CryptoManifest, Manifest, MarketFileResolver, ResolvedMarketFile, StoreError};
use qsuite_worker_proto::{ProtoError, QSUITE_BUILD_ID};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs,
    io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write},
    net::TcpStream,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU16, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};

const BLOBS_DIR: &str = "blobs";
const MANIFESTS_DIR: &str = "manifests";

#[cfg(unix)]
fn file_identity(meta: &fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_identity(_meta: &fs::Metadata) -> Option<(u64, u64)> {
    None
}

struct CachedBlob {
    path: PathBuf,
    size: u64,
    last_used_tick: u64,
    verified_mtime: Option<SystemTime>,
    verified_id: Option<(u64, u64)>,
}

#[derive(Default)]
struct Index {
    blobs: HashMap<String, CachedBlob>,
    active_reads: HashMap<String, usize>,
    tick: u64,
    bytes: u64,
    batches: BTreeSet<u64>,
}

impl Index {
    fn next(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }
    fn forget(&mut self, sha: &str) {
        if let Some(old) = self.blobs.remove(sha) {
            self.bytes -= old.size;
        }
    }
    fn record(&mut self, sha: &str, path: &Path, meta: &fs::Metadata, verified: bool) {
        self.forget(sha);
        let tick = self.next();
        self.bytes += meta.len();
        self.blobs.insert(
            sha.into(),
            CachedBlob {
                path: path.into(),
                size: meta.len(),
                last_used_tick: tick,
                verified_mtime: verified.then(|| meta.modified().ok()).flatten(),
                verified_id: verified.then(|| file_identity(meta)).flatten(),
            },
        );
    }
    fn acquire_read(&mut self, sha: &str) {
        *self.active_reads.entry(sha.to_owned()).or_insert(0) += 1;
    }
    fn release_read(&mut self, sha: &str) {
        if let Some(count) = self.active_reads.get_mut(sha) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.active_reads.remove(sha);
            }
        }
    }
    fn scan_blobs(&mut self, dir: &Path) -> Result<(), StoreError> {
        if !dir.is_dir() {
            return Ok(());
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let ft = entry.file_type()?;
            if ft.is_dir() {
                self.scan_blobs(&path)?;
            } else if ft.is_file() && is_parquet(&path) {
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if !is_hex_sha256(stem) {
                    continue;
                }
                let sha = stem.to_ascii_lowercase();
                let meta = entry.metadata()?;
                // Defer full hash verification until first read hit; record size for eviction accounting.
                self.record(&sha, &path, &meta, false);
            }
        }
        Ok(())
    }
}

const MAX_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;

#[cfg(test)]
mod crypto_cold_cache_tests;
#[cfg(test)]
mod tests;

fn is_parquet(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "parquet")
}

fn is_hex_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn is_safe_relative_parquet(rel: &str) -> bool {
    !rel.is_empty()
        && !rel.contains('\0')
        && !rel.contains('\\')
        && is_parquet(Path::new(rel))
        && Path::new(rel)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

fn read_regular_file(path: &Path) -> Option<Vec<u8>> {
    fs::symlink_metadata(path)
        .ok()
        .filter(|m| m.is_file())
        .and_then(|_| fs::read(path).ok())
}

fn mismatch(path: &str) -> StoreError {
    StoreError::IntegrityMismatch {
        path: path.into(),
        detail: "unexpected SHA-256 or byte size".into(),
    }
}

struct CasReadLease {
    index: Arc<Mutex<Index>>,
    sha: String,
}

impl Drop for CasReadLease {
    fn drop(&mut self) {
        let mut idx = self.index.lock().unwrap_or_else(|e| e.into_inner());
        idx.release_read(&self.sha);
    }
}

pub struct CasMarketStore {
    root: PathBuf,
    prefix: &'static str,
    is_crypto: bool,
    limit: u64,
    master: String,
    token: String,
    index: Arc<Mutex<Index>>,
    flights: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    fatal: AtomicU16,
    verify_hashes: AtomicUsize,
}

impl std::fmt::Debug for CasMarketStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CasMarketStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

pub struct Batch<'a>(&'a CasMarketStore, u64);
impl Drop for Batch<'_> {
    fn drop(&mut self) {
        let mut idx = self.0.index.lock().unwrap();
        idx.batches.remove(&self.1);
        self.0.evict(&mut idx);
    }
}

impl CasMarketStore {
    pub fn new(
        root: PathBuf,
        limit: u64,
        master: String,
        token: String,
    ) -> Result<Self, StoreError> {
        Self::new_with_mode(root, limit, master, token, false)
    }
    pub fn new_crypto(
        root: PathBuf,
        limit: u64,
        master: String,
        token: String,
    ) -> Result<Self, StoreError> {
        Self::new_with_mode(root, limit, master, token, true)
    }
    fn new_with_mode(
        root: PathBuf,
        limit: u64,
        master: String,
        token: String,
        is_crypto: bool,
    ) -> Result<Self, StoreError> {
        fs::create_dir_all(&root)?;
        fs::create_dir_all(root.join(BLOBS_DIR))?;
        fs::create_dir_all(root.join(MANIFESTS_DIR))?;
        let mut index = Index::default();
        index.scan_blobs(&root.join(BLOBS_DIR))?;
        let store = Self {
            root,
            prefix: if is_crypto { "crypto/" } else { "" },
            is_crypto,
            limit,
            master,
            token,
            index: Arc::new(Mutex::new(index)),
            flights: Mutex::default(),
            fatal: AtomicU16::new(0),
            verify_hashes: AtomicUsize::new(0),
        };
        let _ = store.index.lock().unwrap().next();
        store.evict(&mut store.index.lock().unwrap());
        Ok(store)
    }

    #[cfg(test)]
    pub fn verify_hash_count(&self) -> usize {
        self.verify_hashes.load(Ordering::Acquire)
    }

    pub fn blob_path(&self, sha: &str) -> PathBuf {
        let lower = sha.to_ascii_lowercase();
        self.root
            .join(BLOBS_DIR)
            .join(&lower[..2])
            .join(format!("{lower}.parquet"))
    }

    fn manifest_cache_path(&self, id: &str) -> PathBuf {
        let lower = id.to_ascii_lowercase();
        self.root.join(MANIFESTS_DIR).join(format!("{lower}.json"))
    }

    pub fn pin(&self) -> Batch<'_> {
        let mut index = self.index.lock().unwrap();
        let tick = index.next();
        index.batches.insert(tick);
        Batch(self, tick)
    }

    pub fn used_disk_bytes(&self) -> u64 {
        self.index.lock().unwrap().bytes
    }

    fn evict(&self, index: &mut Index) {
        let active: BTreeSet<String> = self
            .flights
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, w)| w.strong_count() > 0)
            .map(|(k, _)| k.clone())
            .collect();
        let cutoff = index.batches.first().copied().unwrap_or(index.tick);
        while index.bytes > self.limit {
            let Some((sha, blob)) = index
                .blobs
                .iter()
                .filter(|(k, b)| {
                    b.last_used_tick < cutoff
                        && !active.contains(*k)
                        && index.active_reads.get(*k).copied().unwrap_or(0) == 0
                })
                .min_by_key(|(_, b)| b.last_used_tick)
            else {
                break;
            };
            if let Err(e) = fs::remove_file(&blob.path)
                && e.kind() != io::ErrorKind::NotFound
            {
                break;
            }
            let key = sha.clone();
            index.forget(&key);
        }
    }

    pub fn check_status(&self) -> Result<(), ProtoError> {
        match self.fatal.load(Ordering::Acquire) {
            426 => Err(ProtoError::UpgradeRequired {
                status: 426,
                body: "CAS server requires a matching build".into(),
            }),
            401 => Err(ProtoError::Unauthorized),
            _ => Ok(()),
        }
    }

    fn get(&self, resource: &str) -> Result<(impl Read + use<>, Option<u64>), StoreError> {
        let mut tcp = TcpStream::connect(&self.master)?;
        tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
        tcp.set_write_timeout(Some(Duration::from_secs(15)))?;
        write!(
            tcp,
            "GET /internal/v1/cas/{}{resource} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nX-QSuite-Build-Id: {QSUITE_BUILD_ID}\r\nConnection: close\r\n\r\n",
            self.prefix, self.master, self.token
        )?;
        let mut reader = BufReader::new(tcp);
        let mut header = Vec::new();
        let mut input = reader.by_ref().take(16384);
        while !header.ends_with(b"\r\n\r\n") {
            if input.read_until(b'\n', &mut header)? == 0 {
                return Err(io::Error::other("incomplete CAS headers").into());
            }
        }
        let header = String::from_utf8_lossy(&header);
        let status = header
            .split_whitespace()
            .nth(1)
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(0);
        if status != 200 {
            if matches!(status, 401 | 426) {
                self.fatal.store(status, Ordering::Release);
            }
            return Err(io::Error::other(format!("CAS HTTP {status}")).into());
        }
        let content_length = header
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.trim().parse::<u64>().ok());
        Ok((
            reader.take(content_length.unwrap_or(u64::MAX)),
            content_length,
        ))
    }

    fn fetch_manifest_bytes(&self, resource: &str) -> Result<Vec<u8>, StoreError> {
        let (stream, content_length) = self.get(resource)?;
        if content_length.is_some_and(|len| len > MAX_MANIFEST_BYTES) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CAS manifest exceeds size limit",
            )
            .into());
        }
        let mut fetched = Vec::new();
        stream
            .take(MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut fetched)?;
        if fetched.len() as u64 > MAX_MANIFEST_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "CAS manifest exceeds size limit",
            )
            .into());
        }
        if content_length.is_some_and(|len| fetched.len() as u64 != len) {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated CAS manifest response",
            )
            .into());
        }
        Ok(fetched)
    }

    fn write_manifest_cache(&self, id: &str, bytes: &[u8]) -> Result<(), StoreError> {
        let cached_path = self.manifest_cache_path(id);
        fs::create_dir_all(self.root.join(MANIFESTS_DIR))?;
        qsuite_storage::fs::atomic_write_bytes(&cached_path, bytes).map_err(io::Error::other)?;
        Ok(())
    }

    fn flight(&self, key: &str) -> Arc<Mutex<()>> {
        let mut flights = self.flights.lock().unwrap();
        flights.retain(|_, v| v.strong_count() > 0);
        if let Some(flight) = flights.get(key).and_then(Weak::upgrade) {
            flight
        } else {
            let lock = Arc::new(Mutex::new(()));
            flights.insert(key.to_owned(), Arc::downgrade(&lock));
            lock
        }
    }

    pub fn ensure_manifest(&self, expected: Option<&str>) -> Result<(String, Vec<u8>), StoreError> {
        let validate = |bytes: &[u8]| -> Result<(), StoreError> {
            if self.is_crypto {
                let manifest: CryptoManifest = serde_json::from_slice(bytes)?;
                manifest.validate_header()?;
            } else {
                let manifest: Manifest = serde_json::from_slice(bytes)?;
                manifest.validate_header()?;
            }
            Ok(())
        };
        if let Some(id) = expected {
            if !is_hex_sha256(id) {
                return Err(mismatch("manifest.json"));
            }
            let id_lower = id.to_ascii_lowercase();
            let matches = |bytes: &[u8]| format!("{:x}", Sha256::digest(bytes)) == id_lower;
            let valid_manifest = |bytes: &[u8]| matches(bytes) && validate(bytes).is_ok();
            let cached_path = self.manifest_cache_path(&id_lower);
            if let Some(cached) = read_regular_file(&cached_path)
                && valid_manifest(&cached)
            {
                return Ok((id_lower, cached));
            }
            let flight = self.flight(&format!("manifest:{id_lower}"));
            let _guard = flight.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = read_regular_file(&cached_path)
                && valid_manifest(&cached)
            {
                return Ok((id_lower, cached));
            }
            let fetched = self.fetch_manifest_bytes(&format!("manifests/{id_lower}"))?;
            if !matches(&fetched) {
                return Err(mismatch(&format!("manifests/{id_lower}.json")));
            }
            validate(&fetched)?;
            self.write_manifest_cache(&id_lower, &fetched)?;
            Ok((id_lower, fetched))
        } else {
            let fetched = self.fetch_manifest_bytes("manifest")?;
            validate(&fetched)?;
            let id = format!("{:x}", Sha256::digest(&fetched));
            self.write_manifest_cache(&id, &fetched)?;
            Ok((id, fetched))
        }
    }

    fn hash_file_matches(
        &self,
        file: &mut fs::File,
        expected_size: u64,
        expected_sha: &str,
    ) -> Result<bool, StoreError> {
        self.verify_hashes.fetch_add(1, Ordering::AcqRel);
        file.seek(SeekFrom::Start(0))?;
        let mut hash = Sha256::new();
        let mut count = 0u64;
        let mut buf = [0u8; 65536];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            count = count.saturating_add(n as u64);
            hash.update(&buf[..n]);
        }
        file.seek(SeekFrom::Start(0))?;
        Ok(count == expected_size && format!("{:x}", hash.finalize()) == expected_sha)
    }

    fn try_open_hit(
        &self,
        path: &Path,
        size: u64,
        sha: &str,
    ) -> Result<Option<(fs::File, CasReadLease)>, StoreError> {
        let mut file = match fs::File::open(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let mut idx = self.index.lock().unwrap();
                idx.forget(sha);
                return Ok(None);
            }
            other => other?,
        };
        let meta = file.metadata()?;
        let id = file_identity(&meta);
        let mtime = meta.modified().ok();
        let symlink_is_file = fs::symlink_metadata(path)
            .map(|sm| sm.is_file() && file_identity(&sm) == id)
            .unwrap_or(false);
        let cached = {
            let idx = self.index.lock().unwrap();
            idx.blobs.get(sha).is_some_and(|b| {
                b.path == path
                    && b.size == size
                    && b.verified_mtime.is_some()
                    && b.verified_mtime == mtime
                    && b.verified_id.is_some()
                    && b.verified_id == id
            })
        };
        if symlink_is_file
            && meta.is_file()
            && meta.len() == size
            && (cached || self.hash_file_matches(&mut file, size, sha)?)
        {
            let mut idx = self.index.lock().unwrap();
            idx.record(sha, path, &meta, true);
            idx.acquire_read(sha);
            let lease = CasReadLease {
                index: Arc::clone(&self.index),
                sha: sha.to_owned(),
            };
            return Ok(Some((file, lease)));
        }
        drop(file);
        let _ = fs::remove_file(path);
        let mut idx = self.index.lock().unwrap();
        idx.forget(sha);
        Ok(None)
    }

    fn ensure_verified_open(
        &self,
        root: &Path,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<(PathBuf, fs::File, CasReadLease), StoreError> {
        if root != self.root || !is_safe_relative_parquet(rel) || !is_hex_sha256(sha) {
            return Err(StoreError::InvariantViolation(
                "invalid CAS reference".into(),
            ));
        }
        let sha_lower = sha.to_ascii_lowercase();
        let path = self.blob_path(&sha_lower);
        let dir = path.parent().unwrap();
        fs::create_dir_all(dir)?;
        let flight = self.flight(&sha_lower);
        let _guard = flight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((file, lease)) = self.try_open_hit(&path, size, &sha_lower)? {
            return Ok((path, file, lease));
        }
        let (mut source, _) = self.get(&format!("blobs/{sha_lower}"))?;
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        let mut hash = Sha256::new();
        let mut count = 0u64;
        let mut buf = [0; 65536];
        loop {
            let n = source.read(&mut buf)?;
            if n == 0 {
                break;
            }
            count += n as u64;
            if count > size {
                return Err(mismatch(rel));
            }
            tmp.write_all(&buf[..n])?;
            hash.update(&buf[..n]);
        }
        if count != size || format!("{:x}", hash.finalize()) != sha_lower {
            return Err(mismatch(rel));
        }
        tmp.as_file().sync_all()?;
        let mut file = tmp.persist(&path).map_err(|e| e.error)?;
        file.seek(SeekFrom::Start(0))?;
        let meta = file.metadata()?;
        let mut idx = self.index.lock().unwrap();
        idx.record(&sha_lower, &path, &meta, true);
        idx.acquire_read(&sha_lower);
        let lease = CasReadLease {
            index: Arc::clone(&self.index),
            sha: sha_lower,
        };
        drop(_guard);
        self.evict(&mut idx);
        Ok((path, file, lease))
    }
}

impl MarketFileResolver for CasMarketStore {
    fn ensure_file(
        &self,
        root: &Path,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<PathBuf, StoreError> {
        let (path, _file, _lease) = self.ensure_verified_open(root, rel, size, sha)?;
        Ok(path)
    }

    fn resolve_file(
        &self,
        root: &Path,
        rel: &str,
        size: u64,
        sha: &str,
    ) -> Result<ResolvedMarketFile, StoreError> {
        let (path, file, lease) = self.ensure_verified_open(root, rel, size, sha)?;
        #[cfg(unix)]
        {
            Ok(ResolvedMarketFile::Verified {
                file,
                path,
                lease: Box::new(lease),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (file, lease);
            Ok(ResolvedMarketFile::Unverified(path))
        }
    }

    fn read_manifest_bytes(&self, root: &Path, manifest_id: &str) -> Result<Vec<u8>, StoreError> {
        if root != self.root {
            return Err(StoreError::InvariantViolation(
                "invalid CAS root for manifest read".into(),
            ));
        }
        self.ensure_manifest(Some(manifest_id))
            .map(|(_, bytes)| bytes)
    }

    fn read_current_manifest_bytes(&self, root: &Path) -> Result<(String, Vec<u8>), StoreError> {
        if root != self.root {
            return Err(StoreError::InvariantViolation(
                "invalid CAS root for manifest read".into(),
            ));
        }
        self.ensure_manifest(None)
    }
}
