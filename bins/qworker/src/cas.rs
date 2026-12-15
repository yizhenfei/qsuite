use qsuite_store::{Manifest, MarketFileResolver, StoreError, hash_and_size_file};
use qsuite_worker_proto::{ProtoError, QSUITE_BUILD_ID};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs,
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpStream,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock, RwLockReadGuard, Weak,
        atomic::{AtomicU16, Ordering},
    },
    time::{Duration, SystemTime},
};

struct CachedBlob {
    rel_path: PathBuf,
    size: u64,
    last_used_tick: u64,
    verified_mtime: Option<SystemTime>,
}
#[derive(Default)]
struct Index {
    blobs: HashMap<String, CachedBlob>,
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
            self.bytes -= old.size
        }
    }
    fn record(&mut self, sha: &str, path: &Path, meta: &fs::Metadata) {
        self.forget(sha);
        let tick = self.next();
        self.bytes += meta.len();
        self.blobs.insert(
            sha.into(),
            CachedBlob {
                rel_path: path.into(),
                size: meta.len(),
                last_used_tick: tick,
                verified_mtime: meta.modified().ok(),
            },
        );
    }
    fn scan(&mut self, dir: &Path, known: &HashMap<PathBuf, String>) -> Result<(), StoreError> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if entry.file_type()?.is_dir() {
                self.scan(&path, known)?
            } else if entry.file_type()?.is_file() && is_parquet(&path) {
                let meta = entry.metadata()?;
                if let Some(sha) = known.get(&path) {
                    self.record(sha, &path, &meta);
                    self.blobs.get_mut(sha).unwrap().verified_mtime = None;
                } else {
                    let (_, sha) = hash_and_size_file(&path)?;
                    self.record(&sha, &path, &meta);
                }
            }
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests;
fn is_parquet(path: &Path) -> bool {
    path.extension().is_some_and(|e| e == "parquet")
}
fn mismatch(path: &str) -> StoreError {
    StoreError::IntegrityMismatch {
        path: path.into(),
        detail: "unexpected SHA-256 or byte size".into(),
    }
}
pub struct CasMarketStore {
    root: PathBuf,
    limit: u64,
    master: String,
    token: String,
    index: Mutex<Index>,
    flights: Mutex<HashMap<String, Weak<Mutex<()>>>>,
    manifest: RwLock<()>,
    fatal: AtomicU16,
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
        fs::create_dir_all(&root)?;
        let mut index = Index::default();
        let mut known = HashMap::new();
        if let Ok(bytes) = fs::read(root.join("manifest.json"))
            && let Ok(manifest) = serde_json::from_slice::<Manifest>(&bytes)
            && manifest.validate_header().is_ok()
        {
            for (path, _, sha) in manifest.referenced_files() {
                known.insert(root.join(path), sha.to_owned());
            }
        }
        index.scan(&root, &known)?;
        let store = Self {
            root,
            limit,
            master,
            token,
            index: Mutex::new(index),
            flights: Mutex::default(),
            manifest: RwLock::default(),
            fatal: AtomicU16::new(0),
        };
        let _ = store.index.lock().unwrap().next();
        store.evict(&mut store.index.lock().unwrap());
        Ok(store)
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
        let cutoff = index.batches.first().copied().unwrap_or(index.tick);
        while index.bytes > self.limit {
            let Some((sha, blob)) = index
                .blobs
                .iter()
                .filter(|(_, b)| b.last_used_tick < cutoff)
                .min_by_key(|(_, b)| b.last_used_tick)
            else {
                break;
            };
            if let Err(e) = fs::remove_file(&blob.rel_path)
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
    fn get(&self, resource: &str) -> Result<impl Read + use<>, StoreError> {
        let mut tcp = TcpStream::connect(&self.master)?;
        tcp.set_read_timeout(Some(Duration::from_secs(60)))?;
        tcp.set_write_timeout(Some(Duration::from_secs(15)))?;
        write!(
            tcp,
            "GET /internal/v1/cas/{resource} HTTP/1.1\r\nHost: {}\r\nAuthorization: Bearer {}\r\nX-QSuite-Build-Id: {QSUITE_BUILD_ID}\r\nConnection: close\r\n\r\n",
            self.master, self.token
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
        let size = header
            .lines()
            .filter_map(|l| l.split_once(':'))
            .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, v)| v.trim().parse().ok())
            .unwrap_or(u64::MAX);
        Ok(reader.take(size))
    }
    pub fn sync_manifest(
        &self,
        expected: Option<&str>,
    ) -> Result<RwLockReadGuard<'_, ()>, StoreError> {
        let path = self.root.join("manifest.json");
        let matches =
            |bytes: &[u8]| expected.is_none_or(|id| format!("{:x}", Sha256::digest(bytes)) == id);
        let current = || {
            fs::read(&path).is_ok_and(|bytes| {
                matches(&bytes)
                    && serde_json::from_slice::<Manifest>(&bytes)
                        .is_ok_and(|m| m.validate_header().is_ok())
            })
        };
        loop {
            let read = self.manifest.read().unwrap();
            if current() {
                return Ok(read);
            }
            drop(read);
            let write = self.manifest.write().unwrap();
            if current() {
                continue;
            }

            let mut bytes = Vec::new();
            self.get("manifest")?
                .take(64 * 1024 * 1024)
                .read_to_end(&mut bytes)?;
            if !matches(&bytes) {
                return Err(mismatch("manifest.json"));
            }
            let manifest: Manifest = serde_json::from_slice(&bytes)?;
            manifest.validate_header()?;
            qsuite_storage::fs::atomic_write_bytes(&path, &bytes).map_err(io::Error::other)?;
            drop(write);
        }
    }
    fn hit(&self, path: &Path, size: u64, sha: &str) -> Result<bool, StoreError> {
        let mut idx = self.index.lock().unwrap();
        let meta = match fs::symlink_metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                idx.forget(sha);
                return Ok(false);
            }
            other => other?,
        };
        let cached = idx.blobs.get(sha).is_some_and(|b| {
            b.rel_path == path
                && b.size == size
                && b.verified_mtime.is_some()
                && b.verified_mtime == meta.modified().ok()
        });
        if meta.is_file() && meta.len() == size && (cached || hash_and_size_file(path)?.1 == sha) {
            idx.record(sha, path, &meta);
            return Ok(true);
        }
        fs::remove_file(path)?;
        idx.blobs.retain(|_, b| b.rel_path != path);
        idx.bytes = idx.blobs.values().map(|b| b.size).sum();
        Ok(false)
    }
}
impl MarketFileResolver for CasMarketStore {
    fn ensure_file(&self, root: &Path, rel: &str, size: u64, sha: &str) -> Result<(), StoreError> {
        let relative = Path::new(rel);
        if root != self.root
            || !is_parquet(relative)
            || !relative
                .components()
                .all(|c| matches!(c, Component::Normal(_)))
            || sha.len() != 64
            || !sha.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(StoreError::InvariantViolation(
                "invalid CAS reference".into(),
            ));
        }
        let path = root.join(relative);
        let dir = path.parent().unwrap();
        fs::create_dir_all(dir)?;
        if !dir.canonicalize()?.starts_with(root.canonicalize()?) {
            return Err(mismatch(rel));
        }
        let flight = {
            let mut flights = self.flights.lock().unwrap();
            flights.retain(|_, v| v.strong_count() > 0);
            if let Some(flight) = flights.get(sha).and_then(Weak::upgrade) {
                flight
            } else {
                let lock = Arc::new(Mutex::new(()));
                flights.insert(sha.into(), Arc::downgrade(&lock));
                lock
            }
        };
        let _guard = flight.lock().unwrap_or_else(|e| e.into_inner());
        if self.hit(&path, size, sha)? {
            return Ok(());
        }
        let mut source = self.get(&format!("blobs/{sha}"))?;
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
        if count != size || format!("{:x}", hash.finalize()) != sha {
            return Err(mismatch(rel));
        }
        tmp.as_file().sync_all()?;
        let file = tmp.persist(&path).map_err(|e| e.error)?;
        let mut idx = self.index.lock().unwrap();
        idx.record(sha, &path, &file.metadata()?);
        self.evict(&mut idx);
        Ok(())
    }
}
