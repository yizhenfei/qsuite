use crate::{ProtoError, WorkerTargetAbi};
use qsuite_plugin_loader::{
    DynamicStrategy, PluginLoadError, SharedPluginLibrary, VerifiedPluginFile,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap},
    fs::{self, OpenOptions},
    io::{self, Write},
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tempfile::NamedTempFile;

const PUBLISH_LOCK_NAME: &str = ".publish.lock";
const QUARANTINE_DIR_NAME: &str = ".quarantine";
const MIN_ESTIMATED_RESIDENT_BYTES: u64 = 1024 * 1024;
const ESTIMATED_RESIDENT_OVERHEAD_BYTES: u64 = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PluginCacheKey {
    pub target_abi: WorkerTargetAbi,
    pub plugin_sha256: String,
}

#[derive(Debug, Clone, Copy)]
pub struct PluginCacheLimits {
    pub max_handles: usize,
    pub max_resident_bytes: u64,
    pub max_disk_bytes: u64,
    pub stale_ttl: Duration,
    pub tmp_ttl: Duration,
}

impl Default for PluginCacheLimits {
    fn default() -> Self {
        Self {
            max_handles: 32,
            max_resident_bytes: 256 * 1024 * 1024,
            max_disk_bytes: 512 * 1024 * 1024,
            stale_ttl: Duration::from_secs(24 * 60 * 60),
            tmp_ttl: Duration::from_secs(60 * 60),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PluginCacheMetrics {
    pub hits: u64,
    pub misses: u64,
    pub loads: u64,
    pub singleflight_waits: u64,
    /// Logical cache evictions (distinct from OS unmap / `mapped_libraries`).
    pub evictions: u64,
    pub load_failures: u64,
    pub active_instances: usize,
    pub cached_handles: usize,
    pub estimated_resident_bytes: u64,
    pub disk_bytes: u64,
    /// Live `SharedPluginLibrary` allocations still retained by cache or running instances.
    pub mapped_libraries: usize,
}

#[derive(Clone, Debug)]
enum FlightFailure {
    AbiMismatch(String),
    CacheMiss(String),
    Invalid(String),
    Config(String),
    Storage(String),
}

impl FlightFailure {
    fn from_error(err: &ProtoError) -> Self {
        match err {
            ProtoError::AbiMismatch(msg) => Self::AbiMismatch(msg.clone()),
            ProtoError::PluginCacheMiss(msg) => Self::CacheMiss(msg.clone()),
            ProtoError::Invalid(msg) => Self::Invalid((*msg).to_owned()),
            ProtoError::Config(msg) => Self::Config(msg.clone()),
            other => Self::Storage(other.to_string()),
        }
    }

    fn into_error(self) -> ProtoError {
        match self {
            Self::AbiMismatch(msg) => ProtoError::AbiMismatch(msg),
            Self::CacheMiss(msg) => ProtoError::PluginCacheMiss(msg),
            Self::Invalid(msg) => ProtoError::Config(msg),
            Self::Config(msg) => ProtoError::Config(msg),
            Self::Storage(msg) => ProtoError::Storage(msg),
        }
    }
}

enum FlightState {
    Pending,
    Ready,
    Aborted,
    Failed(FlightFailure),
}

struct PluginFlight {
    state: Mutex<FlightState>,
    wake: Condvar,
}

impl PluginFlight {
    fn new() -> Self {
        Self {
            state: Mutex::new(FlightState::Pending),
            wake: Condvar::new(),
        }
    }

    fn finish(&self, next: FlightState) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        *s = next;
        self.wake.notify_all();
    }

    fn wait(&self, stop: &AtomicBool) -> Result<bool, ProtoError> {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            match &*s {
                FlightState::Ready => return Ok(true),
                FlightState::Aborted => return Ok(false),
                FlightState::Failed(err) => return Err(err.clone().into_error()),
                FlightState::Pending => {}
            }
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            s = self
                .wake
                .wait_timeout(s, Duration::from_millis(25))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }
}

struct CachedEntry {
    library: Arc<SharedPluginLibrary>,
    estimated_bytes: u64,
    active_instances: usize,
    last_used_tick: u64,
}

struct InflightEntry {
    flight: Arc<PluginFlight>,
}

#[derive(Default)]
struct CacheState {
    tick: u64,
    resident_bytes: u64,
    inflight_bytes: u64,
    active_instances_total: usize,
    entries: HashMap<PluginCacheKey, CachedEntry>,
    inflight: HashMap<PluginCacheKey, InflightEntry>,
    mapped: Vec<Weak<SharedPluginLibrary>>,
    hits: u64,
    misses: u64,
    loads: u64,
    singleflight_waits: u64,
    evictions: u64,
    load_failures: u64,
}

impl CacheState {
    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    fn prune_mapped(&mut self) -> usize {
        self.mapped.retain(|w| w.strong_count() > 0);
        self.mapped.len()
    }

    fn record_mapped(&mut self, lib: &Arc<SharedPluginLibrary>) {
        self.mapped.retain(|w| w.strong_count() > 0);
        self.mapped.push(Arc::downgrade(lib));
    }

    fn evict_lru_for(
        &mut self,
        limits: PluginCacheLimits,
        needed_bytes: u64,
        reserve_handle: bool,
    ) -> (Vec<Arc<SharedPluginLibrary>>, bool) {
        let mut evicted = Vec::new();
        let target_handles = limits.max_handles.max(1);
        let target_bytes = limits.max_resident_bytes.max(MIN_ESTIMATED_RESIDENT_BYTES);
        let extra_handle = usize::from(reserve_handle);
        loop {
            let handle_ok =
                self.entries.len() + self.inflight.len() + extra_handle <= target_handles;
            let bytes_ok = self
                .resident_bytes
                .saturating_add(self.inflight_bytes)
                .saturating_add(needed_bytes)
                <= target_bytes
                || (self.entries.is_empty() && self.inflight.is_empty());
            if handle_ok && bytes_ok {
                return (evicted, true);
            }
            let Some(oldest_key) = self
                .entries
                .iter()
                .filter(|(_, e)| e.active_instances == 0)
                .min_by_key(|(_, e)| e.last_used_tick)
                .map(|(k, _)| k.clone())
            else {
                return (evicted, false);
            };
            if let Some(removed) = self.entries.remove(&oldest_key) {
                self.resident_bytes = self.resident_bytes.saturating_sub(removed.estimated_bytes);
                self.evictions += 1;
                evicted.push(removed.library);
            }
        }
    }

    fn active_hashes(&self) -> BTreeSet<String> {
        self.entries
            .keys()
            .chain(self.inflight.keys())
            .map(|k| k.plugin_sha256.clone())
            .collect()
    }
}

pub struct StrategyPluginCache {
    root: PathBuf,
    _owned_dir: Option<tempfile::TempDir>,
    limits: PluginCacheLimits,
    state: Mutex<CacheState>,
    wake: Condvar,
}

pub struct LeasedStrategy {
    // Field drop order: `strategy` (instance.destroy + Arc<Library>) drops BEFORE `_lease`
    // releases active instance count and wakes waiters.
    strategy: DynamicStrategy,
    _lease: InstanceLease,
}

impl Deref for LeasedStrategy {
    type Target = DynamicStrategy;
    fn deref(&self) -> &Self::Target {
        &self.strategy
    }
}

impl DerefMut for LeasedStrategy {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.strategy
    }
}

struct InstanceLease {
    cache: Arc<StrategyPluginCache>,
    key: PluginCacheKey,
    _shared: Arc<SharedPluginLibrary>,
}

impl Drop for InstanceLease {
    fn drop(&mut self) {
        let mut s = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
        s.active_instances_total = s.active_instances_total.saturating_sub(1);
        if let Some(entry) = s.entries.get_mut(&self.key) {
            entry.active_instances = entry.active_instances.saturating_sub(1);
        }
        s.prune_mapped();
        drop(s);
        self.cache.wake.notify_all();
    }
}

struct LeaderGuard<'a> {
    cache: &'a StrategyPluginCache,
    key: PluginCacheKey,
    flight: Arc<PluginFlight>,
    estimated_bytes: u64,
    finished: bool,
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let mut s = self.cache.state.lock().unwrap_or_else(|e| e.into_inner());
        s.inflight.remove(&self.key);
        s.inflight_bytes = s.inflight_bytes.saturating_sub(self.estimated_bytes);
        drop(s);
        self.flight.finish(FlightState::Aborted);
        self.cache.wake.notify_all();
    }
}

fn estimated_resident_bytes(file_bytes: u64) -> u64 {
    file_bytes
        .saturating_mul(2)
        .saturating_add(ESTIMATED_RESIDENT_OVERHEAD_BYTES)
        .max(MIN_ESTIMATED_RESIDENT_BYTES)
}

fn normalize_sha256(raw: &str) -> Result<String, ProtoError> {
    let trimmed = raw.trim();
    if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(ProtoError::Invalid("invalid plugin SHA-256"));
    }
    Ok(trimmed.to_ascii_lowercase())
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    match fs::symlink_metadata(dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "plugin cache path must be a real directory: {}",
                        dir.display()
                    ),
                ));
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => fs::create_dir_all(dir)?,
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn open_publish_lock(abi_dir: &Path) -> io::Result<fs::File> {
    ensure_private_dir(abi_dir)?;
    let lock_path = abi_dir.join(PUBLISH_LOCK_NAME);
    match fs::symlink_metadata(&lock_path) {
        Ok(meta) if meta.file_type().is_symlink() || !meta.file_type().is_file() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "publish lock is not a regular file: {}",
                    lock_path.display()
                ),
            ));
        }
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let mut opts = OpenOptions::new();
    opts.create(true).truncate(false).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let file = opts.open(lock_path)?;
    file.lock()?;
    Ok(file)
}

fn map_plugin_load_error(err: PluginLoadError) -> ProtoError {
    match err {
        PluginLoadError::AbiMismatch { .. }
        | PluginLoadError::LayoutMismatch { .. }
        | PluginLoadError::LibraryLoad(_) => ProtoError::AbiMismatch(err.to_string()),
        other => ProtoError::Config(other.to_string()),
    }
}

fn quarantine_path(abi_dir: &Path, path: &Path) {
    let qdir = abi_dir.join(QUARANTINE_DIR_NAME);
    if ensure_private_dir(&qdir).is_err() {
        let _ = fs::remove_file(path);
        return;
    }
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("plugin");
    let dest = qdir.join(format!("{name}.corrupt.{nonce}"));
    if fs::rename(path, &dest).is_err() {
        let _ = fs::remove_file(path);
    }
}

fn publish_bytes_atomic(abi_dir: &Path, dest: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut tmp = NamedTempFile::new_in(abi_dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o700))?;
    }
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    tmp.persist(dest).map_err(|e| e.error)?;
    #[cfg(unix)]
    if let Ok(dir_file) = fs::File::open(abi_dir) {
        let _ = dir_file.sync_all();
    }
    Ok(())
}

fn dir_disk_bytes(root: &Path) -> u64 {
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in entries.flatten() {
        let Ok(ft) = entry.file_type() else {
            continue;
        };
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            total = total.saturating_add(dir_disk_bytes(&entry.path()));
        } else if ft.is_file() {
            total = total.saturating_add(entry.metadata().map_or(0, |m| m.len()));
        }
    }
    total
}

impl StrategyPluginCache {
    pub fn new(cache_dir: Option<PathBuf>, limits: PluginCacheLimits) -> Result<Self, ProtoError> {
        let (root, owned_dir) = match cache_dir {
            Some(dir) => {
                ensure_private_dir(&dir)?;
                (dir, None)
            }
            None => {
                let tmp = tempfile::Builder::new()
                    .prefix("qworker-plugins-")
                    .tempdir()?;
                let path = tmp.path().to_path_buf();
                ensure_private_dir(&path)?;
                (path, Some(tmp))
            }
        };
        let cache = Self {
            root,
            _owned_dir: owned_dir,
            limits,
            state: Mutex::new(CacheState::default()),
            wake: Condvar::new(),
        };
        cache.cleanup_expired();
        Ok(cache)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn wake_waiters(&self) {
        let flights: Vec<_> = {
            let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.inflight.values().map(|i| Arc::clone(&i.flight)).collect()
        };
        self.wake.notify_all();
        for f in flights {
            f.wake.notify_all();
        }
    }

    pub fn warm_plugin_hashes(&self) -> Vec<String> {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut items: Vec<_> = s
            .entries
            .iter()
            .filter(|(k, _)| k.target_abi == WorkerTargetAbi::current())
            .map(|(k, e)| (e.last_used_tick, k.plugin_sha256.clone()))
            .collect();
        items.sort_unstable_by_key(|a| std::cmp::Reverse(a.0));
        items.into_iter().map(|(_, h)| h).take(64).collect()
    }

    pub fn metrics(&self) -> PluginCacheMetrics {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mapped_libraries = s.prune_mapped();
        let disk_bytes = dir_disk_bytes(&self.root);
        PluginCacheMetrics {
            hits: s.hits,
            misses: s.misses,
            loads: s.loads,
            singleflight_waits: s.singleflight_waits,
            evictions: s.evictions,
            load_failures: s.load_failures,
            active_instances: s.active_instances_total,
            cached_handles: s.entries.len(),
            estimated_resident_bytes: s.resident_bytes,
            disk_bytes,
            mapped_libraries,
        }
    }

    pub fn acquire_strategy(
        self: &Arc<Self>,
        target_abi: &WorkerTargetAbi,
        plugin_sha256: &str,
        plugin_bytes: Option<&[u8]>,
        stop: &AtomicBool,
    ) -> Result<LeasedStrategy, ProtoError> {
        let current_abi = WorkerTargetAbi::current();
        if *target_abi != current_abi {
            return Err(ProtoError::AbiMismatch(format!(
                "strategy plugin targets {target_abi} but worker runs {current_abi}"
            )));
        }
        let sha256 = normalize_sha256(plugin_sha256)?;
        // Always verify incoming bytes BEFORE consulting the hot cache so corrupted
        // attachments can never bypass integrity checks via a warm handle hit.
        if let Some(bytes) = plugin_bytes
            && (bytes.is_empty() || sha256_hex(bytes) != sha256)
        {
            return Err(ProtoError::Invalid("plugin SHA-256 mismatch"));
        }
        let key = PluginCacheKey {
            target_abi: current_abi,
            plugin_sha256: sha256.clone(),
        };
        let ext = key
            .target_abi
            .dll_extension()
            .map_err(ProtoError::AbiMismatch)?;
        let needed_bytes = plugin_bytes.map_or(MIN_ESTIMATED_RESIDENT_BYTES, |b| {
            estimated_resident_bytes(b.len() as u64)
        });

        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let (flight_to_wait, leader_flight, evicted_before_load) = {
                let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if s.entries.contains_key(&key) {
                    let tick = s.next_tick();
                    s.active_instances_total += 1;
                    s.hits += 1;
                    let shared = {
                        let entry = s.entries.get_mut(&key).expect("checked contains_key");
                        entry.last_used_tick = tick;
                        entry.active_instances += 1;
                        Arc::clone(&entry.library)
                    };
                    drop(s);
                    let lease = InstanceLease {
                        cache: Arc::clone(self),
                        key,
                        _shared: Arc::clone(&shared),
                    };
                    let strategy = shared.instantiate().map_err(map_plugin_load_error)?;
                    return Ok(LeasedStrategy {
                        strategy,
                        _lease: lease,
                    });
                }
                if let Some(flight) = s.inflight.get(&key).map(|i| Arc::clone(&i.flight)) {
                    s.singleflight_waits += 1;
                    (Some(flight), None, Vec::new())
                } else {
                    let (evicted, ok) = s.evict_lru_for(self.limits, needed_bytes, true);
                    if !ok {
                        let _ = self
                            .wake
                            .wait_timeout(s, Duration::from_millis(25))
                            .unwrap_or_else(|e| e.into_inner());
                        drop(evicted);
                        continue;
                    }
                    let flight = Arc::new(PluginFlight::new());
                    s.misses += 1;
                    s.inflight_bytes = s.inflight_bytes.saturating_add(needed_bytes);
                    s.inflight.insert(
                        key.clone(),
                        InflightEntry {
                            flight: Arc::clone(&flight),
                        },
                    );
                    (None, Some(flight), evicted)
                }
            };
            drop(evicted_before_load);

            if let Some(flight) = flight_to_wait {
                if flight.wait(stop)? {
                    continue;
                }
                continue;
            }

            let flight = leader_flight.expect("leader flight created");
            let mut guard = LeaderGuard {
                cache: self,
                key: key.clone(),
                flight: Arc::clone(&flight),
                estimated_bytes: needed_bytes,
                finished: false,
            };

            let load_result = self.load_from_disk_or_publish(&key, ext, &sha256, plugin_bytes);
            match load_result {
                Ok(shared) => {
                    let actual_bytes = estimated_resident_bytes(shared.file_bytes());
                    let evicted_after = {
                        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        s.inflight.remove(&key);
                        s.inflight_bytes = s.inflight_bytes.saturating_sub(needed_bytes);
                        let (evicted, _) = s.evict_lru_for(self.limits, actual_bytes, false);
                        let tick = s.next_tick();
                        s.loads += 1;
                        s.resident_bytes = s.resident_bytes.saturating_add(actual_bytes);
                        s.active_instances_total += 1;
                        s.record_mapped(&shared);
                        s.entries.insert(
                            key.clone(),
                            CachedEntry {
                                library: Arc::clone(&shared),
                                estimated_bytes: actual_bytes,
                                active_instances: 1,
                                last_used_tick: tick,
                            },
                        );
                        evicted
                    };
                    guard.finished = true;
                    flight.finish(FlightState::Ready);
                    self.wake.notify_all();
                    drop(evicted_after);

                    let lease = InstanceLease {
                        cache: Arc::clone(self),
                        key,
                        _shared: Arc::clone(&shared),
                    };
                    let strategy = shared.instantiate().map_err(map_plugin_load_error)?;
                    return Ok(LeasedStrategy {
                        strategy,
                        _lease: lease,
                    });
                }
                Err(err) => {
                    let failure = FlightFailure::from_error(&err);
                    {
                        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        s.inflight.remove(&key);
                        s.inflight_bytes = s.inflight_bytes.saturating_sub(needed_bytes);
                        s.load_failures += 1;
                    }
                    guard.finished = true;
                    flight.finish(FlightState::Failed(failure));
                    self.wake.notify_all();
                    return Err(err);
                }
            }
        }
    }

    fn load_from_disk_or_publish(
        &self,
        key: &PluginCacheKey,
        ext: &str,
        sha256: &str,
        plugin_bytes: Option<&[u8]>,
    ) -> Result<Arc<SharedPluginLibrary>, ProtoError> {
        let abi_dir = self.root.join(&key.target_abi.strategy_abi_key);
        ensure_private_dir(&abi_dir)?;
        let path = abi_dir.join(format!("{sha256}.{ext}"));

        // Fast check without publish lock if file is already present and valid.
        match VerifiedPluginFile::open_and_verify(&path, Some(sha256)) {
            Ok(verified) => {
                return SharedPluginLibrary::load_verified(verified).map_err(map_plugin_load_error);
            }
            Err(PluginLoadError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(_) => {
                // Corrupt, symlink, or mismatched file: coordinate quarantine under lock below.
            }
        }

        let verified = {
            let _lock = open_publish_lock(&abi_dir)?;
            match VerifiedPluginFile::open_and_verify(&path, Some(sha256)) {
                Ok(v) => v,
                Err(PluginLoadError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
                    let Some(bytes) = plugin_bytes else {
                        return Err(ProtoError::PluginCacheMiss(sha256.to_owned()));
                    };
                    publish_bytes_atomic(&abi_dir, &path, bytes)?;
                    VerifiedPluginFile::open_and_verify(&path, Some(sha256))
                        .map_err(map_plugin_load_error)?
                }
                Err(_) => {
                    quarantine_path(&abi_dir, &path);
                    let Some(bytes) = plugin_bytes else {
                        return Err(ProtoError::PluginCacheMiss(sha256.to_owned()));
                    };
                    publish_bytes_atomic(&abi_dir, &path, bytes)?;
                    VerifiedPluginFile::open_and_verify(&path, Some(sha256))
                        .map_err(map_plugin_load_error)?
                }
            }
        };

        let shared = SharedPluginLibrary::load_verified(verified).map_err(map_plugin_load_error)?;
        self.enforce_disk_budget(&abi_dir, sha256);
        Ok(shared)
    }

    fn enforce_disk_budget(&self, abi_dir: &Path, keep_sha: &str) {
        if self.limits.max_disk_bytes == 0 {
            return;
        }
        let Ok(_lock) = open_publish_lock(abi_dir) else {
            return;
        };
        let mut active = {
            let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.active_hashes()
        };
        active.insert(keep_sha.to_owned());

        let mut total = dir_disk_bytes(&self.root);
        if total <= self.limits.max_disk_bytes {
            return;
        }
        let Ok(entries) = fs::read_dir(abi_dir) else {
            return;
        };
        let mut candidates = Vec::new();
        for entry in entries.flatten() {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() || !ft.is_file() {
                continue;
            }
            let path = entry.path();
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if stem == ".publish"
                || entry.file_name().as_encoded_bytes().starts_with(b".")
                || active.contains(&stem.to_ascii_lowercase())
            {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let modified = meta.modified().unwrap_or(UNIX_EPOCH);
            candidates.push((modified, meta.len(), path));
        }
        candidates.sort_by_key(|(m, _, _)| *m);
        for (_, size, path) in candidates {
            if total <= self.limits.max_disk_bytes {
                break;
            }
            if fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(size);
            }
        }
    }

    pub fn cleanup_expired(&self) {
        let active = {
            let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            s.active_hashes()
        };
        let Ok(abi_dirs) = fs::read_dir(&self.root) else {
            return;
        };
        for abi_entry in abi_dirs.flatten() {
            let Ok(ft) = abi_entry.file_type() else {
                continue;
            };
            if ft.is_symlink() || !ft.is_dir() {
                continue;
            }
            let abi_dir = abi_entry.path();
            let Ok(_lock) = open_publish_lock(&abi_dir) else {
                continue;
            };
            let Ok(entries) = fs::read_dir(&abi_dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name_bytes = name.as_encoded_bytes();
                if name_bytes == PUBLISH_LOCK_NAME.as_bytes() {
                    continue;
                }
                let Ok(eft) = entry.file_type() else {
                    continue;
                };
                if eft.is_symlink() {
                    continue;
                }
                let path = entry.path();
                if eft.is_dir() && name_bytes == QUARANTINE_DIR_NAME.as_bytes() {
                    if let Ok(qentries) = fs::read_dir(&path) {
                        for q in qentries.flatten() {
                            if let Ok(qft) = q.file_type()
                                && !qft.is_symlink()
                                && qft.is_file()
                                && q.metadata()
                                    .and_then(|m| m.modified())
                                    .ok()
                                    .and_then(|m| m.elapsed().ok())
                                    .is_some_and(|age| age >= self.limits.tmp_ttl)
                            {
                                let _ = fs::remove_file(q.path());
                            }
                        }
                    }
                    continue;
                }
                if !eft.is_file() {
                    continue;
                }
                let age = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|m| m.elapsed().ok())
                    .unwrap_or_default();
                if name_bytes.starts_with(b".tmp") {
                    if age >= self.limits.tmp_ttl {
                        let _ = fs::remove_file(&path);
                    }
                    continue;
                }
                let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                    continue;
                };
                if stem.len() == 64
                    && stem.bytes().all(|b| b.is_ascii_hexdigit())
                    && !active.contains(&stem.to_ascii_lowercase())
                    && age >= self.limits.stale_ttl
                {
                    let _ = fs::remove_file(&path);
                }
            }
        }
    }
}
