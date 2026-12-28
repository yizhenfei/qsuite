use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::Utc;
use qsuite_core::{
    BarInterval, BarTime, CryptoFundingRate, CryptoInstrument, CryptoKline, CryptoMarkIndexKline,
    CryptoOiMetrics, MarketDomain,
};
use qsuite_storage::fs::{sync_dir_for_path, sync_file_for_path};

use crate::crypto::codec::{
    read_crypto_funding_rates_file, read_crypto_instruments_file, read_crypto_klines_file,
    read_crypto_mark_index_file, read_crypto_oi_metrics_file, write_crypto_funding_rates_parquet,
    write_crypto_instruments_parquet, write_crypto_klines_parquet, write_crypto_mark_index_parquet,
    write_crypto_oi_metrics_parquet,
};
use crate::crypto::manifest::{CRYPTO_SCHEMA_VERSION, CryptoManifest, CryptoManifestTables};
use crate::error::StoreError;
use crate::manifest::{
    HASH_PREFIX_LEN, PartitionedTableManifest, TableEntry, YearPartition, hash_and_size_file,
    manifest_id_of_bytes, normalize_manifest_id,
};
use crate::market_gc::{archive_previous_manifest_at, optional_metadata};
use crate::store::{
    DATA_DIR, LOCK_FILE, LOGS_DIR, MANIFEST_FILE, MarketFileResolver, OpenedMarketFile, RAW_DIR,
    ResolvedMarketFile, STAGING_DIR, open_verified_market_file, validate_relative_parquet_path,
    verify_open_file_integrity, verify_path_integrity, write_manifest_atomic,
};

const HISTORY_DIR: &str = "manifest.history";

static CRYPTO_RUN_SEQ: AtomicU64 = AtomicU64::new(0);

/// Input payload for publishing an immutable crypto market snapshot.
#[derive(Debug, Default)]
pub struct CryptoSnapshotInput {
    pub symbols: Vec<String>,
    pub cutoff_time_ms: i64,
    pub instruments: Vec<CryptoInstrument>,
    pub funding_rates: Vec<CryptoFundingRate>,
    pub klines: BTreeMap<BarInterval, BTreeMap<i32, Vec<CryptoKline>>>,
    pub mark_index: BTreeMap<BarInterval, BTreeMap<i32, Vec<CryptoMarkIndexKline>>>,
    pub oi_metrics: BTreeMap<BarInterval, BTreeMap<i32, Vec<CryptoOiMetrics>>>,
}

fn parse_crypto_manifest(bytes: &[u8]) -> Result<CryptoManifest, StoreError> {
    let manifest: CryptoManifest = serde_json::from_slice(bytes)?;
    manifest.validate_header()?;
    Ok(manifest)
}

fn resolve_local_crypto_manifest_bytes(
    root: &Path,
    manifest_id: &str,
) -> Result<(String, Vec<u8>), StoreError> {
    let norm = normalize_manifest_id(manifest_id)?;
    let current = root.join(MANIFEST_FILE);
    if let Some(meta) = optional_metadata(&current)? {
        if !meta.is_file() {
            return Err(StoreError::InvariantViolation(format!(
                "crypto manifest must be a regular file: {}",
                current.display()
            )));
        }
        let bytes = fs::read(&current)?;
        if manifest_id_of_bytes(&bytes) == norm {
            parse_crypto_manifest(&bytes)?;
            return Ok((norm, bytes));
        }
    }
    let history = root.join(HISTORY_DIR);
    let direct = history.join(format!("{norm}.json"));
    if let Some(meta) = optional_metadata(&direct)? {
        if !meta.is_file() {
            return Err(StoreError::IntegrityMismatch {
                path: format!("{HISTORY_DIR}/{norm}.json"),
                detail: "manifest history entry must be a regular file".into(),
            });
        }
        let bytes = fs::read(&direct)?;
        if manifest_id_of_bytes(&bytes) != norm {
            return Err(StoreError::IntegrityMismatch {
                path: format!("{HISTORY_DIR}/{norm}.json"),
                detail: "manifest digest mismatch".into(),
            });
        }
        parse_crypto_manifest(&bytes)?;
        return Ok((norm, bytes));
    }
    Err(StoreError::ManifestNotFound(direct))
}

/// Handle to `<market_dir>/crypto`, supporting local reads/publishes and optional CAS resolution.
#[derive(Debug, Clone)]
pub struct CryptoDataStore {
    root: PathBuf,
    resolver: Option<Arc<dyn MarketFileResolver>>,
    pinned_manifest: Option<Arc<(String, CryptoManifest)>>,
}

impl CryptoDataStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            resolver: None,
            pinned_manifest: None,
        }
    }

    pub fn with_resolver(root: impl Into<PathBuf>, resolver: Arc<dyn MarketFileResolver>) -> Self {
        Self {
            root: root.into(),
            resolver: Some(resolver),
            pinned_manifest: None,
        }
    }

    /// Returns the pinned manifest ID if this handle is an immutable snapshot view.
    pub fn pinned_manifest_id(&self) -> Option<&str> {
        self.pinned_manifest.as_ref().map(|p| p.0.as_str())
    }

    /// Resolves and verifies the raw JSON bytes of a specific immutable crypto manifest by ID.
    pub fn resolve_manifest_bytes(&self, manifest_id: &str) -> Result<Vec<u8>, StoreError> {
        let norm = normalize_manifest_id(manifest_id)?;
        if let Some(resolver) = &self.resolver {
            let bytes = resolver.read_manifest_bytes(&self.root, &norm)?;
            if manifest_id_of_bytes(&bytes) != norm {
                return Err(StoreError::IntegrityMismatch {
                    path: format!("manifests/{norm}.json"),
                    detail: "manifest digest mismatch".into(),
                });
            }
            parse_crypto_manifest(&bytes)?;
            return Ok(bytes);
        }
        resolve_local_crypto_manifest_bytes(&self.root, &norm).map(|(_, bytes)| bytes)
    }

    fn read_current_manifest_bytes(&self) -> Result<(String, Vec<u8>), StoreError> {
        if let Some(resolver) = &self.resolver {
            let (id, bytes) = resolver.read_current_manifest_bytes(&self.root)?;
            let norm = normalize_manifest_id(&id)?;
            if manifest_id_of_bytes(&bytes) != norm {
                return Err(StoreError::IntegrityMismatch {
                    path: MANIFEST_FILE.to_owned(),
                    detail: "current manifest digest mismatch".into(),
                });
            }
            return Ok((norm, bytes));
        }
        let path = self.manifest_path();
        match optional_metadata(&path)? {
            Some(meta) if meta.is_file() => {
                let bytes = fs::read(&path)?;
                Ok((manifest_id_of_bytes(&bytes), bytes))
            }
            Some(_) => Err(StoreError::InvariantViolation(format!(
                "crypto manifest must be a regular file: {}",
                path.display()
            ))),
            None => Err(StoreError::ManifestNotFound(path)),
        }
    }

    /// Opens an immutable read-only `CryptoDataStore` view pinned to `manifest_id` (or the current snapshot if `None`).
    pub fn open_snapshot(
        &self,
        manifest_id: Option<&str>,
    ) -> Result<(String, CryptoDataStore), StoreError> {
        if let Some(id) = manifest_id {
            let norm = normalize_manifest_id(id)?;
            if let Some(pinned) = &self.pinned_manifest
                && pinned.0 == norm
            {
                return Ok((norm, self.clone()));
            }
            let bytes = self.resolve_manifest_bytes(&norm)?;
            let manifest = parse_crypto_manifest(&bytes)?;
            return Ok((
                norm.clone(),
                Self {
                    root: self.root.clone(),
                    resolver: self.resolver.clone(),
                    pinned_manifest: Some(Arc::new((norm, manifest))),
                },
            ));
        }
        if let Some(pinned) = &self.pinned_manifest {
            return Ok((pinned.0.clone(), self.clone()));
        }
        let (id, bytes) = self.read_current_manifest_bytes()?;
        let manifest = parse_crypto_manifest(&bytes)?;
        Ok((
            id.clone(),
            Self {
                root: self.root.clone(),
                resolver: self.resolver.clone(),
                pinned_manifest: Some(Arc::new((id, manifest))),
            },
        ))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn manifest_path(&self) -> PathBuf {
        self.root.join(MANIFEST_FILE)
    }

    pub fn raw_dir(&self) -> PathBuf {
        self.root.join(RAW_DIR)
    }

    pub fn logs_dir(&self) -> PathBuf {
        self.root.join(LOGS_DIR)
    }

    pub fn data_dir(&self) -> PathBuf {
        self.root.join(DATA_DIR)
    }

    pub fn lock_path(&self) -> PathBuf {
        self.root.join(LOCK_FILE)
    }

    pub fn ensure_layout(&self) -> Result<(), StoreError> {
        fs::create_dir_all(self.data_dir())?;
        fs::create_dir_all(self.raw_dir())?;
        fs::create_dir_all(self.logs_dir())?;
        fs::create_dir_all(self.root.join("patches"))?;
        Ok(())
    }

    pub fn exists(&self) -> bool {
        self.pinned_manifest.is_some() || self.manifest_path().is_file()
    }

    pub fn read_manifest(&self) -> Result<CryptoManifest, StoreError> {
        if let Some(pinned) = &self.pinned_manifest {
            return Ok(pinned.1.clone());
        }
        let (_, bytes) = self.read_current_manifest_bytes()?;
        parse_crypto_manifest(&bytes)
    }

    /// Fully check one manifest reference. The returned path holds no cache lease.
    /// Table readers acquire their own handle and lease for decoding.
    pub fn resolve_file(
        &self,
        rel_path: &str,
        size: u64,
        sha256: &str,
    ) -> Result<PathBuf, StoreError> {
        validate_relative_parquet_path(rel_path)?;
        let norm_sha = normalize_manifest_id(sha256)?;
        let resolved = if let Some(resolver) = &self.resolver {
            resolver.resolve_file(&self.root, rel_path, size, &norm_sha)?
        } else {
            ResolvedMarketFile::Unverified(self.root.join(rel_path))
        };
        match resolved {
            ResolvedMarketFile::Verified {
                mut file,
                path,
                lease: _lease,
            } => {
                // Explicit verification rehashes even warm hits. Keep the lease through EOF.
                file.rewind()?;
                verify_open_file_integrity(file, rel_path, size, &norm_sha, || Ok(()))?;
                Ok(path)
            }
            ResolvedMarketFile::Unverified(path) => {
                verify_path_integrity(&path, rel_path, size, &norm_sha)?;
                Ok(path)
            }
        }
    }

    pub(crate) fn open_verified_file(
        &self,
        rel_path: &str,
        size: u64,
        sha256: &str,
    ) -> Result<OpenedMarketFile, StoreError> {
        validate_relative_parquet_path(rel_path)?;
        let norm_sha = normalize_manifest_id(sha256)?;
        open_verified_market_file(
            &self.root,
            self.resolver.as_ref(),
            rel_path,
            size,
            &norm_sha,
        )
    }

    pub fn read_instruments(
        &self,
        manifest: &CryptoManifest,
    ) -> Result<Vec<CryptoInstrument>, StoreError> {
        let entry =
            manifest.tables.crypto_instrument.as_ref().ok_or_else(|| {
                StoreError::InvariantViolation("crypto_instrument missing".into())
            })?;
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_crypto_instruments_file(opened.file)
    }

    pub fn read_funding_rates(
        &self,
        manifest: &CryptoManifest,
    ) -> Result<Vec<CryptoFundingRate>, StoreError> {
        let Some(entry) = manifest.tables.crypto_funding_rate.as_ref() else {
            return Ok(Vec::new());
        };
        let opened = self.open_verified_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_crypto_funding_rates_file(opened.file)
    }

    pub fn read_klines(
        &self,
        manifest: &CryptoManifest,
        interval: BarInterval,
        year_range: Option<(i32, i32)>,
    ) -> Result<Vec<CryptoKline>, StoreError> {
        let Some(table) = manifest.tables.crypto_kline.get(interval.as_str()) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for p in &table.partitions {
            if let Some((y0, y1)) = year_range
                && (p.year < y0 || p.year > y1)
            {
                continue;
            }
            let opened = self.open_verified_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_klines_file(opened.file)?);
        }
        out.sort_by_key(|r| (r.instrument_id, r.open_time_ms));
        Ok(out)
    }

    pub fn read_mark_index(
        &self,
        manifest: &CryptoManifest,
        interval: BarInterval,
        year_range: Option<(i32, i32)>,
    ) -> Result<Vec<CryptoMarkIndexKline>, StoreError> {
        let Some(table) = manifest.tables.crypto_mark_index.get(interval.as_str()) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for p in &table.partitions {
            if let Some((y0, y1)) = year_range
                && (p.year < y0 || p.year > y1)
            {
                continue;
            }
            let opened = self.open_verified_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_mark_index_file(opened.file)?);
        }
        out.sort_by_key(|r| (r.instrument_id, r.open_time_ms));
        Ok(out)
    }

    pub fn read_oi_metrics(
        &self,
        manifest: &CryptoManifest,
        interval: BarInterval,
        year_range: Option<(i32, i32)>,
    ) -> Result<Vec<CryptoOiMetrics>, StoreError> {
        let Some(table) = manifest.tables.crypto_oi_metrics.get(interval.as_str()) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for p in &table.partitions {
            if let Some((y0, y1)) = year_range
                && (p.year < y0 || p.year > y1)
            {
                continue;
            }
            let opened = self.open_verified_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_oi_metrics_file(opened.file)?);
        }
        out.sort_by_key(|r| (r.instrument_id, r.sample_time_ms));
        Ok(out)
    }

    pub fn acquire_write_lock(&self) -> Result<CryptoWriteLock, StoreError> {
        fs::create_dir_all(&self.root)?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(self.lock_path())?;
        match file.try_lock() {
            Ok(()) => Ok(CryptoWriteLock(file)),
            Err(TryLockError::WouldBlock) => Err(StoreError::LockBusy(self.lock_path())),
            Err(TryLockError::Error(e)) => Err(StoreError::Io(e)),
        }
    }

    pub fn with_read_lock<T>(
        &self,
        f: impl FnOnce() -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let lock_path = self.lock_path();
        if !lock_path.exists() {
            return f();
        }
        let file = OpenOptions::new().read(true).open(&lock_path)?;
        file.lock_shared()?;
        let out = f();
        let _ = file.unlock();
        out
    }

    /// Publishes a complete immutable crypto snapshot atomically under `.lock`.
    pub fn publish_snapshot(
        &self,
        input: &CryptoSnapshotInput,
    ) -> Result<CryptoManifest, StoreError> {
        if self.pinned_manifest.is_some() {
            return Err(StoreError::InvariantViolation(
                "cannot publish on a pinned read-only crypto snapshot view".into(),
            ));
        }
        self.ensure_layout()?;
        let _lock = self.acquire_write_lock()?;
        let session = CryptoPublishSession::begin(self)?;
        let mut tables = CryptoManifestTables::default();

        // crypto_instrument
        let inst_entry =
            session.stage_single("crypto_instrument", input.instruments.len() as u64, |p| {
                write_crypto_instruments_parquet(p, &input.instruments)
            })?;
        tables.crypto_instrument = Some(inst_entry);

        // crypto_funding_rate
        if !input.funding_rates.is_empty() {
            let fund_entry = session.stage_single(
                "crypto_funding_rate",
                input.funding_rates.len() as u64,
                |p| write_crypto_funding_rates_parquet(p, &input.funding_rates),
            )?;
            tables.crypto_funding_rate = Some(fund_entry);
        }

        // crypto_kline
        for (&interval, by_year) in &input.klines {
            let mut partitions = Vec::new();
            let mut total = 0_u64;
            for (&year, rows) in by_year {
                if rows.is_empty() {
                    continue;
                }
                let p = session.stage_partition(
                    &format!("crypto_kline/{}", interval.as_str()),
                    year,
                    rows.len() as u64,
                    |path| write_crypto_klines_parquet(path, rows),
                )?;
                total += p.row_count;
                partitions.push(p);
            }
            if !partitions.is_empty() {
                tables.crypto_kline.insert(
                    interval.as_str().to_owned(),
                    PartitionedTableManifest {
                        row_count: total,
                        partitions,
                        latest_trade_date: None,
                    },
                );
            }
        }

        // crypto_mark_index
        for (&interval, by_year) in &input.mark_index {
            let mut partitions = Vec::new();
            let mut total = 0_u64;
            for (&year, rows) in by_year {
                if rows.is_empty() {
                    continue;
                }
                let p = session.stage_partition(
                    &format!("crypto_mark_index/{}", interval.as_str()),
                    year,
                    rows.len() as u64,
                    |path| write_crypto_mark_index_parquet(path, rows),
                )?;
                total += p.row_count;
                partitions.push(p);
            }
            if !partitions.is_empty() {
                tables.crypto_mark_index.insert(
                    interval.as_str().to_owned(),
                    PartitionedTableManifest {
                        row_count: total,
                        partitions,
                        latest_trade_date: None,
                    },
                );
            }
        }

        // crypto_oi_metrics
        for (&interval, by_year) in &input.oi_metrics {
            let mut partitions = Vec::new();
            let mut total = 0_u64;
            for (&year, rows) in by_year {
                if rows.is_empty() {
                    continue;
                }
                let p = session.stage_partition(
                    &format!("crypto_oi_metrics/{}", interval.as_str()),
                    year,
                    rows.len() as u64,
                    |path| write_crypto_oi_metrics_parquet(path, rows),
                )?;
                total += p.row_count;
                partitions.push(p);
            }
            if !partitions.is_empty() {
                tables.crypto_oi_metrics.insert(
                    interval.as_str().to_owned(),
                    PartitionedTableManifest {
                        row_count: total,
                        partitions,
                        latest_trade_date: None,
                    },
                );
            }
        }

        let mut intervals: Vec<String> = tables.crypto_kline.keys().cloned().collect();
        intervals.sort_by_key(|s| {
            s.parse::<BarInterval>()
                .map(BarInterval::millis)
                .unwrap_or(i64::MAX)
        });

        let manifest = CryptoManifest {
            schema_version: CRYPTO_SCHEMA_VERSION,
            market: MarketDomain::Crypto.as_str().to_owned(),
            generated_at: Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            cutoff_time_ms: input.cutoff_time_ms,
            cutoff_time_utc: BarTime::from_millis(input.cutoff_time_ms).format_utc_iso(),
            intervals,
            symbols: input.symbols.clone(),
            tables,
        };
        manifest.validate_header()?;
        session.commit(&manifest)?;
        Ok(manifest)
    }
}

pub struct CryptoWriteLock(File);

impl Drop for CryptoWriteLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub struct CryptoPublishSession<'a> {
    store: &'a CryptoDataStore,
    staging_dir: PathBuf,
    committed: bool,
}

impl<'a> CryptoPublishSession<'a> {
    fn begin(store: &'a CryptoDataStore) -> Result<Self, StoreError> {
        let seq = CRYPTO_RUN_SEQ.fetch_add(1, Ordering::Relaxed);
        let run_id = format!(
            "{}-{}-{seq}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0),
            std::process::id()
        );
        let staging_dir = store.root.join(STAGING_DIR).join(run_id);
        fs::create_dir_all(&staging_dir)?;
        Ok(Self {
            store,
            staging_dir,
            committed: false,
        })
    }

    fn stage_single(
        &self,
        stem: &str,
        row_count: u64,
        write: impl FnOnce(&Path) -> Result<(), StoreError>,
    ) -> Result<TableEntry, StoreError> {
        let tmp = self.staging_dir.join(format!("{stem}.parquet"));
        write(&tmp)?;
        let f = File::open(&tmp)?;
        sync_file_for_path(&f, &tmp)?;
        drop(f);
        let (byte_size, sha256) = hash_and_size_file(&tmp)?;
        let prefix = &sha256[..HASH_PREFIX_LEN];
        let rel_path = format!("{DATA_DIR}/{stem}.{prefix}.parquet");
        let dest = self.store.root.join(&rel_path);
        install_immutable(&tmp, &dest)?;
        Ok(TableEntry {
            path: rel_path,
            row_count,
            byte_size,
            sha256,
        })
    }

    fn stage_partition(
        &self,
        rel_dir: &str,
        year: i32,
        row_count: u64,
        write: impl FnOnce(&Path) -> Result<(), StoreError>,
    ) -> Result<YearPartition, StoreError> {
        let tmp = self
            .staging_dir
            .join(format!("{}.{year}.parquet", rel_dir.replace('/', "_")));
        write(&tmp)?;
        let f = File::open(&tmp)?;
        sync_file_for_path(&f, &tmp)?;
        drop(f);
        let (byte_size, sha256) = hash_and_size_file(&tmp)?;
        let prefix = &sha256[..HASH_PREFIX_LEN];
        let rel_path = format!("{DATA_DIR}/{rel_dir}/{year}.{prefix}.parquet");
        let dest = self.store.root.join(&rel_path);
        install_immutable(&tmp, &dest)?;
        Ok(YearPartition {
            year,
            path: rel_path,
            row_count,
            byte_size,
            sha256,
        })
    }

    fn commit(mut self, manifest: &CryptoManifest) -> Result<(), StoreError> {
        let json = serde_json::to_vec_pretty(manifest)?;
        let manifest_path = self.store.manifest_path();
        archive_previous_manifest_at(&self.store.root)?;
        write_manifest_atomic(&manifest_path, &json)?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for CryptoPublishSession<'_> {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.staging_dir);
        if self.committed
            && let Some(parent) = self.staging_dir.parent()
            && fs::read_dir(parent)
                .map(|mut it| it.next().is_none())
                .unwrap_or(false)
        {
            let _ = fs::remove_dir(parent);
        }
    }
}

fn install_immutable(tmp: &Path, dest: &Path) -> Result<(), StoreError> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    if dest.exists() {
        let _ = fs::remove_file(tmp);
        return Ok(());
    }
    fs::rename(tmp, dest)?;
    sync_dir_for_path(dest.parent().unwrap_or(dest))?;
    Ok(())
}
