use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions, TryLockError};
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
    read_crypto_funding_rates_parquet, read_crypto_instruments_parquet, read_crypto_klines_parquet,
    read_crypto_mark_index_parquet, read_crypto_oi_metrics_parquet,
    write_crypto_funding_rates_parquet, write_crypto_instruments_parquet,
    write_crypto_klines_parquet, write_crypto_mark_index_parquet, write_crypto_oi_metrics_parquet,
};
use crate::crypto::manifest::{CRYPTO_SCHEMA_VERSION, CryptoManifest, CryptoManifestTables};
use crate::error::StoreError;
use crate::manifest::{
    HASH_PREFIX_LEN, PartitionedTableManifest, TableEntry, YearPartition, hash_and_size_file,
};
use crate::market_gc::archive_previous_manifest_at;
use crate::store::{
    DATA_DIR, LOCK_FILE, LOGS_DIR, MANIFEST_FILE, MarketFileResolver, RAW_DIR, STAGING_DIR,
    write_manifest_atomic,
};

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

/// Handle to `<market_dir>/crypto`, supporting local reads/publishes and optional CAS resolution.
#[derive(Debug, Clone)]
pub struct CryptoDataStore {
    root: PathBuf,
    resolver: Option<Arc<dyn MarketFileResolver>>,
}

impl CryptoDataStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            resolver: None,
        }
    }

    pub fn with_resolver(root: impl Into<PathBuf>, resolver: Arc<dyn MarketFileResolver>) -> Self {
        Self {
            root: root.into(),
            resolver: Some(resolver),
        }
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
        self.manifest_path().is_file()
    }

    pub fn read_manifest(&self) -> Result<CryptoManifest, StoreError> {
        let bytes = fs::read(self.manifest_path())?;
        let manifest: CryptoManifest = serde_json::from_slice(&bytes)?;
        manifest.validate_header()?;
        Ok(manifest)
    }

    pub fn resolve_file(
        &self,
        rel_path: &str,
        size: u64,
        sha256: &str,
    ) -> Result<PathBuf, StoreError> {
        if let Some(resolver) = &self.resolver {
            resolver.ensure_file(&self.root, rel_path, size, sha256)?;
            return Ok(self.root.join(rel_path));
        }
        let path = self.root.join(rel_path);
        if !path.is_file() {
            return Err(StoreError::IntegrityMismatch {
                path: rel_path.to_owned(),
                detail: "file missing".into(),
            });
        }
        Ok(path)
    }

    pub fn read_instruments(
        &self,
        manifest: &CryptoManifest,
    ) -> Result<Vec<CryptoInstrument>, StoreError> {
        let entry =
            manifest.tables.crypto_instrument.as_ref().ok_or_else(|| {
                StoreError::InvariantViolation("crypto_instrument missing".into())
            })?;
        let path = self.resolve_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_crypto_instruments_parquet(&path)
    }

    pub fn read_funding_rates(
        &self,
        manifest: &CryptoManifest,
    ) -> Result<Vec<CryptoFundingRate>, StoreError> {
        let Some(entry) = manifest.tables.crypto_funding_rate.as_ref() else {
            return Ok(Vec::new());
        };
        let path = self.resolve_file(&entry.path, entry.byte_size, &entry.sha256)?;
        read_crypto_funding_rates_parquet(&path)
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
            let path = self.resolve_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_klines_parquet(&path)?);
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
            let path = self.resolve_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_mark_index_parquet(&path)?);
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
            let path = self.resolve_file(&p.path, p.byte_size, &p.sha256)?;
            out.extend(read_crypto_oi_metrics_parquet(&path)?);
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
