use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Datelike, NaiveDate, TimeDelta, Timelike, Utc, Weekday};
use qsuite_storage::{
    StorageLayout, StorageSettings,
    fs::{DiskUsage, disk_usage, ensure_dir},
    sqlite::{self, SqliteConfig},
};
use serde::{Deserialize, Serialize};
use tempfile::{TempDir, TempPath};
use tokio::sync::watch;

use crate::{JobManager, JobsError, Result, Store, maintain_job_logs};

#[cfg(test)]
#[path = "maintenance_tests.rs"]
mod tests;

pub const MODEL_BLOB_GC_MIN_AGE: Duration = Duration::from_secs(60 * 60);
const SQLITE_SIDECARS: [&str; 3] = ["-journal", "-wal", "-shm"];
const WAL_FAILURE_DAYS: u32 = 3;
const MARKET_GC_MIN_AGE: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Default, Deserialize, Serialize)]
#[serde(default)]
pub(crate) struct MaintenanceState {
    last_daily_date: Option<NaiveDate>,
    pub(crate) last_quick_check_at: Option<DateTime<Utc>>,
    wal_failure_days: u32,
}

pub struct MaintenanceTimestamps {
    pub last_backup_at: Option<DateTime<Utc>>,
    pub last_quick_check_at: Option<DateTime<Utc>>,
}

pub struct StorageMaintenanceWorker {
    manager: JobManager,
    settings: StorageSettings,
    alert_sink: Option<Arc<dyn StorageAlertSink>>,
}

impl StorageMaintenanceWorker {
    pub fn new(manager: JobManager, settings: StorageSettings) -> Self {
        Self {
            manager,
            settings,
            alert_sink: None,
        }
    }

    pub fn with_alert_sink(mut self, sink: Arc<dyn StorageAlertSink>) -> Self {
        self.alert_sink = Some(sink);
        self
    }

    fn alert_sink(&self) -> &dyn StorageAlertSink {
        self.alert_sink.as_deref().unwrap_or(self.manager.store())
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let worker = Arc::new(self);
        loop {
            let stop = shutdown.clone();
            let cancelled = move || *stop.borrow() || stop.has_changed().is_err();
            if cancelled() {
                return Ok(());
            }
            let now = Utc::now();
            let worker = Arc::clone(&worker);
            tokio::task::spawn_blocking(move || worker.run_at_with_cancel(now, cancelled))
                .await
                .map_err(io::Error::other)?;
            let now = Utc::now();
            let next_hour = now
                .date_naive()
                .and_hms_opt(now.hour(), 0, 0)
                .expect("valid UTC hour")
                .and_utc()
                + TimeDelta::hours(1);
            let delay = (next_hour - now).to_std().unwrap_or_default();
            tokio::select! {
                _ = shutdown.wait_for(|stopping| *stopping) => return Ok(()),
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    #[cfg(test)]
    fn run_at(&self, now: DateTime<Utc>) {
        self.run_at_with_cancel(now, || false);
    }

    fn run_at_with_cancel(&self, now: DateTime<Utc>, cancelled: impl Fn() -> bool) {
        // Disabled checks never reach their scheduled recovery paths.
        let settings = &self.settings;
        if settings.disk_warn_free_bytes == 0 && settings.disk_warn_free_percent == 0 {
            self.resolve_disabled(DISK_LOW_SPACE, "Disk space warnings disabled");
        } else {
            self.check_disk_space();
        }
        if !settings.backup_enabled
            || (settings.backup_keep_daily == 0 && settings.backup_keep_weekly == 0)
        {
            self.resolve_disabled(BACKUP_FAILED, "Scheduled SQLite backups disabled");
        }
        if settings.quick_check_interval_days == 0 {
            self.resolve_disabled(DB_INTEGRITY_ERROR, "SQLite quick check disabled");
        }
        if now.hour() < u32::from(self.settings.maintenance_hour_utc) {
            return;
        }

        let layout = self.manager.layout();
        let store = self.manager.store();
        let mut state = match store.get_maintenance_state() {
            Ok(state) => state,
            Err(error) => {
                tracing::warn!(%error,"could not read storage maintenance state");
                return;
            }
        };
        let today = now.date_naive();
        if state.last_daily_date.is_some_and(|date| date >= today) {
            return;
        }

        let wal_issue = self.checkpoint_and_optimize(today, &mut state);
        if self.settings.backup_enabled && !backup_tiers(layout, &self.settings, today).is_empty() {
            let failures = match backup_now_with_store(store, layout, &self.settings, now, None) {
                Ok(paths) => {
                    tracing::info!(?paths, "SQLite backup published");
                    Vec::new()
                }
                Err(error) => vec![error.to_string()],
            };
            update_alert(self.alert_sink(), BACKUP_FAILED, &failures);
        }
        if quick_check_due(&state, &self.settings, today) {
            self.check_integrity(now, &mut state);
        }
        if let Err(error) = maintain_job_logs(store, layout, &self.settings, now, false) {
            tracing::error!(%error, "job log maintenance failed");
        }

        let market_issue = match self.collect_market_snapshots(cancelled) {
            Ok(()) => None,
            Err(qsuite_store::StoreError::MarketGcCancelled) => {
                // Leave the daily pass pending and any existing storage alert intact.
                tracing::info!("market GC cancelled before apply during shutdown");
                return;
            }
            Err(error) => Some(format!(
                "Market snapshot maintenance failed at {}: {error}",
                layout.market_dir.display()
            )),
        };
        let storage_issues: Vec<_> = wal_issue
            .into_iter()
            .chain(market_issue)
            .chain(self.collect_crypto_market_snapshots())
            .chain(
                self.collect_model_blobs()
                    .err()
                    .map(|e| format!("Model blob maintenance failed: {e}")),
            )
            .chain(
                self.collect_strategy_cache()
                    .err()
                    .map(|e| format!("Strategy cache maintenance failed: {e}")),
            )
            .collect();
        update_alert(self.alert_sink(), STORAGE_ALERT, &storage_issues);

        state.last_daily_date = Some(today);
        if let Err(error) = store.set_maintenance_state(&state) {
            tracing::error!(%error, "could not save storage maintenance state");
        }
    }

    fn resolve_disabled(&self, alert: StorageAlert, reason: &'static str) {
        update_alert(
            self.alert_sink(),
            StorageAlert {
                recovery: reason,
                ..alert
            },
            &[],
        );
    }

    fn check_disk_space(&self) {
        let layout = self.manager.layout();
        let paths = [layout.home_dir.as_path(), layout.backup_dir.as_path()];
        let results = paths.map(|path| {
            disk_usage(path)
                .inspect_err(
                    |error| tracing::warn!(path = %path.display(), %error, "disk probe failed"),
                )
                .ok()
        });
        self.update_disk_alert(paths, results);
    }

    fn update_disk_alert(&self, paths: [&Path; 2], results: [Option<DiskUsage>; 2]) {
        let failures = paths
            .iter()
            .zip(results)
            .filter_map(|(path, usage)| {
                let usage = usage?;
                (usage.free_bytes < self.settings.disk_warn_free_bytes
                    || usage.free_percent < self.settings.disk_warn_free_percent)
                    .then(|| {
                        format!(
                            "{} has {} bytes free ({}%); thresholds are {} bytes and {}%",
                            path.display(),
                            usage.free_bytes,
                            usage.free_percent,
                            self.settings.disk_warn_free_bytes,
                            self.settings.disk_warn_free_percent,
                        )
                    })
            })
            .collect::<Vec<_>>();
        if !failures.is_empty() || results.iter().all(Option::is_some) {
            update_alert(self.alert_sink(), DISK_LOW_SPACE, &failures);
        }
    }

    fn checkpoint_and_optimize(
        &self,
        today: NaiveDate,
        state: &mut MaintenanceState,
    ) -> Option<String> {
        let path = self.manager.layout().db_path();
        let checkpoint = (|| -> Result<_> {
            fs::metadata(&path)?;
            self.manager.db_pool().with_writer(|connection| {
                if let Err(error) = sqlite::optimize(connection) {
                    tracing::warn!(%error, "SQLite optimize failed");
                }
                Ok(sqlite::wal_checkpoint_truncate(connection)?)
            })
        })();

        let failure = match checkpoint {
            Ok(result) if result.busy == 0 && result.log_frames == 0 => {
                state.wal_failure_days = 0;
                return None;
            }
            Ok(result) => format!("WAL checkpoint did not truncate: {result:?}"),
            Err(error) => format!("WAL checkpoint failed: {error}"),
        };
        if state.wal_failure_days < WAL_FAILURE_DAYS && state.last_daily_date != today.pred_opt() {
            state.wal_failure_days = 0;
        }
        state.wal_failure_days = state.wal_failure_days.saturating_add(1);
        tracing::warn!(days = state.wal_failure_days, %failure, "SQLite WAL truncation failed");
        (state.wal_failure_days >= WAL_FAILURE_DAYS).then(|| {
            format!(
                "WAL truncation failed for {} days: {failure}",
                state.wal_failure_days
            )
        })
    }

    fn check_integrity(&self, now: DateTime<Utc>, state: &mut MaintenanceState) {
        let failures = match sqlite::quick_check(&self.manager.db_pool().read()) {
            Ok(diagnostics) => {
                state.last_quick_check_at = Some(now);
                if diagnostics == ["ok"] {
                    Vec::new()
                } else {
                    diagnostics
                }
            }
            Err(error) => vec![error.to_string()],
        };
        update_alert(self.alert_sink(), DB_INTEGRITY_ERROR, &failures);
    }

    fn collect_model_blobs(&self) -> Result<()> {
        let keep = {
            let db = self.manager.db_pool().read();
            let tx = db.unchecked_transaction()?;
            active_blob_hashes_in(&tx)?
        };
        qsuite_storage::blobs::gc_unreferenced_blobs(
            &self.manager.layout().blobs_dir(),
            &keep,
            MODEL_BLOB_GC_MIN_AGE,
            false,
        )?;
        Ok(())
    }

    fn collect_strategy_cache(&self) -> Result<()> {
        let keep = self
            .manager
            .backtest_store()
            .active_strategy_source_hashes()?;
        self.manager.strategy_compiler().gc_cache(&keep, false)?;
        Ok(())
    }

    fn collect_market_snapshots(
        &self,
        cancelled: impl Fn() -> bool,
    ) -> std::result::Result<(), qsuite_store::StoreError> {
        let layout = self.manager.layout();
        let path = &layout.market_dir;
        if layout.market_read_only {
            tracing::info!(path = %path.display(), "market Parquet GC skipped (read-only market)");
            return Ok(());
        }
        let now = std::time::SystemTime::now();
        qsuite_store::execute_market_gc_coordinated_cancellable(
            path,
            qsuite_store::MarketGcConfig {
                keep_history: self.settings.market_snapshots_keep,
                min_age: MARKET_GC_MIN_AGE,
            },
            now,
            || -> std::result::Result<
                (
                    std::collections::HashSet<String>,
                    std::sync::MutexGuard<'_, ()>,
                ),
                qsuite_store::StoreError,
            > {
                let guard = self.manager.lock_market_pin_coord();
                let mut pins = {
                    let db = self.manager.db_pool().read();
                    let tx = db.unchecked_transaction().map_err(|e| {
                        qsuite_store::StoreError::InvariantViolation(format!(
                            "failed to begin read tx for market GC pins: {e}"
                        ))
                    })?;
                    qsuite_storage::tasks::TaskStore::persistent_pinned_manifests_in(&tx).map_err(
                        |e| {
                            qsuite_store::StoreError::InvariantViolation(format!(
                                "failed to read persistent market snapshot pins: {e}"
                            ))
                        },
                    )?
                };
                pins.extend(self.manager.active_pinned_manifests());
                Ok((pins, guard))
            },
            cancelled,
        )?;
        let archive = qsuite_storage::archive::ArchiveStore::new(&layout.backup_dir);
        match qsuite_store::reclaim_archived_raw_and_logs_batch(
            path,
            Utc::now(),
            Some(&archive),
            256,
            false,
        ) {
            Ok(report) => {
                for warning in report.warnings {
                    tracing::warn!(%warning, "online archive reclamation warning");
                }
            }
            Err(error) => {
                tracing::warn!(%error, "online archive reclamation failed");
            }
        }
        Ok(())
    }

    fn collect_crypto_market_snapshots(&self) -> Option<String> {
        let layout = self.manager.layout();
        let path = layout.market_dir.join("crypto");
        if layout.market_read_only || !path.join("manifest.json").exists() {
            return None;
        }
        qsuite_store::gc_unreferenced_crypto_parquet(
            &path,
            self.settings.market_snapshots_keep,
            MARKET_GC_MIN_AGE,
        )
        .err()
        .map(|error| {
            format!(
                "Crypto market snapshot maintenance failed at {}: {error}",
                path.display()
            )
        })
    }
}

fn quick_check_due(state: &MaintenanceState, settings: &StorageSettings, today: NaiveDate) -> bool {
    let interval = settings.quick_check_interval_days;
    interval != 0
        && state.last_quick_check_at.map_or_else(
            || interval != 7 || today.weekday() == Weekday::Sun,
            |last_check| {
                today
                    .signed_duration_since(last_check.date_naive())
                    .num_days()
                    .max(0)
                    .cast_unsigned()
                    >= interval
            },
        )
}

pub struct StorageAlert {
    pub kind: &'static str,
    pub title: &'static str,
    pub recovery: &'static str,
    pub critical: bool,
}

const DISK_LOW_SPACE: StorageAlert = StorageAlert {
    kind: "disk_low_space",
    title: "Low disk space",
    recovery: "Free disk space meets configured thresholds",
    critical: false,
};
const BACKUP_FAILED: StorageAlert = StorageAlert {
    kind: "backup_failed",
    title: "SQLite backup failed",
    recovery: "SQLite backup published successfully",
    critical: true,
};
const DB_INTEGRITY_ERROR: StorageAlert = StorageAlert {
    kind: "db_integrity_error",
    title: "SQLite integrity check failed",
    recovery: "SQLite quick check passed",
    critical: true,
};
const STORAGE_ALERT: StorageAlert = StorageAlert {
    kind: "storage_alert",
    title: "Storage maintenance failed",
    recovery: "Storage maintenance checks passed",
    critical: false,
};

pub trait StorageAlertSink: Send + Sync {
    fn report(&self, alert: &StorageAlert, details: &[String]) -> Result<()>;
    fn resolve(&self, alert: &StorageAlert) -> Result<()>;
}

impl StorageAlertSink for Store {
    fn report(&self, alert: &StorageAlert, details: &[String]) -> Result<()> {
        let snapshot = serde_json::json!({ "diagnostics": details });
        self.upsert_storage_alert(
            alert.kind,
            alert.title,
            &details.join("\n"),
            &snapshot.to_string(),
        )
    }

    fn resolve(&self, alert: &StorageAlert) -> Result<()> {
        self.resolve_storage_alert(alert.kind, alert.recovery)
    }
}

fn update_alert(sink: &dyn StorageAlertSink, alert: StorageAlert, details: &[String]) {
    let kind = alert.kind;
    let result = if details.is_empty() {
        sink.resolve(&alert)
    } else {
        if alert.critical {
            tracing::error!(event_type = kind, ?details, "storage alert");
        } else {
            tracing::warn!(event_type = kind, ?details, "storage alert");
        }
        sink.report(&alert, details)
    };
    if let Err(error) = result {
        tracing::error!(event_type = kind, %error, "could not update storage alert");
    }
}

pub fn backup_now(
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
    dest: Option<&Path>,
) -> Result<Vec<PathBuf>> {
    backup_impl(None, layout, settings, now, dest)
}

pub fn backup_now_with_store(
    store: &Store,
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
    dest: Option<&Path>,
) -> Result<Vec<PathBuf>> {
    backup_impl(Some(store), layout, settings, now, dest)
}

fn backup_impl(
    store: Option<&Store>,
    layout: &StorageLayout,
    settings: &StorageSettings,
    now: DateTime<Utc>,
    dest: Option<&Path>,
) -> Result<Vec<PathBuf>> {
    let date = now.date_naive();
    let tiers = backup_tiers(layout, settings, date);
    let targets = if let Some(dest) = dest {
        vec![dest.to_path_buf()]
    } else {
        tiers
            .iter()
            .map(|tier| {
                tier.dir
                    .join(format!("qsuite-{}.db", date.format(tier.format)))
            })
            .collect()
    };
    if targets.is_empty() {
        return Err(JobsError::Invalid(
            "no backup tier is enabled for this date".into(),
        ));
    }

    let _lock = dest.is_none().then(|| backup_lock(layout)).transpose()?;
    let mut stages = Vec::new();
    let replace = dest.is_none();
    for target in &targets {
        let parent = backup_parent(target);
        if replace {
            ensure_dir(parent, 0o700)?;
        }
        validate_backup_target(target, replace)?;
        stages.push(
            tempfile::Builder::new()
                .prefix(".backup.")
                .tempdir_in(parent)?,
        );
    }

    let source = staged_backup(&stages[0]);
    let config = SqliteConfig::from(settings);
    {
        // VACUUM writes the destination. The source stays SQLITE_OPEN_READONLY.
        let path = layout.db_path();
        let db_path = store.map_or(path.as_path(), |s| s.pool().path());
        let connection = sqlite::open_read_only(db_path, &config)?;
        connection.pragma_update(None, "query_only", false)?;
        sqlite::vacuum_into(&connection, &source)?;
    }
    if replace {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&source, fs::Permissions::from_mode(0o644))?;
        }
        let staged = sqlite::open_read_only(&source, &config)?;
        let active = active_blob_hashes_in(&staged)?;
        qsuite_storage::blobs::sync_blobs_incremental(
            &layout.blobs_dir(),
            &layout.backup_blobs_dir(),
            &active,
        )?;
    }
    for stage in &stages[1..] {
        let copy = staged_backup(stage);
        fs::copy(&source, &copy)?;
        #[cfg(unix)]
        if replace {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&copy, fs::Permissions::from_mode(0o644))?;
        }
        let copied = File::open(&copy)?;
        qsuite_storage::fs::sync_file_for_path(&copied, &copy)?;
    }

    let expired = if replace {
        tiers
            .iter()
            .zip(&targets)
            .map(|(tier, target)| expired_backups(tier, target, date))
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    #[cfg(unix)]
    let parents = targets
        .iter()
        .map(|target| File::open(backup_parent(target)))
        .collect::<io::Result<Vec<_>>>()?;

    for target in &targets {
        validate_backup_target(target, replace)?;
    }
    if replace {
        for (stage, target) in stages.iter().zip(&targets) {
            fs::rename(staged_backup(stage), target)?;
        }
    } else {
        TempPath::try_from_path(source)?
            .persist_noclobber(&targets[0])
            .map_err(|error| error.error)?;
    }
    #[cfg(unix)]
    for (parent, target) in parents.iter().zip(&targets) {
        qsuite_storage::fs::sync_file_for_path(parent, backup_parent(target))?;
    }

    if !replace {
        return Ok(targets);
    }
    for (tier, expired) in tiers.iter().zip(expired) {
        if let Err(error) = rotate_backups(&tier.dir, expired) {
            tracing::warn!(path = %tier.dir.display(), %error, "could not rotate SQLite backups");
            break;
        }
    }
    if let Err(error) = prune_backup_blobs(layout, &config) {
        tracing::warn!(%error,"could not prune backup blobs");
    }
    let recorded = match store {
        Some(store) => store.set_last_backup_at(now),
        None => Store::open(layout, settings, false).and_then(|s| s.set_last_backup_at(now)),
    };
    if let Err(error) = recorded {
        tracing::warn!(%error,"could not record SQLite backup time");
    }
    Ok(targets)
}

pub fn active_blob_hashes_in(
    db: &rusqlite::Connection,
) -> Result<std::collections::BTreeSet<String>> {
    let mut all = qsuite_factor_service::active_blob_hashes_in(db)?;
    all.extend(qsuite_backtest_store::BacktestStore::active_archive_hashes_in(db)?);
    all.extend(crate::manager::active_score_export_blob_hashes_in(db)?);
    all.extend(crate::manager::active_market_stats_blob_hashes_in(db)?);
    Ok(all)
}

fn prune_backup_blobs(layout: &StorageLayout, config: &SqliteConfig) -> Result<()> {
    let mut keep = std::collections::BTreeSet::new();
    for dir in [layout.backup_daily_dir(), layout.backup_weekly_dir()] {
        if !dir.try_exists()? {
            continue;
        }
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if entry.file_type()?.is_file() && name.starts_with("qsuite-") && name.ends_with(".db")
            {
                let conn = sqlite::open_read_only(&entry.path(), config)?;
                keep.extend(active_blob_hashes_in(&conn)?);
            }
        }
    }
    keep.extend(
        qsuite_storage::archive::ArchiveStore::new(&layout.backup_dir).referenced_blob_hashes()?,
    );
    qsuite_storage::blobs::gc_unreferenced_blobs(
        &layout.backup_blobs_dir(),
        &keep,
        Duration::ZERO,
        false,
    )?;
    Ok(())
}

const DAILY_FORMAT: &str = "%Y-%m-%d";
const WEEKLY_FORMAT: &str = "%G-W%V";

struct BackupTier {
    dir: PathBuf,
    keep: usize,
    format: &'static str,
}

fn backup_tiers(
    layout: &StorageLayout,
    settings: &StorageSettings,
    date: NaiveDate,
) -> Vec<BackupTier> {
    let mut tiers = Vec::new();
    if settings.backup_keep_daily > 0 {
        tiers.push(BackupTier {
            dir: layout.backup_daily_dir(),
            keep: settings.backup_keep_daily,
            format: DAILY_FORMAT,
        });
    }
    if date.weekday() == Weekday::Sun && settings.backup_keep_weekly > 0 {
        tiers.push(BackupTier {
            dir: layout.backup_weekly_dir(),
            keep: settings.backup_keep_weekly,
            format: WEEKLY_FORMAT,
        });
    }
    tiers
}

fn backup_lock(layout: &StorageLayout) -> Result<File> {
    ensure_dir(&layout.backup_dir, 0o700)?;
    let path = layout.backup_dir.join(".backup.lock");
    match fs::symlink_metadata(&path) {
        Ok(metadata) if !metadata.is_file() => {
            return Err(JobsError::Invalid(format!(
                "backup lock must be a regular file: {}",
                path.display()
            )));
        }
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let lock = options.open(path)?;
    lock.lock()?;
    Ok(lock)
}

fn staged_backup(stage: &TempDir) -> PathBuf {
    stage.path().join("qsuite.db")
}

fn backup_parent(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

fn validate_backup_target(path: &Path, replace: bool) -> Result<()> {
    let name = path.file_name().ok_or_else(|| {
        JobsError::Invalid(format!(
            "backup destination needs a file name: {}",
            path.display()
        ))
    })?;
    let name = name.to_string_lossy();
    if SQLITE_SIDECARS.iter().any(|suffix| name.ends_with(suffix)) {
        return Err(JobsError::Invalid(format!(
            "backup destination uses a reserved file name: {}",
            path.display()
        )));
    }
    if replace {
        let parent = backup_parent(path);
        if !fs::symlink_metadata(parent)?.is_dir() {
            return Err(JobsError::Invalid(format!(
                "backup tier must be a directory: {}",
                parent.display()
            )));
        }
        match fs::symlink_metadata(path) {
            Ok(metadata) if !metadata.is_file() => {
                return Err(JobsError::Invalid(format!(
                    "backup destination must be a regular file: {}",
                    path.display()
                )));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    } else {
        require_absent(path)?;
    }
    require_no_sidecars(path)
}

fn require_absent(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(JobsError::Conflict(format!(
            "backup path already exists: {}",
            path.display()
        ))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn require_no_sidecars(path: &Path) -> Result<()> {
    for suffix in SQLITE_SIDECARS {
        let mut sidecar = path.as_os_str().to_owned();
        sidecar.push(suffix);
        require_absent(Path::new(&sidecar))?;
    }
    Ok(())
}

fn expired_backups(tier: &BackupTier, target: &Path, date: NaiveDate) -> Result<Vec<PathBuf>> {
    let mut backups = vec![(date, target.to_path_buf())];
    for entry in fs::read_dir(&tier.dir)? {
        let entry = entry?;
        let path = entry.path();
        if path == target || !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name
            .to_str()
            .and_then(|name| name.strip_prefix("qsuite-"))
            .and_then(|name| name.strip_suffix(".db"))
        else {
            continue;
        };
        let parsed = if tier.format == WEEKLY_FORMAT {
            NaiveDate::parse_from_str(&format!("{name}-7"), "%G-W%V-%u")
        } else {
            NaiveDate::parse_from_str(name, DAILY_FORMAT)
        };
        if let Ok(date) = parsed
            && date.format(tier.format).to_string() == name
        {
            backups.push((date, path));
        }
    }
    backups.sort_unstable_by_key(|backup| std::cmp::Reverse(backup.0));
    let mut expired = Vec::new();
    for (_, path) in backups.into_iter().skip(tier.keep) {
        if can_prune_backup(&path)? {
            expired.push(path);
        }
    }
    Ok(expired)
}

fn can_prune_backup(path: &Path) -> Result<bool> {
    match require_no_sidecars(path) {
        Ok(()) => Ok(true),
        Err(JobsError::Conflict(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

fn rotate_backups(dir: &Path, expired: Vec<PathBuf>) -> Result<()> {
    for path in expired {
        if can_prune_backup(&path)? {
            fs::remove_file(path)?;
        }
    }
    #[cfg(unix)]
    qsuite_storage::fs::sync_dir_for_path(dir)?;
    Ok(())
}
