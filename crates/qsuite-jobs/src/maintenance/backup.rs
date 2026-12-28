use std::{
    collections::BTreeSet,
    fmt, fs,
    io::{self, ErrorKind, Read},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use chrono::{DateTime, Datelike, NaiveDate, Utc, Weekday};
use qsuite_storage::{
    StorageError, StorageLayout, StorageSettings, blobs,
    fs::{atomic_write_file, ensure_dir, sync_dir_for_path, sync_file_for_path},
    sqlite::{self, SqliteConfig},
};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tempfile::TempPath;

use super::{
    BackupTier, DAILY_FORMAT, MaintenanceState, WEEKLY_FORMAT, active_blob_hashes_in, backup_lock,
    backup_parent, database_lock, expired_backups,
    headroom::{Allocation, Headroom, Probe},
    prune_backup_blobs, rotate_backups, staged_backup, validate_backup_target,
};
use crate::{JobsError, Result, Store};

#[derive(Clone, Copy, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default)]
pub(super) struct PendingBackups {
    daily: Option<NaiveDate>,
    weekly: Option<NaiveDate>,
    // The snapshot contains the intent saved before VACUUM. This provides
    // period evidence even if the process dies immediately after rename.
    pub(super) attempted_at: Option<DateTime<Utc>>,
}

impl fmt::Display for PendingBackups {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(day) = self.daily {
            write!(f, "daily {day}")?;
        }
        if let Some(day) = self.weekly {
            if self.daily.is_some() {
                write!(f, ", ")?;
            }
            write!(f, "weekly {}", day.format(WEEKLY_FORMAT))?;
        }
        Ok(())
    }
}

impl PendingBackups {
    pub(super) fn schedule(&mut self, settings: &StorageSettings, today: NaiveDate, due: bool) {
        let previous = *self;
        if settings.backup_keep_daily == 0 {
            self.daily = None;
        } else if due {
            self.daily = Some(today);
        }
        if settings.backup_keep_weekly == 0 {
            self.weekly = None;
        } else if due && today.weekday() == Weekday::Sun {
            self.weekly = Some(today);
        }
        if self.is_empty() {
            self.attempted_at = None;
        }
        if !previous.is_empty() && previous != *self {
            tracing::warn!(%previous, current = %self, "coalescing scheduled backup requests");
        }
    }

    pub(super) fn is_empty(self) -> bool {
        self.daily.is_none() && self.weekly.is_none()
    }
}

impl BackupTier {
    fn target(&self, date: NaiveDate) -> PathBuf {
        self.dir
            .join(format!("qsuite-{}.db", date.format(self.format)))
    }
}

pub(super) struct BackupPlan<'a> {
    layout: &'a StorageLayout,
    settings: &'a StorageSettings,
    store: Option<&'a Store>,
    now: DateTime<Utc>,
    config: SqliteConfig,
    space: Headroom,
}

impl<'a> BackupPlan<'a> {
    pub(super) fn new(
        layout: &'a StorageLayout,
        settings: &'a StorageSettings,
        store: Option<&'a Store>,
        now: DateTime<Utc>,
        probe: Probe,
    ) -> Self {
        Self {
            layout,
            settings,
            store,
            now,
            config: settings.into(),
            space: Headroom::new(layout, settings, probe),
        }
    }

    fn source(&self) -> Result<rusqlite::Connection> {
        let path = self.layout.db_path();
        let db = self.store.map_or(path.as_path(), |s| s.pool().path());
        let connection = sqlite::open_read_only(db, &self.config)?;
        connection.pragma_update(None, "query_only", false)?;
        Ok(connection)
    }

    pub(super) fn export(&self, target: &Path) -> Result<()> {
        let _lock = database_lock(self.layout)?;
        validate_backup_target(target, false)?;
        let dir = backup_parent(target);
        let stage = tempfile::Builder::new()
            .prefix(".backup.")
            .tempdir_in(dir)?;
        let source = staged_backup(&stage);
        sqlite::vacuum_into(&self.source()?, &source)?;
        validate_backup_target(target, false)?;
        TempPath::try_from_path(source)?
            .persist_noclobber(target)
            .map_err(|e| e.error)?;
        sync_dir_for_path(dir)?;
        Ok(())
    }

    pub(super) fn publish(
        &self,
        state: &mut MaintenanceState,
        scheduled: bool,
    ) -> Result<Vec<PathBuf>> {
        let due = state.pending_backups;
        if due.is_empty() {
            return Err(JobsError::Invalid(
                "no backup tier is enabled for this date".into(),
            ));
        }
        let _db_lock = database_lock(self.layout)?;
        let _lock = backup_lock(self.layout)?;
        let daily = BackupTier {
            dir: self.layout.backup_daily_dir(),
            keep: self.settings.backup_keep_daily,
            format: DAILY_FORMAT,
        };
        let weekly = BackupTier {
            dir: self.layout.backup_weekly_dir(),
            keep: self.settings.backup_keep_weekly,
            format: WEEKLY_FORMAT,
        };
        let mut tiers = Vec::new();
        for (tier, other, date) in [(&daily, &weekly, due.daily), (&weekly, &daily, due.weekly)] {
            if let Some(date) = date {
                ensure_dir(&tier.dir, 0o700)?;
                validate_backup_target(&tier.target(date), true)?;
                clean_interrupted_stage(&tier.dir)?;
                tiers.push((tier, other, date));
            }
        }
        // Finish older Sunday work before starting another day's daily file.
        tiers.sort_by_key(|(_, _, date)| *date);
        let mut completed: Vec<(&BackupTier, NaiveDate, PathBuf)> = Vec::new();
        let mut published = false;
        for (tier, other, requested) in tiers {
            let mut date = requested;
            let mut target = tier.target(date);
            // At most two slots: the due slot, then the real capture date
            // if no original point exists. Never backdate a fresh VACUUM.
            loop {
                if scheduled && self.usable(&target, date, tier.format)? {
                    tracing::info!(path = %target.display(), "reusing verified SQLite backup");
                    break;
                }
                let sibling = other.target(date);
                let source = if let Some((previous, day, path)) = completed.last()
                    && *day == date
                    && previous.format == DAILY_FORMAT
                {
                    Some(path.as_path())
                } else if scheduled
                    && other.keep > 0
                    && (tier.format == WEEKLY_FORMAT || state.pending_backups.weekly == Some(date))
                    && self.usable(&sibling, date, DAILY_FORMAT)?
                {
                    // A catch-up can publish the weekly tier first. Only its
                    // exact capture day can supply the matching daily file.
                    Some(sibling.as_path())
                } else {
                    None
                };
                if source.is_none() && date != self.now.date_naive() {
                    date = self.now.date_naive();
                    target = tier.target(date);
                    tracing::warn!(%requested, %date, "no historical snapshot; using actual backup date");
                    validate_backup_target(&target, true)?;
                    // A second crash may cross another UTC day. Make the
                    // actual target discoverable before publishing either file.
                    let pending = &mut state.pending_backups;
                    if tier.format == DAILY_FORMAT {
                        pending.daily = Some(date);
                        if pending.weekly == Some(requested)
                            && !self.usable(&sibling, requested, WEEKLY_FORMAT)?
                        {
                            pending.weekly = Some(date);
                        }
                    } else {
                        pending.weekly = Some(date);
                    }
                    if let Some(store) = self.store {
                        store.set_maintenance_state(state)?;
                    }
                    continue;
                }
                self.publish_one(&target, source).map_err(|error| {
                    JobsError::External(format!("{}: {error}", target.display()))
                })?;
                if !published && let Some(store) = self.store {
                    store.set_last_backup_at(self.now)?;
                }
                published = true;
                break;
            }
            completed.push((tier, date, target));
        }
        // Never count hypothetical pruning as free space, or remove a recovery
        // point while another tier is still being written.
        for (tier, date, target) in &completed {
            let expired = expired_backups(tier, target, *date)?;
            rotate_backups(&tier.dir, expired)?;
        }
        if let Err(error) = prune_backup_blobs(self.layout, &self.config) {
            tracing::warn!(%error, "could not prune backup blobs; retaining objects");
        }
        // An offline CLI may run alongside a busy writer. Its best-effort
        // timestamp is independent of the already durable recovery point.
        if self.store.is_none()
            && let Err(error) = Store::open(self.layout, self.settings, false)
                .and_then(|store| store.set_last_backup_at(self.now))
        {
            tracing::warn!(%error, "could not record SQLite backup time");
        }
        Ok(completed.into_iter().map(|(_, _, path)| path).collect())
    }

    fn usable(&self, target: &Path, slot: NaiveDate, format: &str) -> Result<bool> {
        if !target.try_exists()? {
            return Ok(false);
        }
        validate_backup_target(target, true)?;
        let verified = self.check_database(target).and_then(|(hashes, captured)| {
            self.verify_blobs(&hashes)?;
            Ok(captured)
        });
        let captured = match verified {
            Ok(stamp) => stamp,
            Err(error) => {
                // Only replace a demonstrably broken file. Locking, permission
                // and I/O failures leave the existing recovery point intact.
                let invalid = match &error {
                    JobsError::Invalid(_) => true,
                    JobsError::Io(e) => e.kind() == ErrorKind::NotFound,
                    JobsError::Database(e) | JobsError::Storage(StorageError::Sqlite(e)) => {
                        matches!(
                            e.sqlite_error_code(),
                            Some(
                                rusqlite::ErrorCode::DatabaseCorrupt
                                    | rusqlite::ErrorCode::NotADatabase
                            )
                        )
                    }
                    _ => false,
                };
                if !invalid {
                    return Err(error);
                }
                tracing::warn!(path = %target.display(), %error, "unusable SQLite backup; staging a verified replacement");
                return Ok(false);
            }
        };
        validate_backup_target(target, true)?;
        let last = self
            .store
            .map(|s| s.maintenance_timestamps())
            .transpose()?
            .and_then(|times| times.last_backup_at);
        let Some(stamp) = captured.or(last) else {
            return Ok(false);
        };
        // The old scheduler only produced weekly files on the due Sunday.
        // A global clock from some other day in the week cannot attest one.
        let matches = if format == DAILY_FORMAT || captured.is_none() {
            stamp.date_naive() == slot
        } else {
            stamp.iso_week() == slot.iso_week()
        };
        if matches
            && last.is_none_or(|last| last < stamp)
            && let Some(store) = self.store
        {
            // Crash between rename and recording the clock: recover the
            // snapshot's original timestamp, never the time of a duplicate.
            store.set_last_backup_at(stamp)?;
        }
        Ok(matches)
    }

    fn check_database(&self, path: &Path) -> Result<(BTreeSet<String>, Option<DateTime<Utc>>)> {
        let mut db = sqlite::open_read_only(path, &self.config)?;
        if sqlite::quick_check(&db)? != ["ok"]
            || db.prepare("PRAGMA foreign_key_check")?.exists([])?
        {
            return Err(JobsError::Invalid(format!(
                "SQLite integrity check failed: {}",
                path.display()
            )));
        }
        for (name, migrations) in [
            ("jobs", crate::JOBS_MIGRATIONS),
            ("tasks", qsuite_storage::tasks::TASK_MIGRATIONS),
            ("factor", qsuite_factor_service::FACTOR_MIGRATIONS),
            ("backtest", qsuite_backtest_store::BACKTEST_MIGRATIONS),
        ] {
            if sqlite::validate_migrations(&mut db, name, migrations)? == 0 {
                return Err(JobsError::Invalid(format!(
                    "missing {name} schema: {}",
                    path.display()
                )));
            }
        }
        let core_tables: u32 = db.query_row(
            "SELECT COUNT(*) FROM sqlite_schema
             WHERE type='table' AND name IN ('settings', 'tasks', 'factors')",
            [],
            |row| row.get(0),
        )?;
        if core_tables != 3 {
            return Err(JobsError::Invalid(format!(
                "missing core tables: {}",
                path.display()
            )));
        }
        let captured = db
            .query_row(
                "SELECT json_extract(value_json, '$.pending_backups.attempted_at')
             FROM settings WHERE key='storage_maintenance_state'",
                [],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten()
            .map(|value| value.parse::<DateTime<Utc>>())
            .transpose()
            .map_err(|e| JobsError::Invalid(format!("invalid backup timestamp: {e}")))?;
        Ok((active_blob_hashes_in(&db)?, captured))
    }

    fn publish_one(&self, path: &Path, copy: Option<&Path>) -> Result<()> {
        let dir = backup_parent(path);
        let allocation = match copy {
            Some(source) => Allocation::StageCopy(fs::metadata(source)?.len()),
            None => Allocation::Vacuum,
        };
        self.space.check(dir, allocation)?;
        let stage = tempfile::Builder::new()
            .prefix(STAGE_PREFIX)
            .tempdir_in(dir)?;
        let tmp = staged_backup(&stage);
        if let Some(source) = copy {
            self.copy_checked(source, stage.path(), &mut fs::File::create_new(&tmp)?)?;
        } else {
            self.space.vacuum(&mut self.source()?, &tmp)?;
        }
        self.space.check(dir, Allocation::Remaining(0))?;
        let (hashes, _) = self.check_database(&tmp)?;
        if copy.is_some() {
            // The copied point might reference objects no longer in live CAS.
            self.verify_blobs(&hashes)?;
        } else {
            self.sync_blobs(&hashes)?;
        }
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644))?;
        sync_file_for_path(&fs::File::open(&tmp)?, &tmp)?;
        self.space.check(dir, Allocation::Remaining(0))?;
        validate_backup_target(path, true)?;
        fs::rename(&tmp, path)?;
        sync_dir_for_path(dir)?;
        Ok(())
    }

    fn copy_checked(&self, source: &Path, dir: &Path, output: &mut fs::File) -> Result<()> {
        let mut input = fs::File::open(source)?;
        let mut remaining = input.metadata()?.len();
        self.space.check(dir, Allocation::Remaining(remaining))?;
        while remaining > 0 {
            let chunk = remaining.min(16 * 1024 * 1024);
            if io::copy(&mut (&mut input).take(chunk), output)? != chunk {
                return Err(io::Error::from(ErrorKind::UnexpectedEof).into());
            }
            remaining -= chunk;
            self.space.check(dir, Allocation::Remaining(remaining))?;
        }
        Ok(())
    }

    fn verify_blobs(&self, hashes: &BTreeSet<String>) -> Result<()> {
        let root = self.layout.backup_blobs_dir();
        for hash in hashes {
            verify_file(&blobs::blob_path(&root, hash)?, hash)?;
        }
        Ok(())
    }

    fn sync_blobs(&self, hashes: &BTreeSet<String>) -> Result<()> {
        let root = self.layout.backup_blobs_dir();
        ensure_dir(&root, 0o700)?;
        for hash in hashes {
            let src = self.layout.blob_path(hash)?;
            let dst = blobs::blob_path(&root, hash)?;
            let meta = fs::symlink_metadata(&src)?;
            if !meta.is_file() {
                return Err(JobsError::Invalid(format!(
                    "not a regular source blob: {}",
                    src.display()
                )));
            }
            if dst.try_exists()? {
                match verify_file(&dst, hash) {
                    Ok(()) => continue,
                    Err(JobsError::Invalid(_)) => {}
                    Err(error) => return Err(error),
                }
            }
            verify_file(&src, hash)?;
            let shard = backup_parent(&dst);
            if !shard.try_exists()? {
                self.space.check(&root, Allocation::Remaining(1))?;
                ensure_dir(shard, 0o700)?;
            }
            self.space.check(shard, Allocation::Remaining(0))?;
            if fs::hard_link(&src, &dst).is_ok() {
                sync_dir_for_path(shard)?;
            } else {
                self.space.check(shard, Allocation::Remaining(meta.len()))?;
                atomic_write_file(&dst, |file| {
                    self.copy_checked(&src, shard, file)
                        .map_err(io::Error::other)
                })?;
            }
            verify_file(&dst, hash)?;
            self.space.check(shard, Allocation::Remaining(0))?;
        }
        Ok(())
    }
}

fn verify_file(path: &Path, hash: &str) -> Result<()> {
    if !fs::symlink_metadata(path)?.is_file() {
        return Err(JobsError::Invalid(format!(
            "not a regular backup blob: {}",
            path.display()
        )));
    }
    let mut hasher = Sha256::new();
    io::copy(&mut fs::File::open(path)?, &mut hasher)?;
    if format!("{:x}", hasher.finalize()) != hash {
        return Err(JobsError::Invalid(format!(
            "blob SHA-256 mismatch: {}",
            path.display()
        )));
    }
    Ok(())
}

const STAGE_PREFIX: &str = ".backup.managed.";

fn generated_name(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric())
    })
}

// The managed lock excludes a live owner. Never recursively delete an unknown
// directory, a manual --dest stage, or anything with unexpected contents.
fn clean_interrupted_stage(dir: &Path) -> Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir()
            || !generated_name(&entry.file_name().to_string_lossy(), STAGE_PREFIX)
        {
            continue;
        }
        let files = fs::read_dir(entry.path())?.collect::<io::Result<Vec<_>>>()?;
        if files.iter().all(|file| {
            let name = file.file_name();
            let name = name.to_string_lossy();
            (name == "qsuite.db"
                || generated_name(name.strip_suffix("-journal").unwrap_or(&name), ".vacuum."))
                && file.file_type().is_ok_and(|t| t.is_file())
        }) {
            for file in files {
                fs::remove_file(file.path())?;
            }
            fs::remove_dir(entry.path())?;
        }
    }
    Ok(())
}
