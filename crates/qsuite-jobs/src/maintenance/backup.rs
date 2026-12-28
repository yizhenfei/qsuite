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
    fs::{ensure_dir, sync_dir_for_path, sync_file_for_path},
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
    prune_backup_blobs,
    release::Protection,
    rotate_backups, staged_backup,
    staging::{self, Owner},
    validate_backup_target,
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
        let db_lock = database_lock(self.layout)?;
        self.layout.check_backup_isolation()?;
        let lock = backup_lock(self.layout)?;
        let owner = Owner::new(&db_lock, &lock)?;
        owner.recheck(self.layout)?;
        let protection = Protection::load(self.layout, &self.config)?;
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
        for tier in [&daily, &weekly] {
            staging::reclaim(self.layout, owner, &tier.dir)?;
        }
        let mut tiers = Vec::new();
        for (tier, other, date) in [(&daily, &weekly, due.daily), (&weekly, &daily, due.weekly)] {
            if let Some(date) = date {
                ensure_dir(&tier.dir, 0o700)?;
                validate_backup_target(&tier.target(date), true)?;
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
                owner.recheck(self.layout)?;
                protection.recheck(self.layout)?;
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
                self.publish_one(
                    &target,
                    source,
                    owner,
                    &protection,
                    (!scheduled).then_some(due),
                )
                .map_err(|error| JobsError::External(format!("{}: {error}", target.display())))?;
                if !published {
                    if let Some(store) = self.store {
                        store.set_last_backup_at(self.now)?;
                    } else if let Err(error) = Store::open(self.layout, self.settings, false)
                        .and_then(|store| store.set_last_backup_at(self.now))
                    {
                        // An offline CLI may run alongside a busy writer.
                        tracing::warn!(%error, "could not record SQLite backup time");
                    }
                    published = true;
                }
                break;
            }
            completed.push((tier, date, target));
        }
        // Never count hypothetical pruning as free space, or remove a recovery
        // point while another tier is still being written.
        for (tier, date, target) in &completed {
            let expired = expired_backups(tier, target, *date)?;
            owner.recheck(self.layout)?;
            protection.recheck(self.layout)?;
            rotate_backups(&tier.dir, expired)?;
        }
        owner.recheck(self.layout)?;
        prune_backup_blobs(self.layout, &self.config, &protection)?;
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

    fn publish_one(
        &self,
        path: &Path,
        copy: Option<&Path>,
        owner: Owner,
        protection: &Protection,
        manual: Option<PendingBackups>,
    ) -> Result<()> {
        let dir = backup_parent(path);
        let allocation = match copy {
            Some(source) => Allocation::StageCopy(fs::metadata(source)?.len()),
            None => Allocation::Vacuum,
        };
        self.space.check(dir, allocation)?;
        owner.recheck(self.layout)?;
        protection.recheck(self.layout)?;
        let stage = tempfile::Builder::new()
            .prefix(staging::STAGE)
            .tempdir_in(dir)?;
        let tmp = staged_backup(&stage);
        let mut receipt = None;
        if let Some(source) = copy {
            let mut output = fs::File::create_new(&tmp)?;
            receipt = Some(staging::claim(owner, dir, &tmp, &output, None)?);
            self.copy_checked(source, stage.path(), &mut output)?;
        } else {
            self.space.vacuum(&mut self.source()?, &tmp, |path, file| {
                receipt = Some(staging::claim(owner, dir, path, file, None)?);
                Ok(())
            })?;
            // CLI backup does not write scheduling intent to the live DB.
            // Stamp its private copy so an earlier deferred attempt cannot
            // invalidate this capture. Sibling copies stay byte-identical.
            if let Some(mut intent) = manual {
                self.space.check(dir, Allocation::Remaining(0))?;
                intent.attempted_at = Some(self.now);
                let db = sqlite::open_foreign_keys_connection(&tmp)?;
                db.pragma_update(None, "journal_mode", "MEMORY")?;
                db.execute(
                    "INSERT INTO settings(key,value_json,updated_at)
                     VALUES('storage_maintenance_state',json_object('pending_backups',json(?1)),?2)
                     ON CONFLICT(key) DO UPDATE SET
                     value_json=json_set(value_json,'$.pending_backups',json(?1)),updated_at=?2",
                    [serde_json::to_string(&intent)?, self.now.to_rfc3339()],
                )?;
            }
        }
        self.space.check(dir, Allocation::Remaining(0))?;
        let (hashes, _) = self.check_database(&tmp)?;
        if copy.is_some() {
            // The copied point might reference objects no longer in live CAS.
            self.verify_blobs(&hashes)?;
        } else {
            self.sync_blobs(&hashes, owner, dir)?;
        }
        fs::set_permissions(&tmp, fs::Permissions::from_mode(0o644))?;
        sync_file_for_path(&fs::File::open(&tmp)?, &tmp)?;
        self.space.check(dir, Allocation::Remaining(0))?;
        owner.recheck(self.layout)?;
        protection.recheck(self.layout)?;
        validate_backup_target(path, true)?;
        fs::rename(&tmp, path)?;
        drop(receipt);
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

    fn sync_blobs(&self, hashes: &BTreeSet<String>, owner: Owner, tier: &Path) -> Result<()> {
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
            let shard = backup_parent(&dst);
            if shard.try_exists()? && !fs::symlink_metadata(shard)?.is_dir() {
                return Err(JobsError::Invalid(format!(
                    "unsafe backup shard {}",
                    shard.display()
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
            if !shard.try_exists()? {
                self.space.check(&root, Allocation::Remaining(1))?;
                ensure_dir(shard, 0o700)?;
            }
            self.space.check(shard, Allocation::Remaining(0))?;
            owner.recheck(self.layout)?;
            self.layout.check_backup_isolation()?;
            if fs::hard_link(&src, &dst).is_ok() {
                sync_dir_for_path(shard)?;
            } else {
                self.space.check(shard, Allocation::Remaining(meta.len()))?;
                self.space.check(tier, Allocation::Receipt)?;
                let mut temp = tempfile::Builder::new()
                    .prefix(&format!(".tmp.{hash}."))
                    .tempfile_in(shard)?;
                let receipt = staging::claim(owner, tier, temp.path(), temp.as_file(), Some(hash))?;
                self.copy_checked(&src, shard, temp.as_file_mut())?;
                sync_file_for_path(temp.as_file(), temp.path())?;
                verify_file(temp.path(), hash)?;
                owner.recheck(self.layout)?;
                self.layout.check_backup_isolation()?;
                temp.persist(&dst).map_err(|e| e.error)?;
                drop(receipt);
                sync_dir_for_path(shard)?;
            }
            verify_file(&dst, hash)?;
            self.space.check(shard, Allocation::Remaining(0))?;
        }
        Ok(())
    }
}

pub(super) fn verify_file(path: &Path, hash: &str) -> Result<()> {
    if !fs::symlink_metadata(backup_parent(path))?.is_dir()
        || !fs::symlink_metadata(path)?.is_file()
    {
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
