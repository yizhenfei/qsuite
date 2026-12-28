use std::{
    io::ErrorKind,
    path::{Component, Path, PathBuf},
};

use serde::Serialize;

use crate::{Result, StorageError, fs};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathSource {
    Cli,
    Env,
    Config,
    Derived,
}

impl std::fmt::Display for PathSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cli => "cli",
            Self::Env => "env",
            Self::Config => "config",
            Self::Derived => "derived",
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageLayout {
    pub config_path: Option<PathBuf>,
    pub config_source: Option<PathSource>,
    pub home_dir: PathBuf,
    pub home_source: PathSource,
    pub market_dir: PathBuf,
    pub market_source: PathSource,
    pub market_read_only: bool,
    pub log_dir: PathBuf,
    pub log_source: PathSource,
    pub cache_dir: PathBuf,
    pub cache_source: PathSource,
    pub backup_dir: PathBuf,
    pub backup_source: PathSource,
}

impl StorageLayout {
    pub fn new(home_dir: PathBuf, home_source: PathSource) -> Self {
        Self {
            config_path: None,
            config_source: None,
            market_dir: home_dir.join("market"),
            market_source: PathSource::Derived,
            market_read_only: false,
            log_dir: home_dir.join("logs"),
            log_source: PathSource::Derived,
            cache_dir: home_dir.join("cache"),
            cache_source: PathSource::Derived,
            backup_dir: home_dir.join("backups"),
            backup_source: PathSource::Derived,
            home_dir,
            home_source,
        }
    }

    /// Fails before creating an empty unified database when legacy split databases exist.
    pub fn check_no_legacy_split_dbs(&self) -> Result<()> {
        let db_path = self.db_path();
        if db_path
            .try_exists()
            .map_err(|err| StorageError::io("inspect database path", &db_path, err))?
        {
            return Ok(());
        }
        let legacy_names = ["factors.db", "jobs.db", "backtest.db"];
        let mut found = Vec::new();
        for dir in [self.db_dir(), self.home_dir.clone()] {
            for name in legacy_names {
                let path = dir.join(name);
                if path
                    .try_exists()
                    .map_err(|err| StorageError::io("inspect database path", &path, err))?
                {
                    found.push(path);
                }
            }
        }
        if !found.is_empty() {
            let list = found
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(StorageError::LegacySplitDatabases(format!(
                "legacy split database(s) detected ({list}) without unified {}; export and verify with the last version supporting split-DB migration, then upgrade a copy",
                self.db_path().display()
            )));
        }
        Ok(())
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        self.validate_writable_dirs()?;
        fs::ensure_dir(&self.home_dir, 0o750)?;
        for (dir, mode) in self.writable_dirs() {
            fs::ensure_dir(&dir, mode)?;
        }
        if !self.market_read_only {
            fs::ensure_dir(&self.market_manifest_history_dir(), 0o750)?;
        }
        Ok(())
    }

    fn writable_dirs(&self) -> [(PathBuf, u32); 9] {
        [
            (self.backup_dir.clone(), 0o700),
            (self.backup_daily_dir(), 0o700),
            (self.backup_weekly_dir(), 0o700),
            (self.backup_blobs_dir(), 0o700),
            (self.db_dir(), 0o750),
            (self.blobs_dir(), 0o750),
            (self.log_dir.clone(), 0o750),
            (self.tasks_logs_dir(), 0o750),
            (self.cache_dir.clone(), 0o750),
        ]
    }

    pub(crate) fn validate_writable_dirs(&self) -> Result<()> {
        if !self.market_read_only {
            return Ok(());
        }
        let market = resolve_dir(&self.market_dir, |_| Ok(()))?;
        for (dir, allow_ancestor) in std::iter::once((self.home_dir.clone(), true)).chain(
            self.writable_dirs()
                .into_iter()
                .map(|(dir, _)| (dir, false)),
        ) {
            let overlap = || StorageError::ReadOnlyMarketOverlap {
                path: dir.clone(),
                market: self.market_dir.clone(),
            };
            let resolved = resolve_dir(&dir, |missing| {
                if missing.starts_with(&market) {
                    return Err(overlap());
                }
                Ok(())
            })?;
            if resolved.starts_with(&market) || (!allow_ancestor && market.starts_with(&resolved)) {
                return Err(overlap());
            }
        }
        Ok(())
    }

    pub fn require_writable_market(&self) -> Result<()> {
        if self.market_read_only {
            return Err(StorageError::ReadOnlyMarket(self.market_dir.clone()));
        }
        Ok(())
    }

    pub fn lock_file(&self) -> PathBuf {
        self.home_dir.join("qsuited.lock")
    }

    pub fn db_dir(&self) -> PathBuf {
        self.home_dir.join("db")
    }

    pub fn db_path(&self) -> PathBuf {
        self.db_dir().join("qsuite.db")
    }

    pub fn market_dir(&self) -> PathBuf {
        self.market_dir.clone()
    }

    pub fn market_manifest_history_dir(&self) -> PathBuf {
        self.market_dir.join("manifest.history")
    }

    pub fn crypto_market_dir(&self) -> PathBuf {
        self.market_dir.join("crypto")
    }

    pub fn crypto_manifest_history_dir(&self) -> PathBuf {
        self.crypto_market_dir().join("manifest.history")
    }

    pub fn blobs_dir(&self) -> PathBuf {
        self.home_dir.join("blobs")
    }

    pub fn blob_path(&self, sha256: &str) -> Result<PathBuf> {
        crate::blobs::blob_path(&self.blobs_dir(), sha256)
    }

    pub fn backup_blobs_dir(&self) -> PathBuf {
        self.backup_dir.join("blobs")
    }

    /// Check at the point of use. An operator must still be able to start a
    /// misconfigured instance, inspect it and correct the storage layout.
    pub fn check_backup_isolation(&self) -> Result<()> {
        let resolve = |path: &Path| resolve_dir(path, |_| Ok(()));
        let live = resolve(&self.blobs_dir())?;
        let database = resolve(&self.db_dir())?;
        let managed = resolve(&self.backup_dir)?;
        for source in [&live, &database] {
            if managed.starts_with(source) {
                return Err(StorageError::BackupOverlap(managed, source.clone()));
            }
        }
        let mut roots = vec![live, database];
        for dir in [
            self.backup_blobs_dir(),
            self.backup_daily_dir(),
            self.backup_weekly_dir(),
            self.backup_archive_dir(),
        ] {
            let real = resolve(&dir)?;
            for other in &roots {
                if real.starts_with(other)
                    || other.starts_with(&real)
                    || same_directory(&real, other)?
                {
                    return Err(StorageError::BackupOverlap(real, other.clone()));
                }
            }
            roots.push(real);
        }
        Ok(())
    }

    pub fn backup_archive_dir(&self) -> PathBuf {
        self.backup_dir.join("archive")
    }

    pub fn tasks_logs_dir(&self) -> PathBuf {
        self.log_dir.join("tasks")
    }

    pub fn task_log_dir(&self, task_id: i64) -> PathBuf {
        self.tasks_logs_dir().join(task_id.to_string())
    }

    pub fn task_log_path(&self, task_id: i64) -> PathBuf {
        self.task_log_dir(task_id).join("run.log")
    }

    pub fn daemon_file_log_enabled(&self) -> bool {
        self.log_source != PathSource::Derived
    }

    pub fn local_worker_config_path(&self) -> PathBuf {
        self.cache_dir.join("local-qworker.toml")
    }

    pub fn strategy_build_cache_dir(&self) -> PathBuf {
        self.cache_dir.join("strategy-build")
    }

    pub fn strategies_cache_dir(&self) -> PathBuf {
        self.cache_dir.join("strategies")
    }

    pub fn worker_plugins_cache_dir(&self) -> PathBuf {
        self.cache_dir.join("worker-plugins")
    }

    pub fn backup_daily_dir(&self) -> PathBuf {
        self.backup_dir.join("daily")
    }

    pub fn backup_weekly_dir(&self) -> PathBuf {
        self.backup_dir.join("weekly")
    }
}

// Canonical paths catch symlinks. Bind mounts can expose the same inode
// through unrelated absolute paths. A not-yet-created directory has no inode.
fn same_directory(left: &Path, right: &Path) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let identity = |path: &Path| match std::fs::metadata(path) {
            Ok(meta) if meta.is_dir() => Ok(Some((meta.dev(), meta.ino()))),
            Ok(_) => Err(StorageError::InvalidInput("expected a storage directory")),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(StorageError::io("inspect storage directory", path, e)),
        };
        if let (Some(a), Some(b)) = (identity(left)?, identity(right)?) {
            return Ok(a == b);
        }
    }
    Ok(false)
}

fn resolve_dir(path: &Path, check_missing: impl Fn(&Path) -> Result<()>) -> Result<PathBuf> {
    let absolute = std::path::absolute(path)
        .map_err(|err| StorageError::io("resolve storage directory", path, err))?;
    let mut resolved = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::Normal(name) => {
                resolved.push(name);
                match std::fs::symlink_metadata(&resolved) {
                    Ok(_) => {
                        resolved = resolved.canonicalize().map_err(|err| {
                            StorageError::io("resolve storage directory", &resolved, err)
                        })?;
                    }
                    Err(err) if err.kind() == ErrorKind::NotFound => check_missing(&resolved)?,
                    Err(err) => {
                        return Err(StorageError::io(
                            "inspect storage directory",
                            &resolved,
                            err,
                        ));
                    }
                }
            }
            Component::ParentDir => {
                resolved.pop();
            }
            _ => resolved.push(component),
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_creates_only_required_directories() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let mut layout = StorageLayout::new(home.clone(), PathSource::Cli);
        layout.backup_dir = dir.path().join("external/backups");
        layout.log_dir = dir.path().join("external/logs");

        layout.ensure_dirs().unwrap();
        layout.ensure_dirs().unwrap();
        for relative in ["db", "market/manifest.history", "blobs", "cache"] {
            assert!(home.join(relative).is_dir(), "{relative}");
        }
        assert!(!home.join("market/patches").exists());
        assert!(dir.path().join("external/backups/daily").is_dir());
        assert!(dir.path().join("external/backups/weekly").is_dir());
        assert!(dir.path().join("external/logs").is_dir());
        assert_eq!(layout.db_path(), home.join("db/qsuite.db"));
        assert!(!home.join("artifacts").exists());
        assert!(!home.join("jobs").exists());
        assert!(dir.path().join("external/backups/blobs").is_dir());
        assert!(dir.path().join("external/logs/tasks").is_dir());
        assert_eq!(
            layout.task_log_path(42),
            dir.path().join("external/logs/tasks/42/run.log")
        );
        assert!(!layout.daemon_file_log_enabled());
        layout.log_source = PathSource::Config;
        assert!(layout.daemon_file_log_enabled());
        assert_eq!(
            layout.local_worker_config_path(),
            home.join("cache/local-qworker.toml")
        );
        assert!(!layout.strategies_cache_dir().exists());
        assert!(!layout.strategy_build_cache_dir().exists());
        assert!(!layout.lock_file().exists());
        assert!(!layout.db_path().exists());
        assert!(!layout.task_log_dir(42).exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            for dir in [
                &layout.backup_dir,
                &layout.backup_daily_dir(),
                &layout.backup_weekly_dir(),
                &layout.backup_blobs_dir(),
            ] {
                assert_eq!(
                    std::fs::metadata(dir).unwrap().permissions().mode() & 0o077,
                    0
                );
            }
        }
    }

    #[test]
    fn read_only_market_directories_are_left_uninitialized() {
        let root = tempfile::tempdir().unwrap();
        let mut layout = StorageLayout::new(root.path().join("home"), PathSource::Config);
        layout.market_read_only = true;

        layout.ensure_dirs().unwrap();
        assert!(layout.db_dir().is_dir());
        assert!(layout.backup_dir.is_dir());
        assert!(!layout.market_dir.exists());
        assert!(matches!(
            layout.require_writable_market(),
            Err(StorageError::ReadOnlyMarket(path)) if path == layout.market_dir
        ));

        std::fs::create_dir(&layout.market_dir).unwrap();
        layout.ensure_dirs().unwrap();
        assert_eq!(std::fs::read_dir(&layout.market_dir).unwrap().count(), 0);
    }

    #[test]
    fn read_only_market_rejects_overlapping_writable_directories_before_creating_any() {
        let root = tempfile::tempdir().unwrap();
        let mut layout = StorageLayout::new(root.path().join("home"), PathSource::Config);
        layout.market_dir = root.path().join("market");
        layout.market_read_only = true;
        std::fs::create_dir(&layout.market_dir).unwrap();

        for path in [
            layout.market_dir.clone(),
            layout.market_dir.join("logs"),
            root.path().join("market/../market/logs"),
            root.path().join("market/missing/../../elsewhere"),
            root.path().to_path_buf(),
        ] {
            layout.log_dir = path;
            assert!(matches!(
                layout.ensure_dirs(),
                Err(StorageError::ReadOnlyMarketOverlap { .. })
            ));
            assert!(!layout.home_dir.exists());
            assert_eq!(std::fs::read_dir(&layout.market_dir).unwrap().count(), 0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn read_only_market_rejects_symlinked_writable_directories() {
        let root = tempfile::tempdir().unwrap();
        let mut layout = StorageLayout::new(root.path().join("home"), PathSource::Config);
        layout.market_dir = root.path().join("market");
        layout.market_read_only = true;
        std::fs::create_dir(&layout.market_dir).unwrap();
        let alias = root.path().join("alias");
        std::os::unix::fs::symlink(&layout.market_dir, &alias).unwrap();
        layout.cache_dir = alias.join("cache");

        assert!(matches!(
            layout.ensure_dirs(),
            Err(StorageError::ReadOnlyMarketOverlap { .. })
        ));
        assert!(!layout.home_dir.exists());
        assert_eq!(std::fs::read_dir(&layout.market_dir).unwrap().count(), 0);
    }
}
