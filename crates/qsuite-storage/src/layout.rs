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

    pub fn ensure_dirs(&self) -> Result<()> {
        self.validate_writable_dirs()?;
        fs::ensure_dir(&self.home_dir, 0o750)?;
        for (dir, mode) in self.writable_dirs() {
            fs::ensure_dir(&dir, mode)?;
        }
        if !self.market_read_only {
            fs::ensure_dir(&self.market_manifest_history_dir(), 0o750)?;
            fs::ensure_dir(&self.market_dir.join("patches"), 0o750)?;
        }
        Ok(())
    }

    fn writable_dirs(&self) -> [(PathBuf, u32); 11] {
        [
            (self.backup_dir.clone(), 0o700),
            (self.db_dir(), 0o750),
            (self.strategies_dir(), 0o750),
            (self.factors_artifacts_dir(), 0o750),
            (self.backtests_artifacts_dir(), 0o750),
            (self.models_artifacts_dir(), 0o750),
            (self.jobs_dir(), 0o750),
            (self.log_dir.clone(), 0o750),
            (self.cache_dir.clone(), 0o750),
            (self.backup_daily_dir(), 0o700),
            (self.backup_weekly_dir(), 0o700),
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

    pub fn artifacts_dir(&self) -> PathBuf {
        self.home_dir.join("artifacts")
    }

    pub fn strategies_dir(&self) -> PathBuf {
        self.artifacts_dir().join("strategies")
    }

    pub fn factors_artifacts_dir(&self) -> PathBuf {
        self.artifacts_dir().join("factors")
    }

    pub fn backtests_artifacts_dir(&self) -> PathBuf {
        self.artifacts_dir().join("backtests")
    }

    pub fn models_artifacts_dir(&self) -> PathBuf {
        self.artifacts_dir().join("models")
    }

    pub fn jobs_dir(&self) -> PathBuf {
        self.home_dir.join("jobs")
    }

    pub fn job_dir(&self, job_id: i64) -> PathBuf {
        self.jobs_dir().join(job_id.to_string())
    }

    pub fn job_config_path(&self, job_id: i64) -> PathBuf {
        self.job_dir(job_id).join("config.toml")
    }

    pub fn job_log_path(&self, job_id: i64) -> PathBuf {
        self.job_dir(job_id).join("run.log")
    }

    pub fn backup_daily_dir(&self) -> PathBuf {
        self.backup_dir.join("daily")
    }

    pub fn backup_weekly_dir(&self) -> PathBuf {
        self.backup_dir.join("weekly")
    }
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
        for relative in [
            "db",
            "market/manifest.history",
            "market/patches",
            "artifacts/strategies",
            "artifacts/factors",
            "artifacts/backtests",
            "artifacts/models",
            "jobs",
            "cache",
        ] {
            assert!(home.join(relative).is_dir(), "{relative}");
        }
        assert!(dir.path().join("external/backups/daily").is_dir());
        assert!(dir.path().join("external/backups/weekly").is_dir());
        assert!(dir.path().join("external/logs").is_dir());
        assert_eq!(layout.db_path(), home.join("db/qsuite.db"));
        assert_eq!(layout.job_config_path(42), home.join("jobs/42/config.toml"));
        assert_eq!(layout.job_log_path(42), home.join("jobs/42/run.log"));
        assert!(!layout.lock_file().exists());
        assert!(!layout.db_path().exists());
        assert!(!layout.job_dir(42).exists());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            for dir in [
                &layout.backup_dir,
                &layout.backup_daily_dir(),
                &layout.backup_weekly_dir(),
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
