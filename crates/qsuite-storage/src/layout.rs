use std::path::PathBuf;

use serde::Serialize;

use crate::{Result, fs};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathSource {
    Cli,
    Env,
    Config,
    Derived,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageLayout {
    pub config_path: Option<PathBuf>,
    pub home_dir: PathBuf,
    pub home_source: PathSource,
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
        fs::ensure_dir(&self.home_dir, 0o750)?;
        fs::ensure_dir(&self.backup_dir, 0o700)?;
        for dir in [
            &self.db_dir(),
            &self.market_manifest_history_dir(),
            &self.market_dir().join("patches"),
            &self.strategies_dir(),
            &self.factors_artifacts_dir(),
            &self.backtests_artifacts_dir(),
            &self.models_artifacts_dir(),
            &self.jobs_dir(),
            &self.log_dir,
            &self.cache_dir,
        ] {
            fs::ensure_dir(dir, 0o750)?;
        }
        for dir in [&self.backup_daily_dir(), &self.backup_weekly_dir()] {
            fs::ensure_dir(dir, 0o700)?;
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
        self.home_dir.join("market")
    }

    pub fn market_manifest_history_dir(&self) -> PathBuf {
        self.market_dir().join("manifest.history")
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
}
