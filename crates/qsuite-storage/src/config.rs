use std::env;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

use serde::{Deserialize, Deserializer, de::DeserializeOwned};

use crate::{PathSource, Result, StorageError, StorageLayout, error::require_path, fs};

#[cfg(target_os = "macos")]
const SYSTEM_CONFIG: &str = "/usr/local/etc/qsuite/qsuited.toml";
#[cfg(not(target_os = "macos"))]
const SYSTEM_CONFIG: &str = "/etc/qsuite/qsuited.toml";

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PathsConfig {
    pub home_dir: Option<PathBuf>,
    pub log_dir: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub backup_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LightgbmConfig {
    pub library_path: Option<PathBuf>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageSettings {
    pub sqlite_busy_timeout_ms: u64,
    pub sqlite_cache_size_kb: u32,
    #[serde(deserialize_with = "bounded_u8::<_, 23>")]
    pub maintenance_hour_utc: u8,
    pub quick_check_interval_days: u64,
    pub backup_enabled: bool,
    pub backup_keep_daily: usize,
    pub backup_keep_weekly: usize,
    pub job_log_max_bytes: u64,
    pub job_log_compress_after_days: u64,
    pub job_log_retain_days: u64,
    pub market_snapshots_keep: usize,
    pub disk_warn_free_bytes: u64,
    #[serde(deserialize_with = "bounded_u8::<_, 100>")]
    pub disk_warn_free_percent: u8,
}

impl Default for StorageSettings {
    fn default() -> Self {
        Self {
            sqlite_busy_timeout_ms: 10_000,
            sqlite_cache_size_kb: 65_536,
            maintenance_hour_utc: 19,
            quick_check_interval_days: 7,
            backup_enabled: true,
            backup_keep_daily: 7,
            backup_keep_weekly: 4,
            job_log_max_bytes: 50 * 1024 * 1024,
            job_log_compress_after_days: 3,
            job_log_retain_days: 90,
            market_snapshots_keep: 5,
            disk_warn_free_bytes: 10 * 1024 * 1024 * 1024,
            disk_warn_free_percent: 15,
        }
    }
}

fn bounded_u8<'de, D: Deserializer<'de>, const MAX: u8>(
    de: D,
) -> std::result::Result<u8, D::Error> {
    let value = u8::deserialize(de)?;
    if value > MAX {
        return Err(serde::de::Error::custom(format_args!("expected 0..={MAX}")));
    }
    Ok(value)
}

#[derive(Default, Deserialize)]
#[serde(default)]
struct SharedConfig {
    paths: PathsConfig,
    storage: StorageSettings,
    lightgbm: LightgbmConfig,
}

pub fn load<T: DeserializeOwned + Default>(
    cli_config: Option<PathBuf>,
) -> Result<(T, Option<PathBuf>)> {
    let explicit = cli_config.or_else(|| env::var_os("QSUITE_CONFIG").map(PathBuf::from));
    let defaults = env::home_dir()
        .filter(|home| !home.as_os_str().is_empty())
        .map(|home| home.join(".config/qsuite/qsuited.toml"))
        .into_iter()
        .chain([PathBuf::from(SYSTEM_CONFIG)]);
    load_from(explicit, defaults)
}

fn load_from<T: DeserializeOwned + Default>(
    explicit: Option<PathBuf>,
    defaults: impl IntoIterator<Item = PathBuf>,
) -> Result<(T, Option<PathBuf>)> {
    if let Some(path) = explicit {
        require_path(&path, "--config or QSUITE_CONFIG")?;
        let file =
            open_config(&path).map_err(|err| StorageError::io("open configuration", &path, err))?;
        return Ok((read_config(file, &path)?, Some(path)));
    }

    for path in defaults {
        match open_config(&path) {
            Ok(file) => return Ok((read_config(file, &path)?, Some(path))),
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(StorageError::io("open configuration", &path, err)),
        }
    }
    Ok((T::default(), None))
}

fn open_config(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    options.open(path)
}

fn read_config<T: DeserializeOwned>(mut file: File, path: &Path) -> Result<T> {
    let metadata = file
        .metadata()
        .map_err(|err| StorageError::io("inspect configuration", path, err))?;
    if !metadata.is_file() {
        let err = io::Error::new(
            io::ErrorKind::InvalidInput,
            "configuration must be a regular file",
        );
        return Err(StorageError::io("read configuration", path, err));
    }
    if let Some(warning) = fs::config_permission_warning(path, &metadata) {
        eprintln!("{warning}");
    }

    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .map_err(|err| StorageError::io("read configuration", path, err))?;
    toml::from_str(&raw).map_err(|error| {
        let location = error
            .span()
            .and_then(|span| raw.get(..span.start))
            .map(|prefix| {
                let line = prefix.bytes().filter(|&byte| byte == b'\n').count() + 1;
                let column = prefix
                    .rsplit('\n')
                    .next()
                    .unwrap_or_default()
                    .chars()
                    .count()
                    + 1;
                format!(" at line {line}, column {column}")
            });
        StorageError::InvalidConfig {
            path: path.to_path_buf(),
            location: location.unwrap_or_default(),
        }
    })
}

pub fn resolve_layout(
    cli_home: Option<PathBuf>,
    config_path: Option<PathBuf>,
    paths: PathsConfig,
) -> Result<StorageLayout> {
    let env_home = env::var_os("QSUITE_HOME").map(PathBuf::from);
    resolve_layout_from(cli_home, env_home, config_path, paths)
}

fn resolve_layout_from(
    cli_home: Option<PathBuf>,
    env_home: Option<PathBuf>,
    config_path: Option<PathBuf>,
    paths: PathsConfig,
) -> Result<StorageLayout> {
    let config_dir = config_path.as_deref().and_then(Path::parent);
    let (home_dir, home_source) = match (cli_home, env_home, paths.home_dir) {
        (Some(home), _, _) => {
            require_path(&home, "--home")?;
            (home, PathSource::Cli)
        }
        (None, Some(home), _) => {
            require_path(&home, "QSUITE_HOME")?;
            (home, PathSource::Env)
        }
        (None, None, Some(home)) => (
            config_dir_path(home, config_dir, "[paths].home_dir")?,
            PathSource::Config,
        ),
        (None, None, None) => return Err(StorageError::MissingHomeDir),
    };

    let mut layout = StorageLayout::new(home_dir, home_source);
    for (configured, dir, source, setting) in [
        (
            paths.log_dir,
            &mut layout.log_dir,
            &mut layout.log_source,
            "[paths].log_dir",
        ),
        (
            paths.cache_dir,
            &mut layout.cache_dir,
            &mut layout.cache_source,
            "[paths].cache_dir",
        ),
        (
            paths.backup_dir,
            &mut layout.backup_dir,
            &mut layout.backup_source,
            "[paths].backup_dir",
        ),
    ] {
        if let Some(configured) = configured {
            *dir = config_dir_path(configured, config_dir, setting)?;
            *source = PathSource::Config;
        }
    }
    layout.config_path = config_path;
    Ok(layout)
}

fn config_dir_path(
    path: PathBuf,
    config_dir: Option<&Path>,
    setting: &'static str,
) -> Result<PathBuf> {
    require_path(&path, setting)?;
    Ok(match config_dir {
        Some(dir) if path.is_relative() => dir.join(path),
        _ => path,
    })
}

pub fn resolve(cli_config: Option<PathBuf>, cli_home: Option<PathBuf>) -> Result<StorageLayout> {
    resolve_with_settings(cli_config, cli_home).map(|(layout, _)| layout)
}

pub fn resolve_with_settings(
    cli_config: Option<PathBuf>,
    cli_home: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings)> {
    resolve_with_settings_and_lightgbm(cli_config, cli_home)
        .map(|(layout, settings, _)| (layout, settings))
}

pub fn resolve_with_settings_and_lightgbm(
    cli_config: Option<PathBuf>,
    cli_home: Option<PathBuf>,
) -> Result<(StorageLayout, StorageSettings, LightgbmConfig)> {
    let (config, path) = load::<SharedConfig>(cli_config)?;
    let layout = resolve_layout(cli_home, path, config.paths)?;
    Ok((layout, config.storage, config.lightgbm))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_discovery_uses_the_first_present_file() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user.toml");
        let system = dir.path().join("system.toml");
        let defaults = [user.clone(), system.clone()];
        let (_, path) = load_from::<SharedConfig>(None, defaults.clone()).unwrap();
        assert_eq!(path, None);

        std::fs::write(&system, "[paths]\nhome_dir = 'system-home'").unwrap();
        let (_, path) = load_from::<SharedConfig>(None, defaults.clone()).unwrap();
        assert_eq!(path, Some(system.clone()));

        std::fs::write(&user, "[paths]\nhome_dir = 'user-home'").unwrap();
        let (_, path) = load_from::<SharedConfig>(None, defaults.clone()).unwrap();
        assert_eq!(path, Some(user));
        let (_, path) = load_from::<SharedConfig>(Some(system.clone()), defaults.clone()).unwrap();
        assert_eq!(path, Some(system));
        assert!(load_from::<SharedConfig>(Some(dir.path().join("missing")), defaults).is_err());
    }

    #[test]
    fn home_resolution_tracks_priority_and_directory_overrides() {
        let config = PathBuf::from("configuration/qsuited.toml");
        let paths = PathsConfig {
            home_dir: Some("configured-home".into()),
            backup_dir: Some("configured-backups".into()),
            ..PathsConfig::default()
        };
        for (cli, env, expected, source) in [
            (
                Some("cli-home"),
                Some("env-home"),
                "cli-home",
                PathSource::Cli,
            ),
            (None, Some("env-home"), "env-home", PathSource::Env),
            (
                None,
                None,
                "configuration/configured-home",
                PathSource::Config,
            ),
        ] {
            let layout = resolve_layout_from(
                cli.map(PathBuf::from),
                env.map(PathBuf::from),
                Some(config.clone()),
                paths.clone(),
            )
            .unwrap();
            assert_eq!(layout.home_dir, Path::new(expected));
            assert_eq!(layout.home_source, source);
            assert_eq!(layout.cache_dir, Path::new(expected).join("cache"));
            assert_eq!(layout.cache_source, PathSource::Derived);
            assert_eq!(
                layout.backup_dir,
                Path::new("configuration/configured-backups")
            );
            assert_eq!(layout.backup_source, PathSource::Config);
            assert_eq!(layout.config_path, Some(config.clone()));
        }
        assert!(matches!(
            resolve_layout_from(None, None, None, PathsConfig::default()),
            Err(StorageError::MissingHomeDir)
        ));
        assert!(matches!(
            resolve_layout_from(Some(PathBuf::new()), None, None, paths),
            Err(StorageError::EmptyPath { .. })
        ));
    }

    #[test]
    fn cli_accepts_daemon_sections_and_checks_shared_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        std::fs::write(
            &path,
            "[server]\nbind = '127.0.0.1:7878'\n[storage]\nbackup_enabled = false",
        )
        .unwrap();
        let layout = resolve(Some(path.clone()), Some(dir.path().join("home"))).unwrap();
        assert_eq!(layout.home_dir, dir.path().join("home"));
        let (parsed, _) = load::<SharedConfig>(Some(path.clone())).unwrap();
        assert!(!parsed.storage.backup_enabled);
        assert_eq!(parsed.storage.sqlite_busy_timeout_ms, 10_000);

        for raw in [
            "[paths]\ndata_root = 'obsolete'",
            "[paths]\nhome_dir = 12",
            "[storage]\nbackup_enabld = false",
            "[storage]\nmaintenance_hour_utc = 24",
            "[storage]\ndisk_warn_free_percent = 101",
        ] {
            std::fs::write(&path, raw).unwrap();
            assert!(matches!(
                resolve(Some(path.clone()), Some("cli-home".into())),
                Err(StorageError::InvalidConfig { .. })
            ));
        }
    }

    #[test]
    fn strict_config_errors_do_not_retain_input() {
        #[derive(Default, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        struct DaemonConfig {}

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("qsuited.toml");
        for raw in [
            "secret_key_name = 'secret_value'",
            "secret_key_name = ['secret_value' unexpected]",
        ] {
            std::fs::write(&path, raw).unwrap();
            let err = load::<DaemonConfig>(Some(path.clone())).err().unwrap();
            assert!(matches!(err, StorageError::InvalidConfig { .. }));
            assert!(err.to_string().contains("line 1"));
            assert!(!err.to_string().contains("secret_"));
            assert!(!format!("{err:?}").contains("secret_"));
            assert!(std::error::Error::source(&err).is_none());
        }
    }
}
