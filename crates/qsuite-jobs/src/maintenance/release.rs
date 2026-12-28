//! The deployment exports into the mounted config directory's backups/.
//! Rollback replaces only the DB. Its dependencies must survive in live CAS.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{self, BufRead},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::SystemTime,
};

use qsuite_storage::{
    StorageLayout, config,
    sqlite::{self, SqliteConfig},
};

use super::{active_blob_hashes_in, backup::verify_file, require_no_sidecars};
use crate::{JobsError, Result};

type Files = BTreeMap<PathBuf, (u64, u64, u64, SystemTime)>;

fn invalid(path: &Path) -> JobsError {
    JobsError::Invalid(format!(
        "cannot verify pre-release backup ownership or contents at {}",
        path.display()
    ))
}

// Never walk ancestors of a data directory. Bind the compose root to the
// *active* qsuited.toml, with the same containment rule as rollback --db-path.
fn compose_root(layout: &StorageLayout) -> Result<Option<PathBuf>> {
    let Some(path) = &layout.config_path else {
        return Ok(None);
    };
    let dir = path.parent().ok_or_else(|| invalid(path))?;
    let deployed = dir.join("qsuited.toml");
    // An offline CLI can use another configuration next to the deployed
    // file. Never transfer protection between two different instances.
    if path != &deployed && !deployed.try_exists()? {
        return Ok(None);
    }
    let root = dir.canonicalize()?;
    let home = layout.home_dir.canonicalize()?;
    if !home.starts_with(&root) {
        if layout.home_dir.starts_with(dir) || root.join("release-history.jsonl").try_exists()? {
            return Err(invalid(path));
        }
        return Ok(None);
    }
    let current = config::resolve(Some(deployed.clone()))?;
    if path != &deployed
        && current.home_dir != layout.home_dir
        && current.home_dir.canonicalize()? != home
    {
        return Ok(None);
    }
    if home.starts_with(root.join("backups"))
        || layout
            .home_dir
            .strip_prefix(dir)
            .is_ok_and(|relative| root.join(relative) != home)
        || !fs::symlink_metadata(layout.db_dir())?.is_dir()
        || !fs::symlink_metadata(&deployed)?.is_file()
        || current.home_dir != layout.home_dir
        || current.backup_dir != layout.backup_dir
    {
        return Err(invalid(path));
    }
    Ok(Some(root))
}

fn is_release(name: &str) -> bool {
    name.starts_with("pre-release-") && name.ends_with(".db")
}

// Only the latest successful deployment can require an extant file. Historical
// ledger entries can outlive retention. Never open a path supplied by the ledger.
fn check_ledger(root: &Path, files: &Files) -> Result<()> {
    let ledger = root.join("release-history.jsonl");
    match fs::symlink_metadata(&ledger) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Ok(meta) if meta.is_file() => {}
        _ => return Err(invalid(&ledger)),
    }
    let mut latest = None;
    let file = fs::File::open(&ledger).map_err(|error| {
        JobsError::External(format!(
            "cannot read release ledger {}: {error}",
            ledger.display()
        ))
    })?;
    for line in io::BufReader::new(file).lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(&line).map_err(|_| invalid(&ledger))?;
        if value["result"] == "succeeded" {
            latest = Some(value);
        }
    }
    if let Some(entry) = latest
        && entry["action"] != "rollback"
        && entry["has_migration"] == true
        && !entry["pre_migration_backup"].is_null()
    {
        let path = Path::new(
            entry["pre_migration_backup"]
                .as_str()
                .ok_or_else(|| invalid(&ledger))?,
        );
        let name = path.file_name().ok_or_else(|| invalid(&ledger))?;
        if !path.parent().is_some_and(|p| p.ends_with("backups"))
            || !files.contains_key(&root.join("backups").join(name))
        {
            return Err(invalid(path));
        }
    }
    Ok(())
}

fn files(layout: &StorageLayout) -> Result<Files> {
    let compose = compose_root(layout)?;
    let mut roots = BTreeSet::from([layout.home_dir.join("backups")]);
    // Resolve a configured mirror separately from the deployment root. A
    // redirect must never make us follow a symlink at <compose>/backups.
    if layout.backup_dir.try_exists()? {
        roots.insert(layout.backup_dir.canonicalize()?);
    } else if fs::symlink_metadata(&layout.backup_dir).is_ok() {
        return Err(invalid(&layout.backup_dir));
    }
    if let Some(dir) = &compose {
        roots.insert(dir.join("backups"));
    }
    let mut files = Files::new();
    for root in roots {
        match fs::symlink_metadata(&root) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
            Ok(meta) if !meta.is_dir() => return Err(invalid(&root)),
            _ => {}
        }
        let entries = fs::read_dir(&root).map_err(|error| {
            JobsError::External(format!("cannot inspect {}: {error}", root.display()))
        })?;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if super::SQLITE_SIDECARS
                .iter()
                .any(|s| name.strip_suffix(s).is_some_and(is_release))
            {
                return Err(invalid(&entry.path()));
            }
            if !is_release(&name) {
                continue;
            }
            let meta = entry.metadata()?;
            if !meta.is_file() || meta.len() == 0 || meta.nlink() != 1 {
                return Err(invalid(&entry.path()));
            }
            files.insert(
                entry.path(),
                (meta.dev(), meta.ino(), meta.len(), meta.modified()?),
            );
        }
    }
    if let Some(dir) = compose {
        check_ledger(&dir, &files)?;
    }
    Ok(files)
}

pub(super) fn largest(layout: &StorageLayout) -> Result<u64> {
    Ok(files(layout)?
        .values()
        .map(|entry| entry.2)
        .max()
        .unwrap_or_default())
}

// Bind mounts need not share a canonical path. Include CAS shards so a
// redirected shard cannot make an otherwise separate root sweep live data.
fn directories(layout: &StorageLayout) -> Result<BTreeMap<PathBuf, (u64, u64)>> {
    layout.check_backup_isolation()?;
    let mut dirs = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for root in [
        layout.blobs_dir(),
        layout.backup_blobs_dir(),
        layout.backup_daily_dir(),
        layout.backup_weekly_dir(),
        layout.db_dir(),
    ] {
        let meta = match fs::symlink_metadata(&root) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            other => other?,
        };
        let id = (meta.dev(), meta.ino());
        if !meta.is_dir() || !seen.insert(id) {
            return Err(invalid(&root));
        }
        dirs.insert(root.clone(), id);
        if !root.ends_with("blobs") {
            continue;
        }
        let entries = fs::read_dir(&root).map_err(|error| {
            JobsError::External(format!("cannot inspect {}: {error}", root.display()))
        })?;
        for entry in entries {
            let entry = entry?;
            if !entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.len() == 2 && n.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                continue;
            }
            let meta = entry.metadata()?;
            let id = (meta.dev(), meta.ino());
            if !meta.is_dir() || !seen.insert(id) {
                return Err(invalid(&entry.path()));
            }
            dirs.insert(entry.path(), id);
        }
    }
    Ok(dirs)
}

pub(super) struct Protection {
    directories: BTreeMap<PathBuf, (u64, u64)>,
    files: Files,
    pub hashes: BTreeSet<String>,
}

impl Protection {
    pub(super) fn load(layout: &StorageLayout, config: &SqliteConfig) -> Result<Self> {
        let directories = directories(layout)?;
        let files = files(layout)?;
        let mut hashes = BTreeSet::new();
        for path in files.keys() {
            require_no_sidecars(path)?;
            let db = sqlite::open_read_only(path, config)?;
            if !db.table_exists(None, "schema_migrations")?
                || !db.table_exists(None, "factors")?
                || sqlite::quick_check(&db)? != ["ok"]
            {
                return Err(invalid(path));
            }
            hashes.extend(active_blob_hashes_in(&db)?);
        }
        for hash in &hashes {
            let path = layout.blob_path(hash)?;
            verify_file(&path, hash).map_err(|error| {
                JobsError::External(format!(
                    "pre-release dependency {}: {error}",
                    path.display()
                ))
            })?;
        }
        let protection = Self {
            directories,
            files,
            hashes,
        };
        protection.recheck(layout)?;
        Ok(protection)
    }

    pub(super) fn recheck(&self, layout: &StorageLayout) -> Result<()> {
        let current = directories(layout)?;
        if let Some((dir, _)) = self
            .directories
            .iter()
            .find(|(path, id)| current.get(*path) != Some(*id))
        {
            return Err(invalid(dir));
        }
        if files(layout)? != self.files {
            return Err(JobsError::Invalid(
                "pre-release backups changed during maintenance".into(),
            ));
        }
        Ok(())
    }
}
