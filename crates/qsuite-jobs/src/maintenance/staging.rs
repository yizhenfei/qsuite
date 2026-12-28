//! Interrupted managed copies are reclaimed before space admission. An
//! independent --dest export never creates a receipt. Both directory locks
//! must still belong to this layout when a receipt is used.
use std::{
    fs::{self, File, Metadata},
    io,
    os::unix::fs::MetadataExt,
    path::Path,
    time::SystemTime,
};

use qsuite_storage::{StorageLayout, blobs, fs::sync_dir_for_path};
use serde::{Deserialize, Serialize};
use tempfile::{Builder, NamedTempFile};

use super::backup_parent;
use crate::Result;

type Id = (u64, u64);
fn id(meta: &Metadata) -> Id {
    (meta.dev(), meta.ino())
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Owner {
    database: Id,
    lock: Id,
}

impl Owner {
    pub(super) fn new(database: &File, lock: &File) -> Result<Self> {
        Ok(Self {
            database: id(&database.metadata()?),
            lock: id(&lock.metadata()?),
        })
    }

    pub(super) fn recheck(self, layout: &StorageLayout) -> Result<()> {
        let lock = fs::symlink_metadata(layout.backup_dir.join(".backup.lock"))?;
        if !lock.is_file()
            || self.lock != id(&lock)
            || self.database != id(&fs::metadata(layout.db_dir())?)
        {
            return Err(io::Error::other("backup lock directory changed").into());
        }
        Ok(())
    }
}

pub(super) const STAGE: &str = ".backup.managed.";
const RECEIPT: &str = ".backup-owner.";

#[derive(Deserialize, Serialize)]
struct Receipt {
    owner: Owner,
    directory: Id,
    file: Id,
    birth: Option<SystemTime>,
    name: String,
    // None for a database. A hash determines the only permitted CAS shard.
    hash: Option<String>,
}

fn generated(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|s| s.len() == 6 && s.bytes().all(|b| b.is_ascii_alphanumeric()))
}

// Keep a receipt on the tier volume only while its data file is private.
// Sync before writing any payload. In particular no user path is serialized.
pub(super) fn claim(
    owner: Owner,
    tier: &Path,
    path: &Path,
    file: &File,
    hash: Option<&str>,
) -> io::Result<NamedTempFile> {
    let meta = file.metadata()?;
    let receipt = Receipt {
        owner,
        directory: id(&fs::symlink_metadata(backup_parent(path))?),
        file: id(&meta),
        birth: meta.created().ok(),
        name: if hash.is_some() {
            path.file_name()
                .ok_or_else(|| io::Error::other("missing staged CAS name"))?
                .to_string_lossy()
                .into_owned()
        } else {
            path.strip_prefix(tier)
                .map_err(io::Error::other)?
                .to_string_lossy()
                .into_owned()
        },
        hash: hash.map(str::to_owned),
    };
    let mut marker = Builder::new().prefix(RECEIPT).tempfile_in(tier)?;
    serde_json::to_writer(&mut marker, &receipt)?;
    marker.as_file().sync_all()?;
    sync_dir_for_path(tier)?;
    Ok(marker)
}

fn matches(meta: &Metadata, receipt: &Receipt) -> bool {
    meta.is_file()
        && meta.nlink() == 1
        && id(meta) == receipt.file
        && meta.created().ok() == receipt.birth
}

fn inspect(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) fn reclaim(layout: &StorageLayout, owner: Owner, tier: &Path) -> Result<()> {
    if !tier.try_exists()? {
        return Ok(());
    }
    for entry in fs::read_dir(tier)? {
        let entry = entry?;
        if !generated(&entry.file_name().to_string_lossy(), RECEIPT) {
            continue;
        }
        let meta = entry.metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() > 4096 {
            continue;
        }
        let Ok(receipt) = serde_json::from_slice::<Receipt>(&fs::read(entry.path())?) else {
            continue;
        };
        if receipt.owner != owner {
            continue;
        }
        let mut candidates = Vec::new();
        if let Some(hash) = &receipt.hash {
            let Ok(dst) = blobs::blob_path(&layout.backup_blobs_dir(), hash) else {
                continue;
            };
            if !generated(&receipt.name, &format!(".tmp.{hash}.")) {
                continue;
            }
            candidates.push(backup_parent(&dst).join(&receipt.name));
        } else {
            let Some((folder, name)) = receipt.name.split_once('/') else {
                continue;
            };
            if !generated(folder, STAGE) || !(generated(name, ".vacuum.") || name == "qsuite.db") {
                continue;
            }
            let dir = tier.join(folder);
            candidates.push(dir.join(name));
            // SQLite renames the very same inode after VACUUM.
            if name != "qsuite.db" {
                candidates.push(dir.join("qsuite.db"));
            }
        }
        owner.recheck(layout)?;
        layout.check_backup_isolation()?;
        let dir = backup_parent(&candidates[0]);
        let Some(parent) = inspect(dir)? else {
            continue;
        };
        if !parent.is_dir() || id(&parent) != receipt.directory {
            continue;
        }
        let mut proven = false;
        for path in &candidates {
            if let Some(meta) = inspect(path)?
                && matches(&meta, &receipt)
            {
                fs::remove_file(path)?;
                sync_dir_for_path(dir)?;
                proven = true;
                break;
            }
        }
        // Crash between atomic rename and dropping the receipt. The same
        // inode at a public destination proves completion of the rename only.
        if !proven {
            if let Some(hash) = &receipt.hash {
                proven = inspect(&dir.join(hash))?.is_some_and(|m| matches(&m, &receipt));
            } else {
                for point in fs::read_dir(tier)? {
                    let point = point?;
                    if point.file_name().to_string_lossy().starts_with("qsuite-")
                        && matches(&point.metadata()?, &receipt)
                    {
                        proven = true;
                        break;
                    }
                }
            }
        }
        if proven {
            if receipt.hash.is_none() {
                // Never remove another file from the private directory.
                let _ = fs::remove_dir(dir);
            }
            fs::remove_file(entry.path())?;
            sync_dir_for_path(tier)?;
        }
    }
    Ok(())
}
