use std::{
    collections::BTreeSet,
    fs,
    io::ErrorKind,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{
    Result, StorageError,
    fs::{atomic_write_bytes, ensure_dir, sync_dir_for_path},
};

fn lower_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn validate_sha256(sha256: &str) -> Result<()> {
    if !lower_hex(sha256, 64) {
        return Err(StorageError::InvalidBlobHash(sha256.to_owned()));
    }
    Ok(())
}

pub fn blob_path(blobs_root: &Path, sha256: &str) -> Result<PathBuf> {
    validate_sha256(sha256)?;
    Ok(blobs_root.join(&sha256[..2]).join(sha256))
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn read_bytes(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).map_err(|e| StorageError::io("read blob", path, e))
}

fn matches_blob(path: &Path, sha: &str) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(meta.is_file() && digest(&read_bytes(path)?) == sha),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(StorageError::io("inspect blob", path, e)),
    }
}

pub fn put_blob(blobs_root: &Path, bytes: &[u8]) -> Result<String> {
    let sha = digest(bytes);
    let shard = blobs_root.join(&sha[..2]);
    ensure_dir(&shard, 0o750)?;
    let path = shard.join(&sha);
    if !matches_blob(&path, &sha)? {
        atomic_write_bytes(&path, bytes)?;
    }
    Ok(sha)
}

pub fn read_blob(blobs_root: &Path, sha256: &str) -> Result<Vec<u8>> {
    let path = blob_path(blobs_root, sha256)?;
    let bytes = read_bytes(&path)?;
    let found = digest(&bytes);
    if found != sha256 {
        return Err(StorageError::BlobHashMismatch {
            path,
            expected: sha256.to_owned(),
            found,
        });
    }
    Ok(bytes)
}

pub fn verify_blob(blobs_root: &Path, sha256: &str) -> Result<()> {
    read_blob(blobs_root, sha256).map(drop)
}

fn sync_dir(path: &Path) -> Result<()> {
    sync_dir_for_path(path).map_err(|e| StorageError::io("sync blob directory", path, e))
}

pub fn sync_blobs_incremental(
    src_root: &Path,
    dst_root: &Path,
    required: &BTreeSet<String>,
) -> Result<usize> {
    ensure_dir(dst_root, 0o700)?;
    let mut synced = 0;
    for sha in required {
        let src = blob_path(src_root, sha)?;
        let dst = blob_path(dst_root, sha)?;
        let src_meta = fs::symlink_metadata(&src)
            .map_err(|e| StorageError::io("inspect source blob", &src, e))?;
        if !src_meta.is_file() {
            return Err(StorageError::InvalidInput("expected a regular source blob"));
        }
        let stale = match fs::symlink_metadata(&dst) {
            Ok(meta) => {
                if meta.is_file() {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        if src_meta.dev() == meta.dev() && src_meta.ino() == meta.ino() {
                            continue;
                        }
                    }
                    if src_meta.len() == meta.len() {
                        continue;
                    }
                }
                Some(meta)
            }
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(StorageError::io("inspect backup blob", &dst, e)),
        };
        let bytes = read_blob(src_root, sha)?;
        let shard = dst.parent().expect("blob path includes shard");
        ensure_dir(shard, 0o700)?;
        if let Some(meta) = stale {
            if meta.is_dir() {
                fs::remove_dir(&dst)
            } else {
                fs::remove_file(&dst)
            }
            .map_err(|e| StorageError::io("remove invalid backup blob", &dst, e))?;
        }
        if fs::hard_link(&src, &dst).is_ok() {
            sync_dir(shard)?;
        } else {
            atomic_write_bytes(&dst, &bytes)?;
        }
        synced += 1;
    }
    Ok(synced)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
pub struct BlobGcReport {
    pub deleted_blobs: usize,
    pub freed_bytes: u64,
}

fn entries(dir: &Path) -> Result<impl Iterator<Item = Result<fs::DirEntry>>> {
    let iter = fs::read_dir(dir).map_err(|e| StorageError::io("list blob directory", dir, e))?;
    Ok(iter.map(move |item| item.map_err(|e| StorageError::io("list blob directory", dir, e))))
}

pub fn gc_unreferenced_blobs(
    blobs_root: &Path,
    keep: &BTreeSet<String>,
    min_age: Duration,
    dry_run: bool,
) -> Result<BlobGcReport> {
    for sha in keep {
        validate_sha256(sha)?;
    }
    let mut report = BlobGcReport::default();
    match fs::symlink_metadata(blobs_root) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err(StorageError::InvalidInput("expected a real blob directory")),
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(report),
        Err(e) => return Err(StorageError::io("inspect blob directory", blobs_root, e)),
    }
    let now = SystemTime::now();
    for entry in entries(blobs_root)? {
        let entry = entry?;
        let shard = entry.path();
        if !entry.file_name().to_str().is_some_and(|s| lower_hex(s, 2))
            || !entry
                .file_type()
                .map_err(|e| StorageError::io("inspect shard", &shard, e))?
                .is_dir()
        {
            continue;
        }
        for file in entries(&shard)? {
            let file = file?;
            let name = file.file_name();
            let Some(name) = name.to_str() else { continue };
            // A temporary name carries no ownership or liveness evidence.
            // Managed copies reclaim their own private files under both locks.
            if !lower_hex(name, 64) || name[..2] != entry.file_name() || keep.contains(name) {
                continue;
            }
            let path = file.path();
            let meta = file
                .metadata()
                .map_err(|e| StorageError::io("inspect blob", &path, e))?;
            if !meta.is_file() {
                continue;
            }
            if !min_age.is_zero() {
                let modified = meta
                    .modified()
                    .map_err(|e| StorageError::io("read blob mtime", &path, e))?;
                if now.duration_since(modified).unwrap_or_default() < min_age {
                    continue;
                }
            }
            report.deleted_blobs += 1;
            report.freed_bytes += meta.len();
            if !dry_run {
                fs::remove_file(&path).map_err(|e| StorageError::io("remove blob", &path, e))?;
            }
        }
        if !dry_run {
            let _ = fs::remove_dir(shard);
        }
    }
    if !dry_run {
        sync_dir(blobs_root)?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_paths_and_repairs_corruption() {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        for invalid in [
            "a".repeat(63),
            "0".repeat(65),
            "A".repeat(64),
            "é".repeat(32),
            "../".into(),
            "g".repeat(64),
        ] {
            assert!(matches!(
                blob_path(root, &invalid),
                Err(StorageError::InvalidBlobHash(_))
            ));
        }
        let sha = put_blob(root, b"abc").unwrap();
        assert_eq!(
            sha,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let path = root.join("ba").join(&sha);
        assert_eq!(blob_path(root, &sha).unwrap(), path);
        assert_eq!(put_blob(root, b"abc").unwrap(), sha);
        fs::write(&path, b"broken").unwrap();
        assert!(
            matches!(verify_blob(root, &sha), Err(StorageError::BlobHashMismatch {expected, found, ..}) if expected == sha && found == digest(b"broken"))
        );
        assert_eq!(put_blob(root, b"abc").unwrap(), sha);
        assert_eq!(read_blob(root, &sha).unwrap(), b"abc");
    }

    #[test]
    fn sync_skips_hard_links_and_equal_length_copies() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        let sha = put_blob(&src, b"data").unwrap();
        let required = BTreeSet::from([sha.clone()]);
        let sync = || sync_blobs_incremental(&src, &dst, &required).unwrap();
        assert_eq!(sync(), 1);
        assert_eq!(sync(), 0);
        let path = blob_path(&dst, &sha).unwrap();
        atomic_write_bytes(&path, b"same").unwrap();
        assert_eq!(sync(), 0);
        assert!(matches!(
            verify_blob(&dst, &sha),
            Err(StorageError::BlobHashMismatch { .. })
        ));
    }

    #[test]
    fn sync_verifies_both_copies_and_repairs_only_bad_backups() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        let sha = put_blob(&src, b"data").unwrap();
        let required = BTreeSet::from([sha.clone(), put_blob(&src, b"").unwrap()]);
        let sync = || sync_blobs_incremental(&src, &dst, &required);
        assert_eq!(sync().unwrap(), 2);
        assert_eq!(sync().unwrap(), 0);
        atomic_write_bytes(&blob_path(&dst, &sha).unwrap(), b"bad").unwrap();
        assert_eq!(sync().unwrap(), 1);
        verify_blob(&dst, &sha).unwrap();
        atomic_write_bytes(&blob_path(&src, &sha).unwrap(), b"bad").unwrap();
        assert!(matches!(sync(), Err(StorageError::BlobHashMismatch { .. })));
        verify_blob(&dst, &sha).unwrap();
    }

    #[test]
    fn gc_checks_keep_before_deleting_and_honors_age_and_dry_run() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("blobs");
        let gc = |keep: &BTreeSet<String>, age, dry| gc_unreferenced_blobs(&root, keep, age, dry);
        assert_eq!(
            gc(&BTreeSet::new(), Duration::ZERO, false).unwrap(),
            BlobGcReport::default()
        );
        let live = put_blob(&root, b"live").unwrap();
        let keep = BTreeSet::from([live.clone()]);
        let dead = blob_path(&root, &put_blob(&root, b"dead").unwrap()).unwrap();
        let shard = dead.parent().unwrap();
        let temp = shard.join(".tmp.blob");
        fs::write(&temp, b"partial").unwrap();
        assert!(gc(&BTreeSet::from(["invalid".into()]), Duration::ZERO, false).is_err());
        assert_eq!(
            gc(&keep, Duration::from_secs(3600), false).unwrap(),
            BlobGcReport::default()
        );
        let expected = BlobGcReport {
            deleted_blobs: 1,
            freed_bytes: 4,
        };
        assert_eq!(gc(&keep, Duration::ZERO, true).unwrap(), expected);
        assert!(dead.exists() && temp.exists());
        assert_eq!(gc(&keep, Duration::ZERO, false).unwrap(), expected);
        assert!(!dead.exists());
        assert!(fs::read(&temp).is_ok_and(|bytes| bytes == b"partial"));
        verify_blob(&root, &live).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn gc_does_not_follow_symlinks() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("blobs");
        let other = tmp.path().join("other");
        fs::create_dir_all(root.join("aa")).unwrap();
        fs::create_dir(&other).unwrap();
        let file = other.join("b".repeat(64));
        fs::write(&file, b"keep").unwrap();
        symlink(&other, root.join("bb")).unwrap();
        symlink(&file, root.join("aa").join("a".repeat(64))).unwrap();
        assert_eq!(
            gc_unreferenced_blobs(&root, &BTreeSet::new(), Duration::ZERO, false).unwrap(),
            BlobGcReport::default()
        );
        assert!(file.exists());
    }
}
