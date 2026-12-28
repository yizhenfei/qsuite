//! The mounted configuration is the interlock. The saved inode and its content
//! must agree with the temporary file, including after a container replacement.
use super::Result;
use qsuite_storage::{StorageLayout, fs::atomic_write_file};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt, fchown},
    path::{Path, PathBuf},
};

#[derive(Debug, PartialEq, Eq, Serialize)]
pub(super) struct Stamp {
    pub sha256: String,
    dev: u64,
    ino: u64,
    uid: u32,
    gid: u32,
    mode: u32,
}

fn read(path: &Path) -> Result<(Stamp, Vec<u8>)> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err("maintenance configuration must be a single regular file".into());
    }
    let mut data = Vec::new();
    file.read_to_end(&mut data)?;
    let stamp = Stamp {
        sha256: format!("{:x}", Sha256::digest(&data)),
        dev: meta.dev(),
        ino: meta.ino(),
        uid: meta.uid(),
        gid: meta.gid(),
        mode: meta.mode() & 0o7777,
    };
    Ok((stamp, data))
}

fn armed_bytes(original: &Stamp, data: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = format!(
        "maintenance = true\n# original {}\n",
        serde_json::to_string(original)?
    )
    .into_bytes();
    bytes.extend_from_slice(data);
    Ok(bytes)
}

pub(super) struct Guard {
    path: PathBuf,
    saved: PathBuf,
    pub original: Stamp,
    temporary: Option<Stamp>,
}

impl Guard {
    fn home(&self) -> Result<File> {
        Ok(File::open(
            self.saved.parent().ok_or("missing maintenance directory")?,
        )?)
    }

    pub fn load(layout: &StorageLayout, armed: bool, loaded_sha256: &str) -> Result<Self> {
        let path = layout.config_path.clone().ok_or("missing configuration")?;
        if path != layout.home_dir.join("qsuited.toml") {
            return Err("expected qsuited.toml in the mounted home".into());
        }
        let saved = layout.home_dir.join("qsuited.toml.normal");
        let (original, data) = read(if armed { &saved } else { &path })?;
        let temporary = if armed {
            let (temporary, current) = read(&path)?;
            if current != armed_bytes(&original, &data)?
                || (temporary.uid, temporary.gid, temporary.mode)
                    != (original.uid, original.gid, original.mode)
            {
                return Err("maintenance configuration mismatch".into());
            }
            Some(temporary)
        } else {
            require_absent(&saved)?;
            None
        };
        if temporary.as_ref().unwrap_or(&original).sha256 != loaded_sha256 {
            return Err("configuration changed since parsing".into());
        }
        Ok(Self {
            path,
            saved,
            original,
            temporary,
        })
    }

    pub fn armed(&self) -> bool {
        self.temporary.is_some()
    }

    pub fn verify(&self) -> Result<()> {
        let (original, _) = read(if self.armed() {
            &self.saved
        } else {
            &self.path
        })?;
        if self.original != original {
            return Err("original configuration changed".into());
        }
        if let Some(expected) = &self.temporary {
            if read(&self.path)?.0 != *expected {
                return Err("temporary configuration changed".into());
            }
        } else {
            require_absent(&self.saved)?;
        }
        Ok(())
    }

    pub fn arm(&mut self) -> Result<()> {
        self.verify()?;
        if !self.armed() {
            let (source, data) = read(&self.path)?;
            if source != self.original || self.path.parent() != self.saved.parent() {
                return Err("expected a stable configuration in the home directory".into());
            }
            let bytes = armed_bytes(&source, &data)?;
            toml::from_str::<qsuite_storage::config::ConfigFile>(std::str::from_utf8(&bytes)?)
                .map_err(|_| "cannot arm the supplied configuration")?;
            // Never overwrite an existing backup. Between link and replace,
            // even a crash leaves an interlock that plain startup must reject.
            let dir = self.home()?;
            fs::hard_link(&self.path, &self.saved)?;
            dir.sync_all()?;
            atomic_write_file(&self.path, |file| {
                file.write_all(&bytes)?;
                let meta = file.metadata()?;
                if (meta.uid(), meta.gid()) != (source.uid, source.gid) {
                    fchown(&*file, Some(source.uid), Some(source.gid))?;
                }
                file.set_permissions(fs::Permissions::from_mode(source.mode))?;
                file.sync_all()
            })?;
            dir.sync_all()?;
            let (temporary, current) = read(&self.path)?;
            if current != bytes
                || (temporary.uid, temporary.gid, temporary.mode)
                    != (source.uid, source.gid, source.mode)
            {
                return Err("could not verify maintenance configuration".into());
            }
            self.temporary = Some(temporary);
        }
        self.verify()
    }

    pub fn restore(&mut self) -> Result<()> {
        self.verify()?;
        let dir = self.home()?;
        fs::rename(&self.saved, &self.path)?;
        dir.sync_all()?;
        self.temporary = None;
        self.verify()
    }
}

pub(super) fn require_absent(path: &Path) -> Result<()> {
    match path.symlink_metadata() {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err("unresolved maintenance interlock".into()),
    }
}
