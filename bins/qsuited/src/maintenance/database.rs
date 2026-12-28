//! The offline owner pins the file set before SQLite gets its first look at it.
//! Never infer a missing WAL from schema checks or the current directory at boot.
use super::Result;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
};

// Field order is the sorted, compact JSON shared with maintenance-handoff.py.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    dev: u64,
    gid: u32,
    ino: u64,
    mode: u32,
    size: u64,
    uid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Version {
    identity: Identity,
    mtime_ns: i64,
}

impl Version {
    fn from(meta: Metadata) -> Result<Self> {
        if !meta.is_file() || meta.nlink() != 1 {
            return Err("expected a single-link regular database file".into());
        }
        Ok(Self {
            identity: Identity {
                dev: meta.dev(),
                gid: meta.gid(),
                ino: meta.ino(),
                mode: meta.mode() & 0o7777,
                size: meta.len(),
                uid: meta.uid(),
            },
            mtime_ns: meta.mtime() * 1_000_000_000 + meta.mtime_nsec(),
        })
    }

    fn at(path: &Path) -> Result<Option<Self>> {
        match path.symlink_metadata() {
            Ok(meta) => Ok(Some(Self::from(meta)?)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn digest(&self, path: &Path, shared_memory: bool) -> Result<String> {
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let initial = self.check(&file)?;
        let mut hash = Sha256::new();
        if shared_memory {
            // SQLite's WAL index has five mutable 32-bit read marks at
            // offsets 100..120. A read-only connection can change these.
            let mut header = [0; 120];
            file.read_exact(&mut header)?;
            hash.update(&header[..100]);
        }
        io::copy(&mut file, &mut hash)?;
        if self.check(&file)? != initial {
            return Err("database changed during offline digest".into());
        }
        Ok(format!("{:x}", hash.finalize()))
    }

    fn check(&self, file: &File) -> Result<i64> {
        let meta = file.metadata()?;
        let change = ctime(&meta);
        if *self != Self::from(meta)? {
            return Err("database file changed while hashing".into());
        }
        Ok(change)
    }
}

fn ctime(m: &Metadata) -> i64 {
    m.ctime() * 1_000_000_000 + m.ctime_nsec()
}

fn wal_ctime(db: &Path) -> Result<Option<i64>> {
    match db.with_extension("db-wal").symlink_metadata() {
        Ok(m) => Ok(Some(ctime(&m))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Files {
    main: Version,
    main_ctime_ns: i64,
    shm: Option<Identity>,
    wal: Option<Version>,
}

impl Files {
    fn read(db: &Path) -> Result<Self> {
        if !fs::symlink_metadata(db.parent().ok_or("invalid database path")?)?.is_dir() {
            return Err("expected a real database directory".into());
        }
        let files = Self {
            main: Version::at(db)?.ok_or("missing main database")?,
            main_ctime_ns: ctime(&db.symlink_metadata()?),
            shm: Version::at(&db.with_extension("db-shm"))?.map(|v| v.identity),
            wal: Version::at(&db.with_extension("db-wal"))?,
        };
        if files.shm.is_some() != files.wal.is_some() || files.main.identity.size == 0 {
            return Err("incomplete offline database file set".into());
        }
        Ok(files)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Database {
    files: Files,
    main_sha256: String,
    wal_sha256: Option<String>,
}

impl Database {
    pub(super) fn capture(db: &Path, expected: &str) -> Result<Self> {
        let files = Files::read(db)?;
        let snapshot = Self {
            main_sha256: files.main.digest(db, false)?,
            wal_sha256: files
                .wal
                .as_ref()
                .map(|wal| wal.digest(&db.with_extension("db-wal"), false))
                .transpose()?,
            files,
        };
        if snapshot.sha256()? != expected || Files::read(db)? != snapshot.files {
            return Err("offline database evidence mismatch".into());
        }
        Ok(snapshot)
    }

    fn sha256(&self) -> Result<String> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }

    pub(super) fn seal(self, db: &Path) -> Result<Seal> {
        // The first controlled SQLite read can rebuild the WAL index. Pin
        // the resulting bytes after that read, before publishing readiness.
        let seal = Seal {
            database_sha256: self.sha256()?,
            database: self,
            shm_sha256: shm_digest(db)?,
            wal_ctime_ns: wal_ctime(db)?,
        };
        seal.verify(db)?;
        Ok(seal)
    }
}

fn shm_digest(db: &Path) -> Result<Option<String>> {
    let path = db.with_extension("db-shm");
    Version::at(&path)?
        .map(|v| v.digest(&path, true))
        .transpose()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Seal {
    database: Database,
    pub database_sha256: String,
    shm_sha256: Option<String>,
    wal_ctime_ns: Option<i64>,
}

impl Seal {
    // Root SQLite may fchown the existing WAL to the same owner even in
    // read-only mode. Track ctime between our own reads separately from
    // the immutable offline evidence. Across boots require the original
    // content hash before accepting a ctime-only change.
    pub(super) fn on_boot(&mut self, db: &Path) -> Result<()> {
        let change = wal_ctime(db)?;
        if self.wal_ctime_ns != change {
            let wal = self.database.files.wal.as_ref().ok_or("unexpected WAL")?;
            if Some(wal.digest(&db.with_extension("db-wal"), false)?) != self.database.wal_sha256 {
                return Err("WAL changed across boots".into());
            }
            self.wal_ctime_ns = change;
        }
        self.verify(db)
    }

    pub(super) fn after_read(&mut self, db: &Path) -> Result<()> {
        self.wal_ctime_ns = wal_ctime(db)?;
        self.verify(db)
    }

    // Exclusive custody extends through the writer open. Neither a content
    // change (including in-place writes) nor a replacement may cross the
    // short proof window. Do not scan a multi-GB database in that window.
    pub(super) fn verify(&self, db: &Path) -> Result<()> {
        if self.database.sha256()? != self.database_sha256
            || self.shm_sha256 != shm_digest(db)?
            || self.database.files != Files::read(db)?
            || self.wal_ctime_ns != wal_ctime(db)?
        {
            return Err("database changed since offline preparation".into());
        }
        Ok(())
    }

    pub(super) fn verify_contents(&self, db: &Path) -> Result<()> {
        self.verify(db)?;
        Database::capture(db, &self.database_sha256)?;
        self.verify(db)
    }
}
