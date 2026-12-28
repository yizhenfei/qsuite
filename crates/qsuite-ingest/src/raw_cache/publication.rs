//! Two phases for an ordinary fetch. Read the previous generation under the
//! directory lock, verify outside it, then recheck before the first mutation.
//! Pagination already holds that lock through its completion marker.
use super::coordination::{FileStamp, WRITE_LOCK, changed, missing, writer_lock};
use super::{
    GENERATIONS_DIR, META_EXTENSION, RawCache, RawMeta, belongs_to_market, gzip_sibling_path,
    resolve_payload_path, sha256_hex, temp_sibling, verify_payload_and_read, write_meta_atomic,
};
use crate::IngestError;
use chrono::{DateTime, Utc};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub(super) struct PendingFile(pub PathBuf);

impl PendingFile {
    pub fn create(target: &Path, suffix: &str) -> io::Result<(Self, File)> {
        let tmp = temp_sibling(target, suffix);
        let file = File::create_new(&tmp)?;
        Ok((Self(tmp), file))
    }

    pub fn stage(target: &Path, bytes: &[u8]) -> Result<Self, IngestError> {
        let (pending, mut out) = Self::create(target, "tmp")?;
        out.write_all(bytes)?;
        qsuite_store::sync_file_for_path(&out, &pending.0)?;
        Ok(pending)
    }

    // link(2) installs the complete, synced inode only if the name is vacant.
    // An existence check followed by rename could overwrite an unknown file.
    pub fn install(&self, target: &Path) -> io::Result<()> {
        fs::hard_link(&self.0, target)
    }
}

impl Drop for PendingFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(crate) struct RawWriter<'a> {
    cache: &'a RawCache,
    dir: PathBuf,
    _lock: File,
    withdrawn: Option<(PathBuf, Existing)>,
}

impl RawCache {
    pub(crate) fn writer(&self, rel: &str) -> Result<RawWriter<'_>, IngestError> {
        let dir = self
            .data_path(rel)
            .parent()
            .ok_or_else(|| changed(&self.root))?
            .to_owned();
        let lock = writer_lock(&dir)?;
        Ok(RawWriter {
            cache: self,
            dir,
            _lock: lock,
            withdrawn: None,
        })
    }
}

#[derive(Clone, PartialEq)]
struct Existing {
    meta: RawMeta,
    sidecar: FileStamp,
    payload: PathBuf,
    stamp: FileStamp,
}

impl Existing {
    fn read(data: &Path) -> Result<Option<Self>, IngestError> {
        let sidecar = data.with_extension(META_EXTENSION);
        if missing(&sidecar) {
            return Ok(None);
        }
        let stamp = FileStamp::read(&sidecar)?;
        let meta: RawMeta = serde_json::from_slice(&fs::read(&sidecar)?)?;
        let payload = resolve_payload_path(data, &meta);
        let expected = match meta.compression.as_deref() {
            None => data.to_owned(),
            Some("gzip") => gzip_sibling_path(data),
            _ => return Err(changed(&sidecar)),
        };
        if payload != expected
            || meta.sha256.len() != 64
            || !meta.sha256.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(changed(&sidecar));
        }
        Ok(Some(Self {
            stamp: FileStamp::read(&payload)?,
            payload,
            meta,
            sidecar: stamp,
        }))
    }

    fn verify(&self) -> Result<(), IngestError> {
        verify_payload_and_read(
            &self.payload.display().to_string(),
            &self.payload,
            &self.meta,
            false,
        )?;
        Ok(())
    }
}

#[derive(PartialEq)]
struct Previous {
    live: Option<Existing>,
    plain: Option<FileStamp>,
    sealed: Option<(PathBuf, Option<Existing>)>,
}

impl Previous {
    fn read(data: &Path, sha: &str, withdrawn: Option<&Existing>) -> Result<Self, IngestError> {
        let live = if let Some(previous) = withdrawn {
            if !previous.stamp.matches(&previous.payload)
                || !missing(&data.with_extension(META_EXTENSION))
            {
                return Err(changed(data));
            }
            Some(previous.clone())
        } else {
            Existing::read(data)?
        };
        let plain = if missing(data) {
            None
        } else {
            Some(FileStamp::read(data)?)
        };
        if live.is_none() && plain.is_some() {
            return Err(changed(data));
        }
        let sealed = if let Some(old) = &live
            && old.meta.sha256 != sha
        {
            let generations = data
                .parent()
                .ok_or_else(|| changed(data))?
                .join(GENERATIONS_DIR);
            let generation = generations.join(&old.meta.sha256);
            for path in [&generations, &generation] {
                if !missing(path)
                    && (!fs::symlink_metadata(path)?.is_dir() || belongs_to_market(path))
                {
                    return Err(changed(path));
                }
            }
            let target = generation.join(data.file_name().ok_or_else(|| changed(data))?);
            let existing = Existing::read(&target)?;
            if let Some(other) = &existing
                && (other.meta.sha256 != old.meta.sha256
                    || other
                        .meta
                        .sealed_at
                        .as_deref()
                        .is_none_or(|v| DateTime::parse_from_rfc3339(v).is_err())
                    || other.meta.payload_file.as_deref()
                        != other.payload.file_name().and_then(|n| n.to_str()))
            {
                return Err(changed(&target));
            }
            Some((target, existing))
        } else {
            None
        };
        Ok(Self {
            live,
            plain,
            sealed,
        })
    }

    fn verify(&self, data: &Path) -> Result<(), IngestError> {
        if let Some(old) = &self.live {
            // A refetch may repair an invalid active plaintext cache hit. It
            // must never seal invalid data or unlink an unverified gzip.
            if self.sealed.is_some() || old.payload != data {
                old.verify()?;
            }
            if old.payload != data && self.plain.is_some() {
                let (size, hash) = qsuite_store::hash_and_size_file(data)?;
                if size != old.meta.byte_size || hash != old.meta.sha256 {
                    return Err(changed(data));
                }
            }
        }
        if let Some((_, Some(existing))) = &self.sealed {
            existing.verify()?;
        }
        Ok(())
    }

    fn seal(&self, now: &str) -> Result<(), IngestError> {
        let (Some(old), Some((data, existing))) = (&self.live, &self.sealed) else {
            return Ok(());
        };
        let dir = data.parent().ok_or_else(|| changed(data))?;
        let sidecar = data.with_extension(META_EXTENSION);
        let mut sealed = old.meta.clone();
        sealed.sealed_at = Some(now.to_owned());
        if let Some(prior) = existing {
            // A reactivated digest may already have a verified gzip. Reuse
            // that representation and renew its seal time, not its old age.
            sealed.compression.clone_from(&prior.meta.compression);
            sealed
                .compressed_sha256
                .clone_from(&prior.meta.compressed_sha256);
            sealed.compressed_size = prior.meta.compressed_size;
            sealed.payload_file.clone_from(&prior.meta.payload_file);
            write_meta_atomic(&sidecar, &sealed)?;
        } else {
            fs::create_dir_all(dir)?;
            let name = old
                .payload
                .file_name()
                .ok_or_else(|| changed(&old.payload))?;
            let target = dir.join(name);
            sealed.payload_file = Some(name.to_string_lossy().into_owned());
            let staged = PendingFile::stage(&sidecar, &super::meta_bytes(&sealed)?)?;
            // Live payloads are replaced by rename, never modified in place.
            fs::hard_link(&old.payload, &target)?;
            if let Err(err) = staged.install(&sidecar) {
                fs::remove_file(target)?;
                return Err(err.into());
            }
        }
        qsuite_store::sync_dir_for_path(dir)?;
        Ok(())
    }
}

impl RawWriter<'_> {
    // Eastmoney uses the first page's sidecar as its completion marker.
    // Remember exactly which payload it authorized before withdrawing it.
    pub(crate) fn withdraw_first_page(&mut self, rel: &str) -> Result<(), IngestError> {
        let data = self.cache.data_path(rel);
        if data.parent() != Some(&self.dir) {
            return Err(changed(&data));
        }
        if let Some(live) = Existing::read(&data)? {
            fs::remove_file(self.cache.meta_path(rel))?;
            self.withdrawn = Some((data, live));
        }
        Ok(())
    }

    pub(crate) fn write(
        &self,
        rel: &str,
        url: &str,
        status: u16,
        body: &[u8],
    ) -> Result<RawMeta, IngestError> {
        self.cache
            .publish(rel, url, status, body, Utc::now(), Some(self))
    }
}

impl RawCache {
    pub(super) fn publish(
        &self,
        rel: &str,
        url: &str,
        status: u16,
        body: &[u8],
        now: DateTime<Utc>,
        page: Option<&RawWriter<'_>>,
    ) -> Result<RawMeta, IngestError> {
        let data = self.data_path(rel);
        let sidecar = self.meta_path(rel);
        let dir = data.parent().ok_or_else(|| changed(&data))?;
        if page.is_some_and(|writer| dir != writer.dir)
            || Path::new(rel).iter().any(|part| part == GENERATIONS_DIR)
            || data == sidecar
            || data.file_name().is_none_or(|name| name == WRITE_LOCK)
        {
            return Err(changed(&data));
        }
        let timestamp = now.format("%Y-%m-%dT%H:%M:%SZ").to_string();
        let sha = sha256_hex(body);
        fs::create_dir_all(dir)?;
        let staged = PendingFile::stage(&data, body)?;
        let mut guard = if page.is_none() {
            Some(self.writer(rel)?)
        } else {
            None
        };
        let withdrawn = page
            .and_then(|writer| writer.withdrawn.as_ref())
            .filter(|(path, _)| path == &data)
            .map(|(_, live)| live);
        let mut previous = Previous::read(&data, &sha, withdrawn)?;
        if page.is_none() {
            loop {
                drop(guard.take());
                let verified = previous.verify(&data);
                guard = Some(self.writer(rel)?);
                let current = Previous::read(&data, &sha, None)?;
                if previous == current {
                    verified?;
                    break;
                }
                previous = current;
            }
        } else {
            previous.verify(&data)?;
        }
        let meta = RawMeta {
            url: url.to_owned(),
            fetched_at: timestamp,
            status,
            byte_size: body.len() as u64,
            sha256: sha,
            compression: None,
            payload_file: None,
            compressed_size: None,
            compressed_sha256: None,
            generation: Some(
                previous
                    .live
                    .as_ref()
                    .map_or(1, |p| p.meta.generation.unwrap_or(1).saturating_add(1)),
            ),
            sealed_at: None,
        };
        let metadata = PendingFile::stage(&sidecar, &super::meta_bytes(&meta)?)?;
        previous.seal(&meta.fetched_at)?;
        if previous.plain.is_some() {
            fs::rename(&staged.0, &data)?;
        } else {
            staged.install(&data)?;
        }
        if previous.live.is_some() && withdrawn.is_none() {
            fs::rename(&metadata.0, &sidecar)?;
        } else {
            metadata.install(&sidecar)?;
        }
        if let Some(old) = previous.live
            && old.payload != data
        {
            fs::remove_file(old.payload)?;
        }
        drop(staged);
        drop(metadata);
        drop(guard);
        Ok(meta)
    }
}
