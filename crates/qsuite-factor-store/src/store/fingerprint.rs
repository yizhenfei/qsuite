use super::*;
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use qsuite_factor_types::eval::FactorFingerprint;
use std::io::{Read, Write};

impl FactorStore {
    pub fn prepare_fingerprint_blob(&self, fp: &FactorFingerprint) -> Result<String> {
        Self::prepare_fingerprint_blob_in(&self.blobs_dir(), fp)
    }

    pub fn prepare_fingerprint_blob_in(blobs_dir: &Path, fp: &FactorFingerprint) -> Result<String> {
        if fp.sample_days.checked_mul(fp.security_count) != Some(fp.data.len()) {
            return Err(FactorStoreError::InvalidInput(
                "fingerprint dimensions do not match its data length".into(),
            ));
        }
        let bytes = fp.data.iter().map(|&b| b as u8).collect::<Vec<u8>>();
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&bytes)?;
        let blob = encoder.finish()?;
        Ok(qsuite_storage::blobs::put_blob(blobs_dir, &blob)?)
    }

    pub fn upsert_fingerprint(&self, factor_id: i64, fp: &FactorFingerprint) -> Result<()> {
        self.upsert_fingerprints(&[(factor_id, fp)])
    }

    pub fn upsert_fingerprints(&self, batch: &[(i64, &FactorFingerprint)]) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let blobs_dir = self.blobs_dir();
        let mut prepared = Vec::with_capacity(batch.len());
        for &(factor_id, fp) in batch {
            let sha = Self::prepare_fingerprint_blob_in(&blobs_dir, fp)?;
            prepared.push((factor_id, fp, sha));
        }
        let refs: Vec<(i64, &FactorFingerprint, &str)> = prepared
            .iter()
            .map(|(id, fp, sha)| (*id, *fp, sha.as_str()))
            .collect();
        self.write_tx(|tx| Self::write_prepared_fingerprints_in(tx, &refs))
    }

    pub fn write_prepared_fingerprints_in(
        tx: &Connection,
        batch: &[(i64, &FactorFingerprint, &str)],
    ) -> Result<()> {
        let mut stmt = tx.prepare(
            "INSERT INTO factor_fingerprints (
                factor_id, fp_config_hash, data_latest_date, start_date, end_date, universe,
                neutralize, sample_days, security_count, coverage_ratio, blob_sha256, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
            ON CONFLICT(factor_id, fp_config_hash) DO UPDATE SET
                data_latest_date = excluded.data_latest_date,
                start_date = excluded.start_date,
                end_date = excluded.end_date,
                universe = excluded.universe,
                neutralize = excluded.neutralize,
                sample_days = excluded.sample_days,
                security_count = excluded.security_count,
                coverage_ratio = excluded.coverage_ratio,
                blob_sha256 = excluded.blob_sha256",
        )?;
        for &(factor_id, fp, blob_sha256) in batch {
            if fp.sample_days.checked_mul(fp.security_count) != Some(fp.data.len()) {
                return Err(FactorStoreError::InvalidInput(
                    "fingerprint dimensions do not match its data length".into(),
                ));
            }
            stmt.execute(params![
                factor_id,
                fp.fp_config_hash,
                fp.data_latest_date.to_string(),
                fp.start_date.to_string(),
                fp.end_date.to_string(),
                fp.universe,
                fp.neutralize.to_string(),
                fp.sample_days,
                fp.security_count,
                fp.coverage_ratio,
                blob_sha256,
                now(),
            ])?;
        }

        Ok(())
    }

    fn fingerprint_metadata(
        &self,
        query: impl FnOnce(&Connection) -> Result<Vec<FingerprintMetadata>>,
    ) -> Result<Vec<FingerprintMetadata>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        query(&tx)
    }

    pub fn list_accepted_fingerprints(
        &self,
        fp_config_hash: &str,
    ) -> Result<Vec<(i64, FactorFingerprint)>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_accepted_fingerprints_in_study(study_id, fp_config_hash)
    }
    pub fn list_accepted_fingerprints_in_study(
        &self,
        study_id: i64,
        fp_config_hash: &str,
    ) -> Result<Vec<(i64, FactorFingerprint)>> {
        let metadata = self.fingerprint_metadata(|db| {
            let mut stmt = db.prepare(
                "SELECT fp.* FROM factor_fingerprints fp
                 JOIN factors f ON f.id = fp.factor_id
                 JOIN study_factors sf ON sf.factor_id=f.id
                 WHERE sf.study_id=?2 AND f.kind='expr' AND sf.status='accepted'
                 AND fp.fp_config_hash=?1 ORDER BY f.id",
            )?;
            Ok(stmt
                .query_map(params![fp_config_hash, study_id], FingerprintMetadata::read)?
                .collect::<rusqlite::Result<_>>()?)
        })?;
        let blobs_dir = self.blobs_dir();
        metadata
            .into_iter()
            .map(|meta| meta.load(&blobs_dir)?.decode())
            .collect()
    }

    pub fn visit_accepted_fingerprints(
        &self,
        fp_config_hash: &str,
        dimensions: (usize, usize),
        ids: &[i64],
        visit: impl FnMut(i64, FactorFingerprint),
    ) -> Result<()> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(());
        };
        self.visit_accepted_fingerprints_in_study(study_id, fp_config_hash, dimensions, ids, visit)
    }
    pub fn visit_accepted_fingerprints_in_study(
        &self,
        study_id: i64,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
        ids: &[i64],
        mut visit: impl FnMut(i64, FactorFingerprint),
    ) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let ids: Vec<_> = ids
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let metadata = self.fingerprint_metadata(|db| {
            let mut metadata = Vec::new();
            for chunk in ids.chunks(900) {
                let placeholders = vec!["?"; chunk.len()].join(",");
                let mut stmt = db.prepare(&format!(
                    "SELECT fp.* FROM factor_fingerprints fp JOIN factors f ON f.id=fp.factor_id
                     JOIN study_factors sf ON sf.factor_id=f.id WHERE sf.study_id={study_id} AND f.kind='expr' AND sf.status='accepted' AND fp.fp_config_hash=? AND fp.security_count=?
                     AND fp.sample_days=? AND fp.factor_id IN ({placeholders})
                     ORDER BY fp.factor_id"
                ))?;
                stmt.raw_bind_parameter(1, fp_config_hash)?;
                stmt.raw_bind_parameter(2, security_count)?;
                stmt.raw_bind_parameter(3, sample_days)?;
                for (index, id) in chunk.iter().enumerate() {
                    stmt.raw_bind_parameter(index + 4, id)?;
                }
                let mut rows = stmt.raw_query();
                while let Some(row) = rows.next()? {
                    metadata.push(FingerprintMetadata::read(row)?);
                }
            }
            Ok(metadata)
        })?;
        let blobs_dir = self.blobs_dir();
        for meta in metadata {
            let (id, fp) = meta.load(&blobs_dir)?.decode()?;
            visit(id, fp);
        }
        Ok(())
    }

    pub fn list_missing_fingerprint_factors(
        &self,
        fp_config_hash: &str,
    ) -> Result<Vec<FactorRecord>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(Vec::new());
        };
        self.list_missing_fingerprint_factors_in_study(study_id, fp_config_hash)
    }
    pub fn list_missing_fingerprint_factors_in_study(
        &self,
        study_id: i64,
        fp_config_hash: &str,
    ) -> Result<Vec<FactorRecord>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        let mut stmt = tx.prepare(
            "SELECT f.id FROM factors f
             JOIN study_factors sf ON sf.factor_id=f.id WHERE sf.study_id=?2 AND f.kind='expr' AND sf.status = 'accepted' AND NOT EXISTS (
                 SELECT 1 FROM factor_fingerprints fp
                 WHERE fp.factor_id = f.id AND fp.fp_config_hash = ?1
             )
             ORDER BY f.id ASC",
        )?;
        stmt.query_map(params![fp_config_hash, study_id], |row| row.get(0))?
            .map(|id| record(&tx, study_id, id?))
            .collect()
    }

    pub fn find_factor_by_hash(&self, expr_hash: &str) -> Result<Option<FactorRecord>> {
        let Some(study_id) = self.default_id_if_any()? else {
            return Ok(None);
        };
        self.find_factor_by_hash_in_study(study_id, expr_hash)
    }
    pub fn find_factor_by_hash_in_study(
        &self,
        study_id: i64,
        expr_hash: &str,
    ) -> Result<Option<FactorRecord>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let tx = conn.transaction()?;
        let id = tx
            .query_row(
                "SELECT id
             FROM factors f
             JOIN study_factors sf ON sf.factor_id=f.id
             WHERE expr_hash=?1 AND sf.study_id=?2",
                params![expr_hash, study_id],
                |r| r.get(0),
            )
            .optional()?;
        id.map(|id| record(&tx, study_id, id)).transpose()
    }
}

#[derive(Debug)]
pub struct RawFingerprintRow {
    pub factor_id: i64,
    pub fp_config_hash: String,
    pub data_latest_date: String,
    pub start_date: String,
    pub end_date: String,
    pub universe: String,
    pub neutralize: String,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub compressed_blob: Vec<u8>,
}

// Only these owned fields cross the read-transaction boundary. Load and
// verify the immutable blob after returning the reader to the pool.
pub(super) struct FingerprintMetadata {
    factor_id: i64,
    fp_config_hash: String,
    data_latest_date: String,
    start_date: String,
    end_date: String,
    universe: String,
    neutralize: String,
    sample_days: usize,
    security_count: usize,
    coverage_ratio: f64,
    blob_sha256: String,
}

impl FingerprintMetadata {
    pub(super) fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            factor_id: row.get("factor_id")?,
            fp_config_hash: row.get("fp_config_hash")?,
            data_latest_date: row.get("data_latest_date")?,
            start_date: row.get("start_date")?,
            end_date: row.get("end_date")?,
            universe: row.get("universe")?,
            neutralize: row.get("neutralize")?,
            sample_days: row.get("sample_days")?,
            security_count: row.get("security_count")?,
            coverage_ratio: row.get("coverage_ratio")?,
            blob_sha256: row.get("blob_sha256")?,
        })
    }

    pub(super) fn load(self, blobs_dir: &Path) -> Result<RawFingerprintRow> {
        Ok(RawFingerprintRow {
            factor_id: self.factor_id,
            fp_config_hash: self.fp_config_hash,
            data_latest_date: self.data_latest_date,
            start_date: self.start_date,
            end_date: self.end_date,
            universe: self.universe,
            neutralize: self.neutralize,
            sample_days: self.sample_days,
            security_count: self.security_count,
            coverage_ratio: self.coverage_ratio,
            compressed_blob: qsuite_storage::blobs::read_blob(blobs_dir, &self.blob_sha256)?,
        })
    }
}

impl RawFingerprintRow {
    pub fn decode(self) -> Result<(i64, FactorFingerprint)> {
        let Self {
            factor_id,
            fp_config_hash,
            data_latest_date,
            start_date,
            end_date,
            universe,
            neutralize,
            sample_days,
            security_count,
            coverage_ratio,
            compressed_blob,
        } = self;
        let expected = sample_days.checked_mul(security_count).ok_or_else(|| {
            FactorStoreError::Storage("stored fingerprint dimensions overflow".into())
        })?;
        let mut bytes = Vec::with_capacity(expected.min(1024 * 1024));
        ZlibDecoder::new(compressed_blob.as_slice())
            .take((expected as u64).saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() != expected {
            return Err(FactorStoreError::Storage(format!(
                "stored fingerprint has {} bytes, expected {expected}",
                bytes.len()
            )));
        }
        Ok((
            factor_id,
            FactorFingerprint {
                fp_config_hash,
                data_latest_date: parse_stored(data_latest_date)?,
                start_date: parse_stored(start_date)?,
                end_date: parse_stored(end_date)?,
                universe,
                neutralize: parse_stored(neutralize)?,
                sample_days,
                security_count,
                coverage_ratio,
                data: bytes.into_iter().map(|b| b as i8).collect(),
            },
        ))
    }
}

impl FactorStore {
    pub fn load_raw_fingerprint_rows(
        &self,
        fp_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<Vec<RawFingerprintRow>> {
        if factor_ids.is_empty() {
            return Ok(Vec::new());
        }
        let metadata = self.fingerprint_metadata(|db| {
            let mut output = Vec::new();
            for ids in factor_ids.chunks(500) {
                let params = vec!["?"; ids.len()].join(",");
                let mut stmt = db.prepare_cached(&format!(
                    "SELECT factor_id, fp_config_hash, data_latest_date, start_date, end_date,
                            universe, neutralize, sample_days, security_count, coverage_ratio, blob_sha256
                     FROM factor_fingerprints WHERE fp_config_hash=?1 AND factor_id IN ({params})
                     ORDER BY factor_id ASC"
                ))?;
                stmt.raw_bind_parameter(1, fp_config_hash)?;
                for (index, id) in ids.iter().enumerate() {
                    stmt.raw_bind_parameter(index + 2, id)?;
                }
                let mut rows = stmt.raw_query();
                while let Some(row) = rows.next()? {
                    output.push(FingerprintMetadata::read(row)?);
                }
            }
            Ok(output)
        })?;
        let blobs_dir = self.blobs_dir();
        metadata
            .into_iter()
            .map(|meta| meta.load(&blobs_dir))
            .collect()
    }
}

pub(super) fn migrate_fingerprint_blobs(
    tx: &Transaction<'_>,
    blobs_dir: Option<&Path>,
) -> Result<usize> {
    if !tx
        .prepare(
            "SELECT 1 FROM pragma_table_info('factor_fingerprints') WHERE name='fingerprint_blob'",
        )?
        .exists([])?
    {
        return Ok(0);
    }
    let mut count = 0;
    {
        let mut select = tx.prepare("SELECT id, fingerprint_blob FROM factor_fingerprints WHERE id > ?1 ORDER BY id LIMIT 256")?;
        let mut update =
            tx.prepare("UPDATE factor_fingerprints SET blob_sha256 = ?1 WHERE id = ?2")?;
        let mut last = i64::MIN;
        loop {
            let batch = select
                .query_map([last], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Vec<u8>>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if batch.is_empty() {
                break;
            }
            let blobs = blobs_dir.ok_or_else(|| {
                FactorStoreError::Storage("factor v16 migration requires blobs_dir".into())
            })?;
            for (id, blob) in batch {
                let sha = qsuite_storage::blobs::put_blob(blobs, &blob)?;
                count += update.execute(params![sha, id])?;
                last = id;
            }
        }
    }
    if tx
        .prepare("SELECT 1 FROM factor_fingerprints WHERE blob_sha256 = ''")?
        .exists([])?
    {
        return Err(FactorStoreError::Storage(
            "incomplete fingerprint blob migration".into(),
        ));
    }
    tx.execute_batch("ALTER TABLE factor_fingerprints DROP COLUMN fingerprint_blob;")?;
    Ok(count)
}

pub fn active_fingerprint_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
    if !conn
        .prepare("SELECT 1 FROM pragma_table_info('factor_fingerprints') WHERE name='blob_sha256'")?
        .exists([])?
    {
        return Ok(BTreeSet::new());
    }
    let mut stmt = conn
        .prepare("SELECT DISTINCT blob_sha256 FROM factor_fingerprints WHERE blob_sha256 != ''")?;
    Ok(stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

pub fn active_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
    let mut hashes = active_model_blob_hashes_in(conn)?;
    hashes.extend(active_fingerprint_blob_hashes_in(conn)?);
    Ok(hashes)
}

impl FactorStore {
    pub fn active_fingerprint_blob_hashes(&self) -> Result<BTreeSet<String>> {
        match self.open_ro_if_exists()? {
            Some(conn) => active_fingerprint_blob_hashes_in(&conn),
            None => Ok(BTreeSet::new()),
        }
    }

    pub fn active_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
        active_blob_hashes_in(conn)
    }

    pub fn active_blob_hashes(&self) -> Result<BTreeSet<String>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(BTreeSet::new());
        };
        let tx = conn.transaction()?;
        active_blob_hashes_in(&tx)
    }
}
