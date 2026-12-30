use super::*;
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use qsuite_factor_types::eval::{CompressedFingerprint, FactorFingerprint};
use sha2::{Digest, Sha256};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicU64, Ordering};

static CONTROL_PLANE_CODEC_OPS: AtomicU64 = AtomicU64::new(0);

/// Total control-plane fingerprint Zlib encode/decode operations executed in this process.
/// Used by regression tests to verify worker->CAS zero-recompression pass-through.
pub fn fingerprint_control_plane_codec_ops() -> u64 {
    CONTROL_PLANE_CODEC_OPS.load(Ordering::Relaxed)
}

impl FactorService {
    pub fn prepare_fingerprint_blob(&self, fp: &FactorFingerprint) -> Result<String> {
        Self::prepare_fingerprint_blob_in(&self.blobs_dir(), fp)
    }

    pub fn prepare_fingerprint_blob_in(blobs_dir: &Path, fp: &FactorFingerprint) -> Result<String> {
        if fp.sample_days.checked_mul(fp.security_count) != Some(fp.data.len()) {
            return Err(FactorServiceError::InvalidInput(
                "fingerprint dimensions do not match its data length".into(),
            ));
        }
        CONTROL_PLANE_CODEC_OPS.fetch_add(1, Ordering::Relaxed);
        let bytes = fp.data.iter().map(|&b| b as u8).collect::<Vec<u8>>();
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&bytes)?;
        let blob = encoder.finish()?;
        Ok(qsuite_storage::blobs::put_blob(blobs_dir, &blob)?)
    }

    /// Writes a worker-compressed, wire-verified Zlib fingerprint straight into CAS
    /// with zero control-plane encoding or decoding.
    pub fn prepare_verified_zlib_blob(
        &self,
        compressed: &[u8],
        expected_sha256: &str,
    ) -> Result<String> {
        Self::prepare_verified_zlib_blob_in(&self.blobs_dir(), compressed, expected_sha256)
    }

    pub fn prepare_verified_zlib_blob_in(
        blobs_dir: &Path,
        compressed: &[u8],
        expected_sha256: &str,
    ) -> Result<String> {
        let actual = format!("{:x}", Sha256::digest(compressed));
        if expected_sha256.len() != 64 || !actual.eq_ignore_ascii_case(expected_sha256) {
            return Err(FactorServiceError::InvalidInput(
                "compressed fingerprint blob digest mismatch".into(),
            ));
        }
        Ok(qsuite_storage::blobs::put_blob(blobs_dir, compressed)?)
    }

    pub fn upsert_compressed_fingerprints(
        &self,
        batch: &[(i64, &CompressedFingerprint)],
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let blobs_dir = self.blobs_dir();
        let mut prepared = Vec::with_capacity(batch.len());
        for &(factor_id, fp) in batch {
            let sha = Self::prepare_verified_zlib_blob_in(
                &blobs_dir,
                &fp.blob_bytes,
                fp.blob_sha256.as_str(),
            )?;
            prepared.push((factor_id, fp, sha));
        }
        let refs: Vec<(i64, &CompressedFingerprint, &str)> = prepared
            .iter()
            .map(|(id, fp, sha)| (*id, *fp, sha.as_str()))
            .collect();
        self.write_tx(|tx| Self::write_compressed_fingerprints_in(tx, &refs))
    }

    pub fn write_compressed_fingerprints_in(
        tx: &Connection,
        batch: &[(i64, &CompressedFingerprint, &str)],
    ) -> Result<()> {
        let mut stmt = tx.prepare_cached(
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
            if fp.sample_days.checked_mul(fp.security_count) != Some(fp.expanded_len) {
                return Err(FactorServiceError::InvalidInput(
                    "compressed fingerprint dimensions mismatch".into(),
                ));
            }
            stmt.execute(params![
                factor_id,
                fp.fp_config_hash.as_str(),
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
                return Err(FactorServiceError::InvalidInput(
                    "fingerprint dimensions do not match its data length".into(),
                ));
            }
            stmt.execute(params![
                factor_id,
                fp.fp_config_hash.as_str(),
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
    pub fn visit_accepted_fingerprints_in_arena(
        &self,
        arena_id: i64,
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
                     JOIN mining_arena_factors rf ON rf.factor_id=f.id
                     WHERE rf.arena_id={arena_id} AND f.kind='expr' AND rf.status='accepted'
                       AND fp.fp_config_hash=? AND fp.security_count=?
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
pub(crate) struct RawFingerprintRow {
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
    pub(crate) _blob_sha256: String,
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
            _blob_sha256: self.blob_sha256,
        })
    }
}

impl RawFingerprintRow {
    pub(crate) fn decode(self) -> Result<(i64, FactorFingerprint)> {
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
            _blob_sha256: _,
            compressed_blob,
        } = self;
        let expected = sample_days.checked_mul(security_count).ok_or_else(|| {
            FactorServiceError::Storage("stored fingerprint dimensions overflow".into())
        })?;
        let mut bytes = Vec::with_capacity(expected.min(1024 * 1024));
        CONTROL_PLANE_CODEC_OPS.fetch_add(1, Ordering::Relaxed);
        ZlibDecoder::new(compressed_blob.as_slice())
            .take((expected as u64).saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() != expected {
            return Err(FactorServiceError::Storage(format!(
                "stored fingerprint has {} bytes, expected {expected}",
                bytes.len()
            )));
        }
        Ok((
            factor_id,
            FactorFingerprint {
                fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(fp_config_hash)
                    .map_err(FactorServiceError::Storage)?,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedExprFpMeta {
    pub factor_id: i64,
    pub expr_hash: String,
    pub fp: Option<(String, usize)>,
}

pub struct PreparedRawFingerprint<'a> {
    pub factor_id: i64,
    pub fp_config_hash: &'a str,
    pub data_latest_date: &'a str,
    pub start_date: &'a str,
    pub end_date: &'a str,
    pub universe: &'a str,
    pub neutralize: &'a str,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub blob_sha256: &'a str,
}

impl FactorService {
    pub fn prepare_raw_fingerprint_blob(
        &self,
        bytes: &[u8],
        is_zlib: bool,
        expected_expanded: usize,
    ) -> Result<String> {
        let blobs_dir = self.blobs_dir();
        if is_zlib {
            Ok(qsuite_storage::blobs::put_blob(&blobs_dir, bytes)?)
        } else {
            if bytes.len() != expected_expanded {
                return Err(FactorServiceError::InvalidInput(
                    "fingerprint dimensions do not match its data length".into(),
                ));
            }
            CONTROL_PLANE_CODEC_OPS.fetch_add(1, Ordering::Relaxed);
            let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
            encoder.write_all(bytes)?;
            let blob = encoder.finish()?;
            Ok(qsuite_storage::blobs::put_blob(&blobs_dir, &blob)?)
        }
    }

    pub fn write_raw_fingerprints_in(
        tx: &Connection,
        batch: &[PreparedRawFingerprint<'_>],
    ) -> Result<()> {
        let mut stmt = tx.prepare_cached(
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
        for item in batch {
            if item.sample_days.checked_mul(item.security_count).is_none() {
                return Err(FactorServiceError::InvalidInput(
                    "fingerprint dimensions overflow".into(),
                ));
            }
            stmt.execute(params![
                item.factor_id,
                item.fp_config_hash,
                item.data_latest_date,
                item.start_date,
                item.end_date,
                item.universe,
                item.neutralize,
                item.sample_days,
                item.security_count,
                item.coverage_ratio,
                item.blob_sha256,
                now(),
            ])?;
        }
        Ok(())
    }

    pub fn list_accepted_expr_fingerprint_meta_page_in_arena(
        &self,
        arena_id: i64,
        fp_config_hash: &str,
        dims: (usize, usize),
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        self.list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
            arena_id,
            fp_config_hash,
            dims,
            after_id,
            limit,
            None,
        )
    }

    pub fn list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
        &self,
        arena_id: i64,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
        after_id: i64,
        limit: usize,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_hash, fp.blob_sha256, fp.sample_days, fp.security_count
             FROM mining_arena_factors rf
             JOIN mining_arenas ma ON ma.id = rf.arena_id
             JOIN factor_evals e ON e.id = rf.eval_id
             JOIN factors f ON f.id = rf.factor_id
             LEFT JOIN factor_fingerprints fp
               ON fp.factor_id = f.id
              AND fp.fp_config_hash = ?2
              AND fp.security_count = ?3
              AND fp.sample_days = ?4
              AND fp.blob_sha256 != ''
             WHERE rf.arena_id = ?1
               AND e.ic_horizon = COALESCE(?7, ma.ic_horizon)
               AND rf.status = 'accepted' AND f.kind = 'expr'
               AND f.id > ?5
             ORDER BY f.id ASC
             LIMIT ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    arena_id,
                    fp_config_hash,
                    security_count,
                    sample_days,
                    after_id,
                    limit as i64,
                    ic_horizon
                ],
                |row| {
                    let factor_id: i64 = row.get(0)?;
                    let expr_hash: String = row.get(1)?;
                    let blob_sha: Option<String> = row.get(2)?;
                    let fp = match blob_sha {
                        Some(sha) => {
                            let sd: usize = row.get(3)?;
                            let sc: usize = row.get(4)?;
                            Some((sha, sd.saturating_mul(sc)))
                        }
                        None => None,
                    };
                    Ok(AcceptedExprFpMeta {
                        factor_id,
                        expr_hash,
                        fp,
                    })
                },
            )?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn list_accepted_expr_fingerprint_meta_page(
        &self,
        study_id: i64,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_hash, fp.blob_sha256, fp.sample_days, fp.security_count
             FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             LEFT JOIN factor_fingerprints fp
               ON fp.factor_id = f.id
              AND fp.fp_config_hash = ?2
              AND fp.security_count = ?3
              AND fp.sample_days = ?4
              AND fp.blob_sha256 != ''
             WHERE sf.study_id = ?1 AND sf.status = 'accepted' AND f.kind = 'expr'
               AND f.id > ?5
             ORDER BY f.id ASC
             LIMIT ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    study_id,
                    fp_config_hash,
                    security_count,
                    sample_days,
                    after_id,
                    limit as i64
                ],
                |row| {
                    let factor_id: i64 = row.get(0)?;
                    let expr_hash: String = row.get(1)?;
                    let blob_sha: Option<String> = row.get(2)?;
                    let fp = match blob_sha {
                        Some(sha) => {
                            let sd: usize = row.get(3)?;
                            let sc: usize = row.get(4)?;
                            Some((sha, sd.saturating_mul(sc)))
                        }
                        None => None,
                    };
                    Ok(AcceptedExprFpMeta {
                        factor_id,
                        expr_hash,
                        fp,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn list_accepted_fingerprint_meta_page_in_arena(
        &self,
        arena_id: i64,
        fp_config_hash: &str,
        dims: (usize, usize),
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        self.list_accepted_fingerprint_meta_page_in_arena_for_horizon(
            arena_id,
            fp_config_hash,
            dims,
            after_id,
            limit,
            None,
        )
    }

    pub fn list_accepted_fingerprint_meta_page_in_arena_for_horizon(
        &self,
        arena_id: i64,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
        after_id: i64,
        limit: usize,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_hash, fp.blob_sha256, fp.sample_days, fp.security_count
             FROM mining_arena_factors rf
             JOIN mining_arenas ma ON ma.id = rf.arena_id
             JOIN factor_evals e ON e.id = rf.eval_id
             JOIN factors f ON f.id = rf.factor_id
             LEFT JOIN factor_fingerprints fp
               ON fp.factor_id = f.id
              AND fp.fp_config_hash = ?2
              AND fp.security_count = ?3
              AND fp.sample_days = ?4
              AND fp.blob_sha256 != ''
             WHERE rf.arena_id = ?1
               AND e.ic_horizon = COALESCE(?7, ma.ic_horizon)
               AND rf.status = 'accepted'
               AND f.id > ?5
             ORDER BY f.id ASC
             LIMIT ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    arena_id,
                    fp_config_hash,
                    security_count,
                    sample_days,
                    after_id,
                    limit as i64,
                    ic_horizon
                ],
                |row| {
                    let factor_id: i64 = row.get(0)?;
                    let expr_hash: String = row.get(1)?;
                    let blob_sha: Option<String> = row.get(2)?;
                    let fp = match blob_sha {
                        Some(sha) => {
                            let sd: usize = row.get(3)?;
                            let sc: usize = row.get(4)?;
                            Some((sha, sd.saturating_mul(sc)))
                        }
                        None => None,
                    };
                    Ok(AcceptedExprFpMeta {
                        factor_id,
                        expr_hash,
                        fp,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn list_accepted_fingerprint_meta_page(
        &self,
        study_id: i64,
        fp_config_hash: &str,
        (security_count, sample_days): (usize, usize),
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<AcceptedExprFpMeta>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare_cached(
            "SELECT f.id, f.expr_hash, fp.blob_sha256, fp.sample_days, fp.security_count
             FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             LEFT JOIN factor_fingerprints fp
               ON fp.factor_id = f.id
              AND fp.fp_config_hash = ?2
              AND fp.security_count = ?3
              AND fp.sample_days = ?4
              AND fp.blob_sha256 != ''
             WHERE sf.study_id = ?1 AND sf.status = 'accepted'
               AND f.id > ?5
             ORDER BY f.id ASC
             LIMIT ?6",
        )?;
        let rows = stmt
            .query_map(
                params![
                    study_id,
                    fp_config_hash,
                    security_count,
                    sample_days,
                    after_id,
                    limit as i64
                ],
                |row| {
                    let factor_id: i64 = row.get(0)?;
                    let expr_hash: String = row.get(1)?;
                    let blob_sha: Option<String> = row.get(2)?;
                    let fp = match blob_sha {
                        Some(sha) => {
                            let sd: usize = row.get(3)?;
                            let sc: usize = row.get(4)?;
                            Some((sha, sd.saturating_mul(sc)))
                        }
                        None => None,
                    };
                    Ok(AcceptedExprFpMeta {
                        factor_id,
                        expr_hash,
                        fp,
                    })
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    /// Pure SQLite fingerprint metadata lookup returning CAS `BlobSha256` pointers (zero disk I/O).
    pub fn list_fingerprints(
        &self,
        fp_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<Vec<qsuite_factor_types::FingerprintRecord>> {
        self.fingerprint_entries(fp_config_hash, factor_ids)?
            .into_iter()
            .map(|(_, record)| record)
            .collect()
    }

    /// Separate a failed lookup from individual malformed entries that can be recomputed.
    pub fn fingerprint_entries(
        &self,
        fp_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<Vec<(i64, Result<qsuite_factor_types::FingerprintRecord>)>> {
        if factor_ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let db = conn.transaction()?;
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
                output.push((
                    row.get(0)?,
                    FingerprintMetadata::read(row)
                        .map_err(FactorServiceError::from)
                        .and_then(FingerprintMetadata::into_record),
                ));
            }
        }
        Ok(output)
    }
}

impl FingerprintMetadata {
    fn into_record(self) -> Result<qsuite_factor_types::FingerprintRecord> {
        use qsuite_factor_types::{BlobSha256, FingerprintConfigHash, FingerprintRecord};
        Ok(FingerprintRecord {
            factor_id: self.factor_id,
            fp_config_hash: FingerprintConfigHash::new(self.fp_config_hash)
                .map_err(FactorServiceError::Storage)?,
            data_latest_date: self.data_latest_date.parse().map_err(|e| {
                FactorServiceError::Storage(format!("factor_fingerprints.data_latest_date: {e}"))
            })?,
            start_date: self.start_date.parse().map_err(|e| {
                FactorServiceError::Storage(format!("factor_fingerprints.start_date: {e}"))
            })?,
            end_date: self.end_date.parse().map_err(|e| {
                FactorServiceError::Storage(format!("factor_fingerprints.end_date: {e}"))
            })?,
            universe: self.universe,
            neutralize: self.neutralize.parse().map_err(|e| {
                FactorServiceError::Storage(format!("factor_fingerprints.neutralize: {e}"))
            })?,
            sample_days: self.sample_days,
            security_count: self.security_count,
            coverage_ratio: self.coverage_ratio,
            blob_sha256: BlobSha256::new(self.blob_sha256.to_ascii_lowercase())
                .map_err(FactorServiceError::Storage)?,
        })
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
                FactorServiceError::Storage("factor v16 migration requires blobs_dir".into())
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
        return Err(FactorServiceError::Storage(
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
    hashes.extend(active_shard_checkpoint_blob_hashes_in(conn)?);
    // Retained backups from before factor v46 have no CNE5 table.
    if conn
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_cne5_evals'")?
        .exists([])?
    {
        let mut stmt = conn.prepare(
            "SELECT DISTINCT daily_blob_sha256 FROM factor_cne5_evals WHERE daily_blob_sha256 IS NOT NULL",
        )?;
        for hash in stmt.query_map([], |row| row.get::<_, String>(0))? {
            let hash = hash?;
            qsuite_storage::blobs::validate_sha256(&hash)?;
            hashes.insert(hash);
        }
    }
    Ok(hashes)
}

impl FactorService {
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
