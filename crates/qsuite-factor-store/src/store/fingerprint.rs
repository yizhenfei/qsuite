use super::*;
use flate2::{Compression, read::ZlibDecoder, write::ZlibEncoder};
use qsuite_eval::FactorFingerprint;
use std::io::{Read, Write};

fn has_fingerprint_table(conn: &Connection) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_schema
                        WHERE type = 'table' AND name = 'factor_fingerprints')",
        [],
        |row| row.get(0),
    )
}

impl FactorStore {
    pub fn upsert_fingerprint(&self, factor_id: i64, fp: &FactorFingerprint) -> Result<()> {
        if fp.sample_days.checked_mul(fp.security_count) != Some(fp.data.len()) {
            return Err(FactorStoreError::InvalidInput(
                "fingerprint dimensions do not match its data length".into(),
            ));
        }
        let bytes = fp.data.iter().map(|&b| b as u8).collect::<Vec<u8>>();
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&bytes)?;
        let blob = encoder.finish()?;

        self.open_rw()?.execute(
            "INSERT INTO factor_fingerprints (
                factor_id, fp_config_hash, data_latest_date, start_date, end_date, universe,
                neutralize, sample_days, security_count, coverage_ratio, fingerprint_blob, created_at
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
                fingerprint_blob = excluded.fingerprint_blob",
            params![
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
                blob,
                now(),
            ],
        )?;
        Ok(())
    }

    pub fn list_accepted_fingerprints(
        &self,
        fp_config_hash: &str,
    ) -> Result<Vec<(i64, FactorFingerprint)>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        if !has_fingerprint_table(&tx)? {
            return Ok(Vec::new());
        }
        let mut stmt = tx.prepare(
            "SELECT fp.* FROM factor_fingerprints fp
            JOIN factors f ON f.id = fp.factor_id
            WHERE f.status = 'accepted' AND fp.fp_config_hash = ?1
            ORDER BY f.id ASC",
        )?;
        let mut rows = stmt.query([fp_config_hash])?;
        let mut fingerprints = Vec::new();
        while let Some(row) = rows.next()? {
            fingerprints.push((row.get("factor_id")?, read_fingerprint(row)?));
        }
        Ok(fingerprints)
    }

    pub fn list_missing_fingerprint_factors(
        &self,
        fp_config_hash: &str,
    ) -> Result<Vec<FactorRecord>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let tx = conn.transaction()?;
        let (sql, hashes): (&str, &[&str]) = if !has_fingerprint_table(&tx)? {
            (
                "SELECT id FROM factors WHERE status = 'accepted' ORDER BY id ASC",
                &[],
            )
        } else {
            (
                "SELECT f.id FROM factors f
                WHERE f.status = 'accepted' AND NOT EXISTS (
                    SELECT 1 FROM factor_fingerprints fp
                    WHERE fp.factor_id = f.id AND fp.fp_config_hash = ?1
                )
                ORDER BY f.id ASC",
                &[fp_config_hash],
            )
        };
        let mut stmt = tx.prepare(sql)?;
        stmt.query_map(rusqlite::params_from_iter(hashes), |row| row.get(0))?
            .map(|id| record(&tx, id?))
            .collect()
    }

    pub fn find_factor_by_hash(&self, expr_hash: &str) -> Result<Option<FactorRecord>> {
        let Some(mut conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let tx = conn.transaction()?;
        let id = tx
            .query_row(
                "SELECT id FROM factors WHERE expr_hash = ?1",
                [expr_hash],
                |r| r.get(0),
            )
            .optional()?;
        id.map(|id| record(&tx, id)).transpose()
    }
}

fn read_fingerprint(row: &rusqlite::Row<'_>) -> Result<FactorFingerprint> {
    let sample_days: usize = row.get("sample_days")?;
    let security_count: usize = row.get("security_count")?;
    let expected = sample_days.checked_mul(security_count).ok_or_else(|| {
        FactorStoreError::Storage("stored fingerprint dimensions overflow".into())
    })?;
    let blob: Vec<u8> = row.get("fingerprint_blob")?;
    let mut bytes = Vec::new();
    ZlibDecoder::new(blob.as_slice())
        .take((expected as u64).saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() != expected {
        return Err(FactorStoreError::Storage(format!(
            "stored fingerprint has {} bytes, expected {expected}",
            bytes.len()
        )));
    }
    Ok(FactorFingerprint {
        fp_config_hash: row.get("fp_config_hash")?,
        data_latest_date: parse_stored(row.get("data_latest_date")?)?,
        start_date: parse_stored(row.get("start_date")?)?,
        end_date: parse_stored(row.get("end_date")?)?,
        universe: row.get("universe")?,
        neutralize: parse_stored(row.get("neutralize")?)?,
        sample_days,
        security_count,
        coverage_ratio: row.get("coverage_ratio")?,
        data: bytes.into_iter().map(|b| b as i8).collect(),
    })
}
