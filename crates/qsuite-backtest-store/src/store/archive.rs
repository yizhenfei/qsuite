use super::{BacktestStore, Result};
use crate::{BacktestArchive, BacktestStoreError as Error};
use rusqlite::{Connection, OptionalExtension, Transaction, params, params_from_iter};
use std::collections::{BTreeMap, BTreeSet, HashSet};

impl BacktestArchive {
    pub(super) fn save_in(&self, tx: &Transaction<'_>, run: i64) -> Result<()> {
        if self.positions.is_empty() || self.logs.is_empty() {
            return Err(Error::InvalidInput("incomplete backtest archive".into()));
        }
        tx.execute(
            "INSERT INTO backtest_archives(run_id,position_parts,log_parts) VALUES(?,?,?)",
            params![run, self.positions.len(), self.logs.len()],
        )?;
        let mut statement = tx.prepare(
            "INSERT INTO backtest_archive_chunks(run_id,part,blob_sha256) VALUES(?,?,?)",
        )?;
        for (part, hash) in self.positions.iter().chain(&self.logs).enumerate() {
            qsuite_storage::blobs::validate_sha256(hash)?;
            statement.execute(params![run, part, hash])?;
        }
        Ok(())
    }
}

impl BacktestStore {
    pub fn active_archive_hashes_in(db: &Connection) -> Result<BTreeSet<String>> {
        if !db
            .prepare(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='backtest_archive_chunks'",
            )?
            .exists([])?
        {
            return Ok(BTreeSet::new());
        }
        Ok(db
            .prepare("SELECT DISTINCT blob_sha256 FROM backtest_archive_chunks")?
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    // A missing manifest denotes a legacy run. A missing part of an archived
    // run is corruption and must never be translated to an empty export.
    pub fn archive_chunk_in_study(
        &self,
        study: i64,
        max: i32,
        run: i64,
        kind: &str,
        part: usize,
    ) -> Result<Option<(String, usize)>> {
        let db = self.pool.read();
        let tx = db.unchecked_transaction()?;
        let counts = tx
            .query_row(
                "SELECT a.position_parts,a.log_parts FROM backtest_runs r
             LEFT JOIN backtest_archives a ON r.id=a.run_id
             WHERE r.id=? AND r.study_id=? AND r.segment_seq<=?",
                params![run, study, max],
                |r| Ok((r.get::<_, Option<usize>>(0)?, r.get::<_, Option<usize>>(1)?)),
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("run {run}")))?;
        let (Some(positions), Some(logs)) = counts else {
            return Ok(None);
        };
        let (base, count) = match kind {
            "positions" => (0, positions),
            "logs" => (positions, logs),
            _ => return Err(Error::InvalidInput("unknown archive kind".into())),
        };
        if part >= count {
            return Err(Error::InvalidInput("archive part out of bounds".into()));
        }
        let hash = tx.query_row(
            "SELECT blob_sha256 FROM backtest_archive_chunks WHERE run_id=? AND part=?",
            params![run, base + part],
            |r| r.get(0),
        )?;
        Ok(Some((hash, count)))
    }

    /// Returns ordered log archive blob SHA-256 hashes for visible runs that have a manifest row.
    /// Legacy runs without a `backtest_archives` row are omitted from the returned map.
    pub fn archive_log_hashes_by_run_ids_in_study(
        &self,
        study: i64,
        max: i32,
        run_ids: &[i64],
    ) -> Result<BTreeMap<i64, Vec<String>>> {
        self.archive_hashes_in_study(study, max, run_ids, false)
    }

    /// Position blocks in part order. A missing manifest and a damaged block
    /// index must remain distinguishable when reading historical results.
    pub fn archive_position_hashes_by_run_ids_in_study(
        &self,
        study: i64,
        max: i32,
        run_ids: &[i64],
    ) -> Result<BTreeMap<i64, Vec<String>>> {
        self.archive_hashes_in_study(study, max, run_ids, true)
    }

    fn archive_hashes_in_study(
        &self,
        study: i64,
        max: i32,
        run_ids: &[i64],
        positions: bool,
    ) -> Result<BTreeMap<i64, Vec<String>>> {
        let (kind, count, parts) = if positions {
            (
                "position",
                "a.position_parts",
                "c.part >= 0 AND c.part < a.position_parts",
            )
        } else {
            (
                "log",
                "a.log_parts",
                "c.part >= a.position_parts AND c.part < a.position_parts + a.log_parts",
            )
        };
        let mut unique = Vec::with_capacity(run_ids.len());
        let mut seen = HashSet::with_capacity(run_ids.len());
        for &id in run_ids {
            if seen.insert(id) {
                unique.push(id);
            }
        }
        if unique.is_empty() {
            return Ok(BTreeMap::new());
        }
        let db = self.pool.read();
        let tx = db.unchecked_transaction()?;
        let mut expected_counts: BTreeMap<i64, usize> = BTreeMap::new();
        let mut out: BTreeMap<i64, Vec<String>> = BTreeMap::new();
        for chunk in unique.chunks(500) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(",");
            let mut bind: Vec<rusqlite::types::Value> = Vec::with_capacity(2 + chunk.len());
            bind.push(study.into());
            bind.push(max.into());
            for &id in chunk {
                bind.push(id.into());
            }
            let manifest_sql = format!(
                "SELECT r.id, {count}
                 FROM backtest_runs r
                 INNER JOIN backtest_archives a ON r.id = a.run_id
                 WHERE r.study_id = ? AND r.segment_seq <= ? AND r.id IN ({placeholders})
                 ORDER BY r.id ASC"
            );
            let mut mstmt = tx.prepare(&manifest_sql)?;
            let mrows = mstmt.query_map(params_from_iter(bind.clone()), |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, usize>(1)?))
            })?;
            for mrow in mrows {
                let (run_id, part_count) = mrow?;
                expected_counts.insert(run_id, part_count);
                out.entry(run_id).or_default();
            }
            let chunk_sql = format!(
                "SELECT r.id, c.blob_sha256
                 FROM backtest_runs r
                 INNER JOIN backtest_archives a ON r.id = a.run_id
                 INNER JOIN backtest_archive_chunks c
                   ON c.run_id = r.id
                  AND {parts}
                 WHERE r.study_id = ? AND r.segment_seq <= ? AND r.id IN ({placeholders})
                 ORDER BY r.id ASC, c.part ASC"
            );
            let mut cstmt = tx.prepare(&chunk_sql)?;
            let crows = cstmt.query_map(params_from_iter(bind), |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?;
            for crow in crows {
                let (run_id, hash) = crow?;
                out.entry(run_id).or_default().push(hash);
            }
        }
        for (run_id, expected) in expected_counts {
            let actual = out.get(&run_id).map_or(0, Vec::len);
            if actual != expected {
                return Err(Error::InvalidInput(format!(
                    "incomplete backtest {kind} archive for run {run_id}: expected {expected} parts, found {actual}"
                )));
            }
        }
        Ok(out)
    }
}
