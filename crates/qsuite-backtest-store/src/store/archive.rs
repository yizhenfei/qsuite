use super::{BacktestStore, Result};
use crate::{BacktestArchive, BacktestStoreError as Error};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::BTreeSet;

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
}
