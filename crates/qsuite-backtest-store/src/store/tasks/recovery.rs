//! Older daemons committed the archive before completing the scheduler task.
use super::{BacktestStore, Error, Result, TaskStatus, TaskStore, clear_resource_waits, now, task};
use rusqlite::{OptionalExtension, Transaction, params};

struct Pending {
    id: i64,
    run: i64,
    epoch: i64,
    version: i64,
    status: TaskStatus,
}

#[derive(PartialEq)]
struct Manifest {
    positions: usize,
    hashes: Vec<String>,
}

impl Pending {
    // Check the original inputs when recorded. The output is already committed,
    // so this does not resolve the old market snapshot or bind the current one.
    fn inputs_match(&self, tx: &Transaction<'_>) -> Result<bool> {
        let Some(cp) = TaskStore::get_checkpoint_in(tx, self.id)? else {
            return Ok(true);
        };
        let t = task(tx, self.id)?;
        let inputs = serde_json::json!({
            "build": t.strategy_build_id, "source_sha256": t.build_source_sha256,
            "segment": t.segment_seq, "request": t.request,
        });
        Ok(cp.schema_version == 1
            && cp.commit_seq > 0
            && serde_json::from_str::<serde_json::Value>(&cp.cursor_json)
                .is_ok_and(|v| v == inputs)
            && t.request
                .phase
                .as_ref()
                .is_none_or(|p| cp.snapshot_ref.as_deref() == Some(p.manifest_id.as_str())))
    }

    // Only immutable identity and output fields participate. Tags, notes and
    // visibility can be edited independently after publication.
    fn manifest(&self, tx: &Transaction<'_>) -> Result<Option<Manifest>> {
        let parts = tx
            .query_row(
                "SELECT a.position_parts, a.log_parts
             FROM backtest_tasks b
             JOIN tasks t ON t.task_id=b.task_id AND t.study_id=b.study_id
             JOIN strategy_builds s ON s.id=b.strategy_build_id AND s.strategy_id=b.strategy_id
             JOIN strategies st ON st.id=s.strategy_id
             JOIN backtest_runs r ON r.id=b.run_id AND r.study_id=b.study_id AND r.market=st.market
                 AND r.segment_seq=b.segment_seq AND r.strategy_id=b.strategy_id
                 AND r.strategy_build_id=b.strategy_build_id AND r.name IS b.name
                 AND r.source_run_id IS b.source_run_id
             JOIN backtest_archives a ON a.run_id=r.id
             WHERE b.task_id=?1 AND b.run_id=?2 AND t.kind='backtest' AND t.run_epoch>0
               AND NOT EXISTS (SELECT 1 FROM backtest_tasks other
                               WHERE other.run_id=b.run_id AND other.task_id!=b.task_id)
               AND (b.phase_group_id IS NULL OR b.phase_group_id=r.phase_group_id)
               AND CASE WHEN json_valid(b.request_json) AND json_valid(r.metrics_json) THEN
                   r.phase_group_id IS json_extract(b.request_json,'$.phase.group_id')
                   AND r.phase_offset IS json_extract(b.request_json,'$.phase.offset')
                   AND r.phase_count IS json_extract(b.request_json,'$.phase.count')
                   AND r.params_json=json_extract(b.request_json,'$.params')
                   AND r.factor_bindings_json=json_extract(b.request_json,'$.factor_bindings')
                   AND (SELECT count(*) FROM backtest_equity WHERE run_id=r.id)
                        =json_extract(r.metrics_json,'$.trading_days')
                   AND (SELECT count(*) FROM backtest_trades WHERE run_id=r.id)
                        =json_extract(r.metrics_json,'$.total_fills')
               ELSE 0 END",
                params![self.id, self.run],
                |row| Ok((row.get::<_, usize>(0)?, row.get::<_, usize>(1)?)),
            )
            .optional()?;
        let Some((positions, logs)) = parts else {
            return Ok(None);
        };
        if !self.inputs_match(tx)? {
            return Ok(None);
        }
        let mut stmt = tx.prepare(
            "SELECT part,blob_sha256 FROM backtest_archive_chunks WHERE run_id=? ORDER BY part",
        )?;
        let mut rows = stmt.query([self.run])?;
        let mut hashes = Vec::new();
        while let Some(row) = rows.next()? {
            if row.get::<_, usize>(0)? != hashes.len() {
                return Ok(None);
            }
            hashes.push(row.get(1)?);
        }
        Ok((hashes.len() == positions + logs).then_some(Manifest { positions, hashes }))
    }
}

impl BacktestStore {
    /// Reconcile linked results before ordinary recovery and before any claim.
    /// An older startup may already have requeued the same committed result.
    pub fn recover_archived_backtests(&self, verify_block: impl Fn(&str) -> bool) -> Result<()> {
        let pending = {
            let db = self.pool.read();
            let mut stmt = db.prepare(
                "SELECT t.task_id,b.run_id,t.run_epoch,t.state_version,t.status
                 FROM tasks t JOIN backtest_tasks b USING(task_id)
                 WHERE t.kind='backtest' AND t.status IN ('running','queued') AND b.run_id IS NOT NULL",
            )?;
            stmt.query_map([], |r| {
                Ok(Pending {
                    id: r.get(0)?,
                    run: r.get(1)?,
                    epoch: r.get(2)?,
                    version: r.get(3)?,
                    status: r.get(4)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
        };
        for item in pending {
            let manifest = {
                let db = self.pool.read();
                let tx = db.unchecked_transaction()?;
                item.manifest(&tx)?
            };
            // No pooled connection or WAL transaction across filesystem I/O.
            let verified = manifest
                .as_ref()
                .is_some_and(|m| m.hashes.iter().all(|sha| verify_block(sha)));
            self.pool.write_tx(|tx| {
                let error = if verified && item.manifest(tx)? == manifest {
                    None
                } else {
                    Some(format!("回测 #{} 的归档或任务关联无法核验，已停止自动重算", item.run))
                };
                // This recovery-only transition also handles queued -> terminal.
                // Do not manufacture a new claim, execution epoch or wall time.
                let changed = tx.execute(
                    "UPDATE tasks SET status=CASE WHEN ?1 IS NULL THEN 'completed' ELSE 'failed' END,
                         error_message=?1, state_version=state_version+1, updated_at=?2,finished_at=?2,
                         wait_reason=NULL,wait_started_at=NULL
                     WHERE task_id=?3 AND kind='backtest' AND run_epoch=?4 AND state_version=?5
                       AND status=?6 AND EXISTS (SELECT 1 FROM backtest_tasks WHERE task_id=?3 AND run_id=?7)",
                    params![error, now(), item.id, item.epoch, item.version, item.status, item.run],
                )?;
                if changed == 1 {
                    clear_resource_waits(tx, item.id)?;
                }
                Ok::<_, Error>(())
            })?;
        }
        Ok(())
    }
}
