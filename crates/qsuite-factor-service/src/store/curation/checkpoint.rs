use super::*;
use qsuite_storage::tasks::{TaskCheckpoint, TaskStore};

impl FactorService {
    pub fn seed_checkpoint_cursor_in(db: &Connection, id: i64) -> rusqlite::Result<String> {
        db.query_row(
            "SELECT json_object('segment',r.segment_seq,'phase',t.stage,
                      'evaluated',t.progress_done,'total',coalesce(t.progress_total,0))
             FROM study_seed_runs r JOIN tasks t USING(task_id)
             WHERE r.task_id=? AND r.study_id=t.study_id AND t.kind='seed'",
            [id],
            |row| row.get(0),
        )
    }

    /// A pre-upgrade worker bound its snapshot while selecting, without
    /// advancing the cursor when entering evaluation or committing a batch.
    /// Only that exact initial cursor is recoverable from the durable records.
    pub fn validate_seed_checkpoint_in(
        db: &Connection,
        id: i64,
        cp: &TaskCheckpoint,
    ) -> Result<()> {
        let mismatch = || invalid("checkpoint does not match committed task inputs");
        let expected: serde_json::Value =
            serde_json::from_str(&Self::seed_checkpoint_cursor_in(db, id)?)?;
        let cursor: serde_json::Value = serde_json::from_str(&cp.cursor_json)?;
        let run = seed_run_by_id(db, id)?;
        let selecting = serde_json::json!({"segment":run.segment_seq,"phase":"selecting","evaluated":0,"total":0});
        let legacy = cp.commit_seq == 1 && cursor == selecting && expected["phase"] == "evaluating";
        if cp.task_id != id
            || cp.schema_version != 1
            || cp.commit_seq < 1
            || (!legacy && cursor != expected)
            || !resumed_snapshot_in(db, cp)?
        {
            return Err(mismatch());
        }
        let frozen = db
            .query_row(
                "SELECT candidate_ids_json FROM study_seed_inputs WHERE task_id=?",
                [id],
                |r| r.get::<_, String>(0),
            )
            .optional()?;
        let done = run.evaluated_count;
        let total = run.candidates_total;
        let pending_selection = expected == selecting;
        if frozen.is_none() && !pending_selection {
            return Err(mismatch());
        }
        let ids: Vec<i64> = serde_json::from_str(frozen.as_deref().unwrap_or("[]"))?;
        let unique: HashSet<_> = ids.iter().copied().collect();
        if unique.len() != ids.len()
            || (!pending_selection && total != ids.len())
            || done > total
            || run.synced_count.checked_add(run.already_in_study_count) != Some(done)
        {
            return Err(mismatch());
        }
        let mut stmt = db.prepare(
            "SELECT i.factor_id, i.eval_cache_hit, e.id, i.cached_eval_id
             FROM study_seed_run_items i
             LEFT JOIN study_segment_evals se ON se.study_id=?2 AND se.segment_seq=?3 AND se.factor_id=i.factor_id
             LEFT JOIN factor_evals e ON e.id=se.eval_id AND e.factor_id=i.factor_id
             WHERE i.run_id=?1")?;
        let mut rows = stmt.query(params![id, run.study_id, run.segment_seq])?;
        let mut committed = HashSet::new();
        let mut hits = 0;
        while let Some(row) = rows.next()? {
            let factor = row.get::<_, i64>(0)?;
            let hit = row.get::<_, bool>(1)?;
            let eval = row.get::<_, Option<i64>>(2)?;
            let cached = row.get::<_, Option<i64>>(3)?;
            if !unique.contains(&factor)
                || !committed.insert(factor)
                || eval.is_none()
                || hit != cached.is_some()
                || (hit && cached != eval)
            {
                return Err(mismatch());
            }
            hits += usize::from(hit);
        }
        if committed.len() != done || hits != run.eval_cache_hits {
            return Err(mismatch());
        }
        if let Some(report) = &run.report {
            let synced: HashSet<_> = report.synced_factor_ids.iter().copied().collect();
            if report.study_id != run.study_id
                || report.segment_seq != run.segment_seq
                || report.candidates_eligible != total
                || report.evaluated_count != done
                || report.synced_count != run.synced_count
                || report.eval_cache_hits != hits
                || report.already_in_study_count != run.already_in_study_count
                || synced.len() != report.synced_factor_ids.len()
                || synced.len() != report.synced_count
                || !synced.is_subset(&committed)
            {
                return Err(mismatch());
            }
        } else if done != 0 {
            return Err(mismatch());
        }
        Ok(())
    }
}

/// Keep the cursor in the existing progress transaction. Local, non-cluster
/// runs have no bound market checkpoint and must not fabricate a binding.
pub(super) fn advance(tx: &Transaction<'_>, id: i64) -> Result<()> {
    let Some(mut cp) = TaskStore::get_checkpoint_in(tx, id)? else {
        return Ok(());
    };
    let cursor = FactorService::seed_checkpoint_cursor_in(tx, id)?;
    if cursor == cp.cursor_json {
        return Ok(());
    }
    let epoch = tx.query_row("SELECT run_epoch FROM tasks WHERE task_id=?", [id], |r| {
        r.get(0)
    })?;
    cp.cursor_json = cursor;
    cp.commit_seq = cp
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| invalid("seed checkpoint sequence overflow"))?;
    cp.updated_at = now();
    TaskStore::upsert_checkpoint_in(tx, epoch, &cp)?;
    Ok(())
}
