use super::*;

#[derive(Clone, Copy, Debug)]
pub(in crate::store) struct BuildClock {
    task_id: i64,
    epoch: i64,
    start: std::time::Instant,
}

impl FactorService {
    /// Scope this handle to one scheduler invocation, including all its retries.
    /// Offline callers without a scheduler start have no elapsed time to infer.
    pub fn with_factor_set_clock(
        mut self,
        task_id: i64,
        epoch: i64,
        start: std::time::Instant,
    ) -> Self {
        self.factor_set_clock = Some(BuildClock {
            task_id,
            epoch,
            start,
        });
        self
    }

    pub(super) fn finish_static_build_in(
        &self,
        tx: &Transaction<'_>,
        task_id: i64,
        epoch: i64,
        version: i64,
    ) -> Result<()> {
        if let Some(clock) = self.factor_set_clock {
            if (clock.task_id, clock.epoch) != (task_id, epoch) {
                return Err(Conflict(format!("mismatched factor set clock #{task_id}")));
            }
            if tx.execute(
                "UPDATE task_stats SET total_wall_ms=total_wall_ms+?1
                     WHERE task_id=?2 AND last_run_epoch=?3 AND is_finalized=0",
                params![clock.start.elapsed().as_millis() as i64, task_id, epoch],
            )? != 1
            {
                return Err(Conflict(format!("stale factor set clock #{task_id}")));
            }
        }
        TaskStore::transition_task_state_in(tx, task_id, version, TaskStatus::Completed, &now())?;
        Ok(())
    }

    /// Older daemons could commit the non-rolling result and stop before marking
    /// the task completed. A matching publication needs no new selection or work.
    pub fn finish_saved_static_factor_set(&self, task_id: i64, epoch: i64) -> Result<bool> {
        let has_result = self
            .pool
            .read()
            .prepare(
                "SELECT 1 FROM study_factor_set_tasks b JOIN study_factor_sets s ON s.id=b.set_id
             WHERE b.task_id=? AND (s.factor_count<>0 OR s.eval_config_hash IS NOT NULL OR s.quota_shortfalls_json IS NOT NULL OR EXISTS(
                 SELECT 1 FROM study_factor_set_items WHERE set_id=s.id))",
            )?
            .exists([task_id])?;
        if !has_result {
            return Ok(false);
        }

        self.write_tx(|tx| {
            let (set_id, segment, raw, count, hash, version, shortfalls) = tx.query_row(
                "SELECT s.id,b.segment_seq,s.spec_json,s.factor_count,s.eval_config_hash,t.state_version,s.quota_shortfalls_json
                 FROM study_factor_set_tasks b JOIN tasks t USING(task_id)
                 JOIN study_factor_sets s ON s.id=b.set_id AND s.study_id=b.study_id
                 WHERE b.task_id=? AND t.run_epoch=? AND t.status='running'
                   AND t.kind='factor_set' AND t.study_id=b.study_id
                   AND b.task_id=(SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=s.id)",
                params![task_id,epoch],
                |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i32>(1)?,r.get::<_,String>(2)?,
                        r.get::<_,i64>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,i64>(5)?,r.get::<_,Option<String>>(6)?)),
            ).optional()?.ok_or_else(||Conflict(format!("stale factor set task #{task_id}")))?;
            let spec: FactorSetFilterSpec = serde_json::from_str(&raw)?;
            if spec.is_rolling() {
                return Ok(false);
            }

            // No task_id was stored on old member rows. A retry sharing the set
            // with an earlier attempt cannot prove which task wrote those rows.
            let invalid = || Conflict(format!("cannot verify saved result of factor set task #{task_id}"));
            let cp = TaskStore::get_checkpoint_in(tx, task_id)?.ok_or_else(invalid)?;
            let inputs = serde_json::json!({"set_id":set_id,"segment":segment,"spec":raw});
            let progress = match build_progress(&cp, &inputs)? {
                Some(SavedProgress::Orthogonal(p)) if spec.max_abs_rank_corr.is_some() => Some(p),
                None if spec.max_abs_rank_corr.is_none() => None,
                _ => return Err(invalid()),
            };
            if count <= 0
                || spec.is_point_in_time() != hash.is_some()
                || !resumed_snapshot_in(tx, &cp)?
                || !tx.prepare(
                    "SELECT 1 FROM study_factor_set_inputs WHERE task_id=?1
                     AND NOT EXISTS(SELECT 1 FROM study_factor_set_tasks WHERE set_id=?2 AND task_id<>?1)",
                )?.exists(params![task_id,set_id])?
            {
                return Err(invalid());
            }
            let valid = tx.prepare(
                "SELECT 1 WHERE (SELECT count(*) FROM study_factor_set_items WHERE set_id=?1)=?2
                 AND NOT EXISTS (
                     SELECT 1 FROM study_factor_set_items i WHERE i.set_id=?1 AND (
                        (NOT EXISTS(SELECT 1 FROM study_factor_set_inputs f
                                    WHERE f.task_id=?3 AND f.factor_id=i.factor_id)
                         AND i.factor_id NOT IN (SELECT value FROM json_each(?4)))
                        OR (?5 IS NOT NULL AND NOT EXISTS(SELECT 1 FROM factor_evals e
                            WHERE e.factor_id=i.factor_id AND e.eval_config_hash=?5
                              AND (?6 IS NULL OR e.end_date<=?6) AND (?7 IS NULL OR e.start_date>=?7)))))",
            )?.exists(params![set_id,count,task_id,serde_json::to_string(&spec.include_ids)?,hash,
                    spec.eval_end.map(|d|d.to_string()),spec.eval_start.map(|d|d.to_string())])?;
            if !valid || !items_match(tx,set_id,&spec,count,shortfalls,progress)? {
                return Err(invalid());
            }
            self.finish_static_build_in(tx, task_id, epoch, version)?;
            Ok(true)
        })
    }
}

fn items_match(
    tx: &Transaction<'_>,
    set: i64,
    spec: &FactorSetFilterSpec,
    count: i64,
    raw: Option<String>,
    progress: Option<FactorSetProgress>,
) -> Result<bool> {
    if spec.max_factors.is_some_and(|cap| count as usize > cap) {
        return Ok(false);
    }
    let shortfalls = parse_shortfalls_json(raw)?;
    let mut representatives = HashMap::new();
    if let Some(saved) = progress {
        if saved.input_digest.is_empty() || saved.representatives.len() > saved.processed {
            return Ok(false);
        }
        for (id, folded) in saved.representatives {
            if representatives.insert(id, folded).is_some() {
                return Ok(false);
            }
        }
    }
    if spec.exact_orthogonal && representatives.len() != count as usize {
        return Ok(false);
    }
    let mut tracker = QuotaTracker::new(
        spec.resolved_field_group_quotas().map_err(InvalidInput)?,
        spec.max_factors,
    );
    let mut stmt = tx.prepare(
        "SELECT f.field_groups_json,i.factor_id,i.folded_count FROM study_factor_set_items i
        JOIN factors f ON f.id=i.factor_id WHERE i.set_id=?",
    )?;
    let mut rows = stmt.query([set])?;
    while let Some(row) = rows.next()? {
        let id = row.get::<_, i64>(1)?;
        let folded = row.get::<_, usize>(2)?;
        // Approximate screening applies exclusions, add-backs and quotas
        // after its last checkpoint. Exact screening publishes its winners.
        if spec.max_abs_rank_corr.is_some() {
            let expected = representatives.get(&id).copied().or_else(|| {
                (!spec.exact_orthogonal && spec.include_ids.contains(&id)).then_some(0)
            });
            if expected != Some(folded) {
                return Ok(false);
            }
        } else if folded != 0 {
            return Ok(false);
        }
        let groups = parse_field_groups_json(row.get(0)?)?;
        if !tracker.can_admit_upper(&groups) {
            return Ok(false);
        }
        tracker.record(&groups);
    }
    Ok(shortfalls == tracker.shortfalls())
}
