use super::*;

/// One foreground attempt. The policy and task generation are checked at
/// every handoff. A frozen input only needs a full scan on entry into strict
/// mode. Rolling tasks have a separate, per-window contract.
pub struct StudyDispatchGuard {
    task_id: i64,
    epoch: i64,
    study_id: i64,
    segment: i32,
    spec: Option<FactorSetFilterSpec>,
    checked: AtomicBool,
}

impl FactorService {
    pub fn study_dispatch_guard(&self, id: i64, epoch: i64) -> Result<Option<StudyDispatchGuard>> {
        let db = self.pool.read();
        let (study_id, segment, spec) = db
            .query_row(
                "SELECT t.study_id,coalesce(b.segment_seq,r.segment_seq),s.spec_json
             FROM tasks t LEFT JOIN study_factor_set_tasks b USING(task_id)
             LEFT JOIN study_factor_sets s ON b.set_id=s.id AND b.study_id=s.study_id
             LEFT JOIN study_seed_runs r USING(task_id)
             WHERE t.task_id=?1 AND t.run_epoch=?2 AND t.status='running'
             AND (s.study_id=t.study_id OR r.study_id=t.study_id)",
                params![id, epoch],
                |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, Option<String>>(2)?)),
            )
            .optional()?
            .ok_or_else(|| Interrupted(format!("stale study task #{id}")))?;
        let spec = spec
            .as_deref()
            .map(serde_json::from_str::<FactorSetFilterSpec>)
            .transpose()?;
        if spec.as_ref().is_some_and(FactorSetFilterSpec::is_rolling) {
            return Ok(None);
        }
        Ok(Some(StudyDispatchGuard {
            task_id: id,
            epoch,
            study_id,
            segment,
            spec,
            checked: AtomicBool::new(false),
        }))
    }
}

impl StudyDispatchGuard {
    /// Called on the shared writer before queueing an already encoded frame.
    /// Return false if the frozen inputs need to be checked on a reader first.
    pub fn allowed_in(&self, db: &Connection, preparing: bool) -> Result<bool> {
        let loose: bool = db.prepare_cached(
            "SELECT s.ignore_discovery_watermark FROM tasks t JOIN studies s ON s.id=t.study_id
             WHERE t.task_id=? AND t.status='running' AND t.run_epoch=? AND s.id=? AND s.current_segment_seq=?",
        )?.query_row(params![self.task_id,self.epoch,self.study_id,self.segment], |r|r.get(0))
            .optional()?.ok_or_else(||Interrupted(format!("stale study task #{}",self.task_id)))?;
        if loose {
            self.checked.store(false, Ordering::Release);
        }
        if loose || self.checked.load(Ordering::Acquire) {
            return Ok(true);
        }
        // The first preparation of a seed run precedes selection. It cannot
        // authorize later factor shards. A resumed run already has its inputs.
        Ok(preparing
            && self.spec.is_none()
            && !db
                .prepare_cached("SELECT 1 FROM study_seed_inputs WHERE task_id=?")?
                .exists([self.task_id])?)
    }

    /// Serialize no long query with a policy update. The caller rechecks the
    /// policy and task identity on the writer after this read has ended.
    pub fn check_frozen_in(&self, db: &Connection) -> Result<()> {
        let study = load_study(db, Some(self.study_id))?;
        if study.ignore_discovery_watermark {
            return Ok(());
        }
        if let Some(spec) = &self.spec {
            check_static_build_watermarks(db, self.task_id, &study, spec, &[])?;
        } else {
            curation::check_seed_watermarks(db, self.task_id, None)?;
        }
        self.checked.store(true, Ordering::Release);
        Ok(())
    }
}
