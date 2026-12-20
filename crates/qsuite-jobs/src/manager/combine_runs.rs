use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_store::{
    CreateStudyCombineRunInput, StudyCombineRunDetail, StudyCombineRunRecord,
    StudyCombineRunStatus as Status,
};
use qsuite_research::FactorResearchExt;
use std::sync::atomic::{AtomicBool, Ordering};

const RETRY_SECONDS: [u64; 4] = [3, 10, 20, 30];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CombineRunListFilter {
    Queued,
    Running,
    Completed,
    Cancelled,
    Failed,
    Ended,
}

pub(super) struct SegmentEval {
    study_id: i64,
    segment_seq: i32,
    after_run: i64,
    ready_at: Instant,
    failures: usize,
}

#[derive(Default)]
pub(super) struct SegmentEvalQueue {
    pub(super) items: BTreeMap<(i64, i32), SegmentEval>,
    pub(super) in_flight: HashMap<(i64, i32), watch::Sender<bool>>,
}

impl SegmentEvalQueue {
    pub(super) fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

fn retry_delay(error: &FactorStoreError, failures: usize) -> Option<Duration> {
    match error {
        FactorStoreError::Storage(_) => RETRY_SECONDS
            .get(failures)
            .copied()
            .map(Duration::from_secs),
        _ => None,
    }
}

impl JobManager {
    pub fn enqueue_post_advance_lgbm_eval(&self, study_id: i64, segment_seq: i32) -> Result<()> {
        if !self.db_pool().read().prepare("SELECT 1 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id WHERE sf.study_id=? AND sf.status='accepted' AND f.kind='lgbm'")?.exists([study_id])?{
            return Ok(())
        }
        let after_run = self.factor_store().latest_study_combine_run_id()?;
        let mut queue = self.inner.pending_segment_evals.lock().unwrap();
        let key = (study_id, segment_seq);
        if !queue.in_flight.contains_key(&key) {
            queue.items.entry(key).or_insert(SegmentEval {
                study_id,
                segment_seq,
                after_run,
                ready_at: Instant::now(),
                failures: 0,
            });
        }
        drop(queue);
        self.wake_tasks();
        Ok(())
    }

    pub(super) fn purge_study_segment_evals(&self, study_id: i64) {
        let mut queue = self.inner.pending_segment_evals.lock().unwrap();
        queue.items.retain(|&(sid, _), _| sid != study_id);
        for (&(sid, _), cancel_tx) in &queue.in_flight {
            if sid == study_id {
                cancel_tx.send_replace(true);
            }
        }
    }

    pub(super) fn recover_pending_lgbm_evals(&self) -> Result<bool> {
        let pending: Vec<(i64, i32, i64)> = self
            .db_pool()
            .read()
            .prepare(
                "SELECT DISTINCT s.id, seg.seq,
                        coalesce((SELECT max(r.task_id) FROM study_combine_runs r WHERE r.study_id = s.id), 0)
                 FROM studies s
                 JOIN study_segments seg ON seg.study_id = s.id AND seg.seq <= s.current_segment_seq
                 JOIN study_factors sf ON sf.study_id = s.id AND sf.status = 'accepted'
                 JOIN factors f ON f.id = sf.factor_id AND f.kind = 'lgbm'
                 WHERE s.status = 'active'
                   AND seg.seq > coalesce(
                       (SELECT min(sse0.segment_seq) FROM study_segment_evals sse0
                        WHERE sse0.study_id = s.id AND sse0.factor_id = f.id),
                       (SELECT min(sp.segment_seq) FROM study_phases sp
                        WHERE sp.study_id = s.id AND sp.phase_kind = 'factor_combine'),
                       1
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM study_segment_evals sse
                       WHERE sse.study_id = s.id
                         AND sse.factor_id = f.id
                         AND sse.segment_seq = seg.seq
                   )
                 ORDER BY s.id, seg.seq",
            )?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        if pending.is_empty() {
            return Ok(false);
        }
        let now = Instant::now();
        let mut queue = self.inner.pending_segment_evals.lock().unwrap();
        let mut added = false;
        for (study_id, segment_seq, after_run) in pending {
            let key = (study_id, segment_seq);
            if !queue.in_flight.contains_key(&key) && !queue.items.contains_key(&key) {
                queue.items.insert(
                    key,
                    SegmentEval {
                        study_id,
                        segment_seq,
                        after_run,
                        ready_at: now,
                        failures: 0,
                    },
                );
                added = true;
            }
        }
        Ok(added)
    }

    pub async fn start_study_combine(
        &self,
        target: String,
        input: CreateStudyCombineRunInput,
        wait: bool,
    ) -> Result<StudyCombineRunRecord> {
        let (run, standalone) = self
            .blocking(move |m| {
                let run = m
                    .factor_store()
                    .create_study_combine_run(Some(&target), &input)?;
                let standalone = m.wake_tasks();
                Ok((run, standalone))
            })
            .await?;
        if !wait {
            return Ok(run);
        }
        let id = run.id;
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        let run = loop {
            let changed = self.inner.combine_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let run = self
                .blocking(move |m| Ok(m.factor_store().get_study_combine_run(id)?.run))
                .await?;
            if !matches!(run.status, Status::Queued | Status::Running) {
                break run;
            }
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => return Ok(run),
                _ = changed => {}
            }
        };
        if !shutting_down(&shutdown)
            && let Some(handle) = standalone
        {
            tokio::select! {
                _ = shutdown_requested(&mut shutdown) => {}
                _ = handle => {}
            }
        }
        Ok(run)
    }

    pub async fn list_study_combine_runs(
        &self,
        target: String,
        status_filter: Option<CombineRunListFilter>,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        use CombineRunListFilter as Filter;
        self.blocking(move |m| {
            let store = m.factor_store();
            let study = store.resolve_study(Some(&target))?;
            let status = match status_filter {
                Some(Filter::Ended) => {
                    return Ok(store.list_ended_study_combine_runs(study.id, limit)?);
                }
                Some(Filter::Queued) => Some(Status::Queued),
                Some(Filter::Running) => Some(Status::Running),
                Some(Filter::Completed) => Some(Status::Completed),
                Some(Filter::Cancelled) => Some(Status::Cancelled),
                Some(Filter::Failed) => Some(Status::Failed),
                None => None,
            };
            Ok(store.list_study_combine_runs(study.id, status, limit)?)
        })
        .await
    }

    pub async fn get_study_combine_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunDetail> {
        self.blocking(move |m| {
            let store = m.factor_store();
            let study = store.resolve_study(Some(&target))?;
            let detail = store.get_study_combine_run(run_id)?;
            if detail.run.study_id != study.id {
                return Err(JobsError::NotFound("study combine run"));
            }
            Ok(detail)
        })
        .await
    }

    pub async fn cancel_study_combine_run(
        &self,
        target: String,
        run_id: i64,
    ) -> Result<StudyCombineRunRecord> {
        self.blocking(move |m| {
            let store = m.factor_store();
            let run = store.get_study_combine_run(run_id)?.run;
            if run.study_id != store.resolve_study(Some(&target))?.id {
                return Err(JobsError::NotFound("study combine run"));
            }
            m.cancel_current(run_id)?;
            Ok(store.get_study_combine_run(run_id)?.run)
        })
        .await
    }

    pub fn stop_cancelled_combine_tasks(&self, study_id: i64) -> Result<()> {
        self.signal_cancelled(study_id)
    }

    pub(super) fn ready_segment(
        &self,
        now: Instant,
        next_run: Option<i64>,
    ) -> (Option<(i64, i32)>, Option<Instant>) {
        let queue = self.inner.pending_segment_evals.lock().unwrap();
        let ready = queue
            .items
            .iter()
            .find(|(key, segment)| {
                !queue.in_flight.contains_key(key)
                    && segment.ready_at <= now
                    && next_run.is_none_or(|id| id > segment.after_run)
            })
            .map(|(&key, _)| key);
        (ready, queue.items.values().map(|seg| seg.ready_at).min())
    }

    pub(super) async fn evaluate_segment(
        &self,
        key: (i64, i32),
        shutdown: &mut watch::Receiver<bool>,
    ) {
        let (mut segment, mut purged_rx, backend_cancel_tx, backend_cancel_rx) = {
            let mut queue = self.inner.pending_segment_evals.lock().unwrap();
            let Some(segment) = queue.items.remove(&key) else {
                return;
            };
            let (purged_tx, purged_rx) = watch::channel(false);
            let (backend_cancel_tx, backend_cancel_rx) = watch::channel(false);
            queue.in_flight.insert(key, purged_tx);
            (segment, purged_rx, backend_cancel_tx, backend_cancel_rx)
        };
        let (study_id, segment_seq) = (segment.study_id, segment.segment_seq);
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let work = self.blocking(move |m| {
            m.with_backend(
                WorkloadId::SegmentLgbmEval(study_id, segment_seq),
                backend_cancel_rx,
                Arc::default(),
                None,
                |backend| {
                    Ok(m.factor_store()
                        .evaluate_accepted_lgbm_on_segment_with_backend(
                            study_id,
                            segment_seq,
                            backend,
                            &m.layout().blobs_dir(),
                            Some(&flag),
                        ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = shutdown_requested(shutdown) => {
                stop.store(true, Ordering::Release);
                backend_cancel_tx.send_replace(true);
                work.await
            }
            _ = shutdown_requested(&mut purged_rx) => {
                stop.store(true, Ordering::Release);
                backend_cancel_tx.send_replace(true);
                work.await
            }
        };
        let purged = *purged_rx.borrow();
        let mut queue = self.inner.pending_segment_evals.lock().unwrap();
        queue.in_flight.remove(&key);
        if purged {
            return;
        }
        if shutting_down(shutdown) {
            queue.items.entry(key).or_insert(segment);
            return;
        }
        let error = match result {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error,
            Err(error) => FactorStoreError::Storage(error.to_string()),
        };
        eprintln!("study {study_id} segment {segment_seq} LightGBM evaluation: {error}");
        if let Some(delay) = retry_delay(&error, segment.failures) {
            segment.failures += 1;
            segment.ready_at = Instant::now() + delay;
            queue.items.entry(key).or_insert(segment);
        }
    }

    pub(super) async fn combine_attempt(
        &self,
        run: StudyCombineRunRecord,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<Option<Duration>> {
        let id = run.id;
        let stop = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = self.control.clone().unwrap();
        let abort = cancel.clone();
        let flag = stop.clone();
        let work = self.blocking(move |m| {
            let logged_waiting = AtomicBool::new(false);
            let store = m.factor_store();
            let on_waiting = Box::new(move |is_waiting: bool| {
                if is_waiting && !logged_waiting.swap(true, Ordering::AcqRel) {
                    match store.record_study_combine_run_progress(
                        id,
                        0,
                        0,
                        "正在等待 qworker 算力节点就绪（若已启用弹性云算力将自动开机接入）...\n",
                    ) {
                        Ok(true) => {}
                        Ok(false) => {
                            cancel.send_replace(true);
                        }
                        Err(err) => {
                            eprintln!("recording study combine run {id} waiting status: {err}")
                        }
                    }
                }
            });
            m.with_backend(
                WorkloadId::CombineRun(id),
                rx,
                Arc::default(),
                Some(on_waiting),
                |backend| {
                    Ok(m.factor_store().execute_study_combine_run_with_backend(
                        id,
                        backend,
                        &m.layout().blobs_dir(),
                        Some(&stop),
                    ))
                },
            )
        });
        tokio::pin!(work);
        let result = tokio::select! {
                    result = &mut work => result,
                    _ = shutdown_requested(shutdown) => {
        abort.send_replace(true);flag.store(true,Ordering::Release);work.await
                    }
                    _=super::control_requested(&mut control)=>{
                        abort.send_replace(true);flag.store(true,Ordering::Release);work.await
                    }
                };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(None);
        }
        let error = match result {
            Ok(Ok(_)) => return Ok(None),
            Ok(Err(error)) => error,
            Err(error) => FactorStoreError::Storage(error.to_string()),
        };
        let delay = retry_delay(&error, run.consecutive_failures);
        self.blocking(move |m| {
            let saved = m.factor_store().record_study_combine_run_failure(
                id,
                &error.to_string(),
                delay.is_none(),
            )?;
            Ok(delay.filter(|_| saved.status == Status::Running))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_eval_queue_purges_study_without_index_shift_or_losing_siblings() {
        let mut q = SegmentEvalQueue::default();
        let now = Instant::now();
        for sid in [10_i64, 20, 30] {
            q.items.insert(
                (sid, 2),
                SegmentEval {
                    study_id: sid,
                    segment_seq: 2,
                    after_run: 0,
                    ready_at: now,
                    failures: 0,
                },
            );
        }
        // Move (20, 2) into in-flight as if evaluate_segment popped it.
        q.items.remove(&(20, 2)).unwrap();
        let (tx_b, rx_b) = watch::channel(false);
        q.in_flight.insert((20, 2), tx_b);

        // Purge study 10 (queued) and study 20 (in-flight).
        for sid in [10_i64, 20] {
            q.items.retain(|&(s, _), _| s != sid);
            for (&(s, _), cancel_tx) in &q.in_flight {
                if s == sid {
                    cancel_tx.send_replace(true);
                }
            }
        }

        assert!(
            *rx_b.borrow(),
            "in-flight study B must be signalled to cancel"
        );
        assert!(!q.items.contains_key(&(10, 2)));
        assert!(!q.items.contains_key(&(20, 2)));
        assert!(
            q.items.contains_key(&(30, 2)),
            "sibling study C must remain intact"
        );
    }
}
