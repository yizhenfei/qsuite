//! A task can have several dispatchers, for example during exact dedup.
//! Only the last dispatcher leaving a wait may clear it. Wait events carry
//! the actual admission decision, without serializing the request or model.
use super::*;
use qsuite_storage::tasks::WaitReason;
use std::time::Instant;

#[derive(Default)]
struct TaskWait {
    active: BTreeMap<u64, (WaitReason, String)>,
    displayed: Option<(WaitReason, String)>,
}

#[derive(Default)]
pub(super) struct Waiters(Mutex<HashMap<(i64, i64), TaskWait>>);

impl WorkerCluster {
    fn wait_detail(&self, id: u64, reason: WaitReason) -> String {
        let wake = match reason {
            WaitReason::Worker => "worker_available",
            WaitReason::Memory => "memory_available",
            WaitReason::Slot => "slot_available",
            WaitReason::TemporaryDisk => "scratch_available",
            _ => "retry",
        };
        let mut detail = serde_json::json!({ "wake_on":wake });
        if let Some(b) = self.scheduler.lock().unwrap().batches.get(&id) {
            let head = b.retries.iter().min_by_key(|c| c.range.start);
            let idx = head.map_or(b.cursor, |c| c.range.start);
            let units = b.matrices.get(&idx).map_or_else(
                || {
                    let end = head.map_or(idx + 1, |c| c.range.end);
                    b.input.units(idx..end)
                },
                |p| p.tile().units(),
            );
            detail["kind"] = format!("{:?}", b.input.kind()).into();
            detail["chunk_start"] = idx.into();
            detail["work_units"] = units.into();
            if let Some(d) = b.shortage {
                detail["estimated_memory_mb"] = d.memory_mb.into();
                detail["scratch_bytes"] = d.scratch_bytes.into();
                detail["combine_slots"] = d.combine_slots.into();
            }
            if let Some(chunk) = head {
                detail["resource_retries"] = chunk.busy_retries.into();
                if let Some(delay) = chunk.probe_after(Instant::now()) {
                    detail["probe_after_ms"] = (delay.as_millis() as u64).into();
                }
            }
        }
        detail.to_string()
    }

    pub(super) fn project_wait(&self, task: (i64, i64), id: u64, reason: Option<WaitReason>) {
        let next = reason.map(|r| (r, self.wait_detail(id, r)));
        self.project_wait_detail(task, id, next);
    }

    pub(super) fn project_wait_detail(
        &self,
        task: (i64, i64),
        id: u64,
        next: Option<(WaitReason, String)>,
    ) {
        let (task_id, run_epoch) = task;
        let reason = next.as_ref().map(|(reason, _)| *reason);
        if let Err(error) = self.pool.write_tx(|tx| -> qsuite_storage::Result<()> {
            let mut all = self.waiters.0.lock().unwrap();
            let group = all.entry(task).or_default();
            if let Some(next) = next {
                group.active.insert(id, next);
            } else {
                group.active.remove(&id);
            }
            let next = group.active.first_key_value().map(|(_, v)| v);
            let reason = next.map(|v| v.0);
            let previous = group.displayed.as_ref().map(|v| v.0);
            if reason != previous {
                let stamp = crate::store::timestamp(Utc::now());
                let since = group.displayed.as_ref().map(|v| &v.1);
                let changed = tx.execute(
                    "UPDATE tasks SET wait_reason=?1,wait_started_at=?2,updated_at=?3
                     WHERE task_id=?4 AND run_epoch=?5 AND status='running'
                       AND wait_reason IS ?6 AND wait_started_at IS ?7",
                    params![
                        reason,
                        reason.map(|_| &stamp),
                        stamp,
                        task_id,
                        run_epoch,
                        previous,
                        since
                    ],
                )?;
                if changed == 1 {
                    // task_display_event inserts this row in this transaction.
                    if let Some((reason, detail)) = next {
                        tx.execute(
                            "UPDATE task_events SET detail_json=?1 WHERE event_id=(
                               SELECT event_id FROM task_events WHERE task_id=?2 AND run_epoch=?3
                                 AND event_kind='wait' AND wait_reason=?4 AND created_at=?5
                               ORDER BY event_id DESC LIMIT 1)",
                            params![detail, task_id, run_epoch, reason, stamp],
                        )?;
                    }
                    group.displayed = reason.map(|r| (r, stamp));
                }
            }
            if group.active.is_empty() {
                all.remove(&task);
            }
            Ok(())
        }) {
            tracing::warn!(%error, task_id, run_epoch, ?reason,"failed to update task wait");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wait_owners_preserve_another_dispatcher_and_never_clear_a_later_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = JobsConfig::new(qsuite_storage::StorageLayout::new(
            dir.path().into(),
            qsuite_storage::PathSource::Derived,
        ));
        let pool = SqlitePool::open_with_init(
            dir.path().join("wait.db"),
            &Default::default(),
            2,
            qsuite_storage::tasks::migrate_task_schema,
        )
        .unwrap();
        let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();
        cluster.pool.write_tx(|tx|tx.execute_batch(
            "INSERT INTO tasks(task_id,kind,title,priority,status,run_epoch,created_at,enqueued_at,updated_at)
             VALUES(1,'seed','test',2,'running',1,'2026-01-01','2026-01-01','2026-01-01');"
        )).unwrap();
        let status = || {
            cluster
                .pool
                .read()
                .query_row(
                    "SELECT wait_reason, wait_started_at FROM tasks WHERE task_id=1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, Option<String>>(0)?,
                            r.get::<_, Option<String>>(1)?,
                        ))
                    },
                )
                .unwrap()
        };
        cluster.project_wait((1, 1), 10, Some(WaitReason::Memory));
        let first = status();
        assert_eq!(first.0.as_deref(), Some("memory"));
        cluster.project_wait((1, 1), 20, Some(WaitReason::Memory));
        cluster.project_wait((1, 1), 10, None);
        assert_eq!(status(), first);
        cluster.project_wait((1, 1), 30, Some(WaitReason::Slot));
        assert_eq!(status(), first);
        cluster.project_wait((1, 1), 20, None);
        assert_eq!(status().0.as_deref(), Some("slot"));
        cluster
            .pool
            .write_tx(|tx| {
                tx.execute_batch(
                    "UPDATE tasks SET run_epoch=2,wait_reason=NULL,wait_started_at=NULL",
                )
            })
            .unwrap();
        cluster.project_wait((1, 2), 40, Some(WaitReason::Slot));
        cluster.project_wait((1, 1), 30, None);
        assert_eq!(status().0.as_deref(), Some("slot"));
        cluster.project_wait((1, 2), 40, None);
        assert_eq!(status(), (None, None));
        assert!(cluster.waiters.0.lock().unwrap().is_empty());
    }
}
