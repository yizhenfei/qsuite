use super::*;
use qsuite_storage::tasks::TaskCheckpoint;

/// Only the same task can resume a snapshot bound by a prior run. Both the
/// restart and the new claim must belong to the current generation.
pub(super) fn resumed_snapshot_in(db: &Connection, cp: &TaskCheckpoint) -> Result<bool> {
    Ok(db.prepare(
        "SELECT 1 FROM tasks t
         WHERE t.task_id=?1 AND t.status='running'
           AND EXISTS(SELECT 1 FROM task_events e WHERE e.task_id=t.task_id
                      AND e.event_kind='snapshot_bound' AND e.run_epoch<t.run_epoch
                      AND json_extract(e.detail_json,'$.manifest_id')=?2)
           AND EXISTS(SELECT 1 FROM task_events e WHERE e.task_id=t.task_id
                      AND e.run_epoch=t.run_epoch-1 AND e.from_status='running' AND e.to_status='queued')
           AND EXISTS(SELECT 1 FROM task_events e WHERE e.task_id=t.task_id
                      AND e.run_epoch=t.run_epoch AND e.from_status='queued' AND e.to_status='running')"
    )?.exists(params![cp.task_id,cp.snapshot_ref])?)
}
