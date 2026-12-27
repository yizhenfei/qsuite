use super::*;
use rusqlite::params;
impl TaskStore {
    pub(super) fn write_checkpoint_in(
        tx: &Transaction<'_>,
        value: &TaskCheckpoint,
    ) -> Result<usize> {
        let changed = tx.execute(
            "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,artifact_refs,updated_at)
             VALUES(?,?,?,?,?,?,?)
             ON CONFLICT(task_id) DO UPDATE SET
             schema_version=excluded.schema_version,
             commit_seq=excluded.commit_seq,
             snapshot_ref=COALESCE(task_checkpoints.snapshot_ref, excluded.snapshot_ref),
             cursor_json=excluded.cursor_json,
             artifact_refs=excluded.artifact_refs,
             updated_at=excluded.updated_at",
            params![
                value.task_id,
                value.schema_version,
                value.commit_seq,
                value.snapshot_ref,
                value.cursor_json,
                value.artifact_refs,
                value.updated_at,
            ],
        )?;
        Ok(changed)
    }

    pub fn append_task_event_in(tx: &Transaction<'_>, value: &TaskEvent) -> Result<i64> {
        tx.execute(
            "INSERT INTO task_events(task_id,run_epoch,event_kind,actor,from_status,to_status,stage,wait_reason,detail_json,created_at)
             VALUES(?,?,?,?,?,?,?,?,?,?)",
            params![
                value.task_id,
                value.run_epoch,
                value.event_kind,
                value.actor,
                value.from_status,
                value.to_status,
                value.stage,
                value.wait_reason,
                value.detail_json,
                value.created_at,
            ],
        )?;
        Ok(tx.last_insert_rowid())
    }

    pub fn add_task_core_secs_in(
        tx: &Transaction<'_>,
        task_id: i64,
        run_epoch: i64,
        core_secs: f64,
        updated_at: &str,
    ) -> Result<usize> {
        if !core_secs.is_finite() || core_secs < 0.0 {
            return Err(StorageError::InvalidInput(
                "core_secs must be finite and non-negative",
            ));
        }
        if core_secs == 0.0 {
            return Ok(0);
        }
        Ok(tx.execute(
            "INSERT INTO task_stats(task_id, last_run_epoch, total_core_secs, updated_at)
             VALUES(?1, ?2, ?3, ?4)
             ON CONFLICT(task_id) DO UPDATE SET
                 last_run_epoch = MAX(task_stats.last_run_epoch, excluded.last_run_epoch),
                 total_core_secs = task_stats.total_core_secs + excluded.total_core_secs,
                 updated_at = excluded.updated_at
             WHERE task_stats.is_finalized = 0 AND excluded.last_run_epoch >= task_stats.last_run_epoch",
            params![task_id, run_epoch, core_secs, updated_at],
        )?)
    }

    pub fn upsert_task_stats_in(tx: &Transaction<'_>, value: &TaskStats) -> Result<usize> {
        let changed = tx.execute(
            "INSERT INTO task_stats(task_id,last_run_epoch,total_core_secs,total_wall_ms,stage_durations_json,biz_counters_json,llm_input_tokens,llm_output_tokens,llm_cost_usd,is_finalized,updated_at)
             VALUES(?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(task_id) DO UPDATE SET
             last_run_epoch=excluded.last_run_epoch,
             total_core_secs=excluded.total_core_secs,
             total_wall_ms=excluded.total_wall_ms,
             stage_durations_json=excluded.stage_durations_json,
             biz_counters_json=excluded.biz_counters_json,
             llm_input_tokens=excluded.llm_input_tokens,
             llm_output_tokens=excluded.llm_output_tokens,
             llm_cost_usd=excluded.llm_cost_usd,
             is_finalized=excluded.is_finalized,
             updated_at=excluded.updated_at WHERE task_stats.is_finalized=0 AND excluded.last_run_epoch>=task_stats.last_run_epoch",
            params![
                value.task_id,
                value.last_run_epoch,
                value.total_core_secs,
                value.total_wall_ms,
                value.stage_durations_json,
                value.biz_counters_json,
                value.llm_input_tokens,
                value.llm_output_tokens,
                value.llm_cost_usd,
                value.is_finalized,
                value.updated_at,
            ],
        )?;
        Ok(changed)
    }

    pub fn upsert_compute_cost_stat_in(
        tx: &Transaction<'_>,
        value: &ComputeCostStat,
    ) -> Result<usize> {
        let changed = tx.execute(
            "INSERT INTO compute_cost_stats(compute_kind,cost_version,work_unit,sample_count,ema_core_secs_per_unit,updated_at)
             VALUES(?,?,?,?,?,?)
             ON CONFLICT(compute_kind,cost_version) DO UPDATE SET
             work_unit=excluded.work_unit,
             sample_count=excluded.sample_count,
             ema_core_secs_per_unit=excluded.ema_core_secs_per_unit,
             updated_at=excluded.updated_at",
            params![
                value.compute_kind,
                value.cost_version,
                value.work_unit,
                value.sample_count,
                value.ema_core_secs_per_unit,
                value.updated_at,
            ],
        )?;
        Ok(changed)
    }

    pub fn upsert_worker_metric_in(
        tx: &Transaction<'_>,
        value: &WorkerMetricBucket,
    ) -> Result<usize> {
        let changed = tx.execute(
            "INSERT INTO worker_metrics(granularity,worker_id,bucket_utc,worker_kind,sample_secs,capacity_thread_secs,busy_thread_secs,remaining_core_secs_weighted,inflight_chunks_peak,memory_used_mb_peak,memory_limit_mb,cache_hits,cache_requests,memory_wait_ms,completed_core_secs)
             VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(granularity,worker_id,bucket_utc) DO UPDATE SET
             worker_kind=excluded.worker_kind,
             sample_secs=excluded.sample_secs,
             capacity_thread_secs=excluded.capacity_thread_secs,
             busy_thread_secs=excluded.busy_thread_secs,
             remaining_core_secs_weighted=excluded.remaining_core_secs_weighted,
             inflight_chunks_peak=excluded.inflight_chunks_peak,
             memory_used_mb_peak=excluded.memory_used_mb_peak,
             memory_limit_mb=excluded.memory_limit_mb,
             cache_hits=excluded.cache_hits,
             cache_requests=excluded.cache_requests,
             memory_wait_ms=excluded.memory_wait_ms,
             completed_core_secs=excluded.completed_core_secs",
            params![
                value.granularity,
                value.worker_id,
                value.bucket_utc,
                value.worker_kind,
                value.sample_secs,
                value.capacity_thread_secs,
                value.busy_thread_secs,
                value.remaining_core_secs_weighted,
                value.inflight_chunks_peak,
                value.memory_used_mb_peak,
                value.memory_limit_mb,
                value.cache_hits,
                value.cache_requests,
                value.memory_wait_ms,
                value.completed_core_secs,
            ],
        )?;
        Ok(changed)
    }

    pub fn record_autoscaler_event_in(
        tx: &Transaction<'_>,
        value: &AutoscalerEvent,
    ) -> Result<i64> {
        tx.execute(
            "INSERT INTO autoscaler_events(action,reason,demand_core_secs,existing_capacity_core_secs,gap_core_secs,gap_duration_secs,target_delta,related_task_ids_json,instance_ids_json,created_at)
             VALUES(?,?,?,?,?,?,?,?,?,?)",
            params![
                value.action,
                value.reason,
                value.demand_core_secs,
                value.existing_capacity_core_secs,
                value.gap_core_secs,
                value.gap_duration_secs,
                value.target_delta,
                value.related_task_ids_json,
                value.instance_ids_json,
                value.created_at,
            ],
        )?;
        Ok(tx.last_insert_rowid())
    }

    pub fn upsert_cloud_instance_op_in(
        tx: &Transaction<'_>,
        value: &CloudInstanceOp,
    ) -> Result<usize> {
        let changed = tx.execute(
            "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
             VALUES(?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(op_id) DO UPDATE SET
             config_version=excluded.config_version,
             op_kind=excluded.op_kind,
             provider=excluded.provider,
             billing_kind=excluded.billing_kind,
             instance_type=excluded.instance_type,
             cloud_instance_id=excluded.cloud_instance_id,
             status=excluded.status,
             error_message=excluded.error_message,
             updated_at=excluded.updated_at",
            params![
                value.op_id,
                value.config_version,
                value.op_kind,
                value.provider,
                value.billing_kind,
                value.instance_type,
                value.cloud_instance_id,
                value.status,
                value.error_message,
                value.created_at,
                value.updated_at,
            ],
        )?;
        Ok(changed)
    }

    pub fn insert_cloud_instance_op_if_absent_in(
        tx: &Transaction<'_>,
        value: &CloudInstanceOp,
    ) -> Result<bool> {
        let changed = tx.execute(
            "INSERT OR IGNORE INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
             VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            params![
                value.op_id,
                value.config_version,
                value.op_kind,
                value.provider,
                value.billing_kind,
                value.instance_type,
                value.cloud_instance_id,
                value.status,
                value.error_message,
                value.created_at,
                value.updated_at,
            ],
        )?;
        Ok(changed > 0)
    }
}

pub(super) const ROLLUP: &str = "INSERT INTO worker_metrics(granularity,worker_id,bucket_utc,worker_kind,sample_secs,capacity_thread_secs,busy_thread_secs,remaining_core_secs_weighted,inflight_chunks_peak,memory_used_mb_peak,memory_limit_mb,cache_hits,cache_requests,memory_wait_ms,completed_core_secs)
             SELECT '1h',worker_id,substr(bucket_utc,1,13)||':00:00Z',max(worker_kind),
             sum(sample_secs),
             sum(capacity_thread_secs),
             sum(busy_thread_secs),
             sum(remaining_core_secs_weighted),
             max(inflight_chunks_peak),
             max(memory_used_mb_peak),
             max(memory_limit_mb),
             sum(cache_hits),
             sum(cache_requests),
             sum(memory_wait_ms),
             sum(completed_core_secs) FROM worker_metrics WHERE granularity='1m' AND bucket_utc<?1 GROUP BY worker_id,substr(bucket_utc,1,13)
             ON CONFLICT(granularity,worker_id,bucket_utc) DO UPDATE SET
             worker_kind=excluded.worker_kind,
             sample_secs=excluded.sample_secs,
             capacity_thread_secs=excluded.capacity_thread_secs,
             busy_thread_secs=excluded.busy_thread_secs,
             remaining_core_secs_weighted=excluded.remaining_core_secs_weighted,
             inflight_chunks_peak=excluded.inflight_chunks_peak,
             memory_used_mb_peak=excluded.memory_used_mb_peak,
             memory_limit_mb=excluded.memory_limit_mb,
             cache_hits=excluded.cache_hits,
             cache_requests=excluded.cache_requests,
             memory_wait_ms=excluded.memory_wait_ms,
             completed_core_secs=excluded.completed_core_secs";
