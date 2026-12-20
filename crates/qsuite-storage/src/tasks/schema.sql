CREATE TABLE IF NOT EXISTS tasks (
    task_id          INTEGER PRIMARY KEY,
    kind             TEXT    NOT NULL,
    title            TEXT    NOT NULL,
    study_id         INTEGER,
    source_task_id   INTEGER,
    priority         INTEGER NOT NULL,
    status           TEXT    NOT NULL,
    stage            TEXT,
    wait_reason      TEXT,
    wait_started_at  TEXT,
    progress_done    INTEGER NOT NULL DEFAULT 0,
    progress_total   INTEGER,
    progress_unit    TEXT,
    run_epoch        INTEGER NOT NULL DEFAULT 0,
    state_version    INTEGER NOT NULL DEFAULT 1,
    stop_reason      TEXT,
    error_message    TEXT,
    created_at       TEXT    NOT NULL,
    enqueued_at      TEXT    NOT NULL,
    started_at       TEXT,
    finished_at      TEXT,
    updated_at       TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_claim ON tasks(status, priority DESC, enqueued_at ASC, task_id ASC);
CREATE INDEX IF NOT EXISTS idx_tasks_filter ON tasks(study_id, kind, status, task_id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_one_active_seed_per_study
    ON tasks(study_id)
    WHERE kind = 'seed'
      AND study_id IS NOT NULL
      AND status IN ('queued', 'running', 'pausing', 'cancelling');
CREATE INDEX IF NOT EXISTS idx_tasks_study_active_kind
    ON tasks(study_id, kind)
    WHERE study_id IS NOT NULL
      AND status IN ('queued', 'running', 'pausing', 'cancelling');
CREATE TABLE IF NOT EXISTS task_checkpoints (
    task_id          INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    schema_version   INTEGER NOT NULL,
    commit_seq       INTEGER NOT NULL,
    snapshot_ref     TEXT,
    cursor_json      TEXT    NOT NULL,
    artifact_refs    TEXT,
    updated_at       TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS task_events (
    event_id         INTEGER PRIMARY KEY,
    task_id          INTEGER NOT NULL REFERENCES tasks(task_id),
    run_epoch        INTEGER NOT NULL,
    event_kind       TEXT    NOT NULL,
    actor            TEXT,
    from_status      TEXT,
    to_status        TEXT,
    stage            TEXT,
    wait_reason      TEXT,
    detail_json      TEXT,
    created_at       TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_events_cursor ON task_events(task_id, event_id);
CREATE TABLE IF NOT EXISTS task_stats (
    task_id              INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    last_run_epoch       INTEGER NOT NULL DEFAULT 0,
    total_core_secs      REAL    NOT NULL DEFAULT 0.0,
    total_wall_ms        INTEGER NOT NULL DEFAULT 0,
    stage_durations_json TEXT    NOT NULL DEFAULT '{}',
    biz_counters_json    TEXT    NOT NULL DEFAULT '{}',
    llm_input_tokens     INTEGER NOT NULL DEFAULT 0,
    llm_output_tokens    INTEGER NOT NULL DEFAULT 0,
    llm_cost_usd         TEXT    NOT NULL DEFAULT '0',
    is_finalized         INTEGER NOT NULL DEFAULT 0,
    updated_at           TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS task_retries (
    source_task_id INTEGER NOT NULL REFERENCES tasks(task_id),
    op_id          TEXT    NOT NULL,
    task_id        INTEGER UNIQUE NOT NULL REFERENCES tasks(task_id),
    PRIMARY KEY (source_task_id, op_id)
);
CREATE TABLE IF NOT EXISTS compute_cost_stats (
    compute_kind           TEXT    NOT NULL,
    cost_version           INTEGER NOT NULL,
    work_unit              TEXT    NOT NULL,
    sample_count           INTEGER NOT NULL DEFAULT 0,
    ema_core_secs_per_unit REAL    NOT NULL,
    updated_at             TEXT    NOT NULL,
    PRIMARY KEY (compute_kind, cost_version)
);
CREATE TABLE IF NOT EXISTS worker_metrics (
    granularity                  TEXT    NOT NULL CHECK(granularity IN ('1m','1h')),
    worker_id                    TEXT    NOT NULL,
    bucket_utc                   TEXT    NOT NULL,
    worker_kind                  TEXT    NOT NULL,
    sample_secs                  INTEGER NOT NULL,
    capacity_thread_secs         REAL    NOT NULL,
    busy_thread_secs             REAL    NOT NULL,
    remaining_core_secs_weighted REAL    NOT NULL,
    inflight_chunks_peak         INTEGER NOT NULL,
    memory_used_mb_peak          INTEGER NOT NULL,
    memory_limit_mb              INTEGER NOT NULL,
    cache_hits                   INTEGER NOT NULL DEFAULT 0,
    cache_requests               INTEGER NOT NULL DEFAULT 0,
    memory_wait_ms               INTEGER NOT NULL DEFAULT 0,
    completed_core_secs          REAL    NOT NULL DEFAULT 0.0,
    PRIMARY KEY (granularity, worker_id, bucket_utc)
);
CREATE INDEX IF NOT EXISTS idx_worker_metrics_cleanup ON worker_metrics(granularity, bucket_utc);
CREATE TABLE IF NOT EXISTS autoscaler_events (
    event_id                    INTEGER PRIMARY KEY,
    action                      TEXT    NOT NULL,
    reason                      TEXT    NOT NULL,
    demand_core_secs            REAL    NOT NULL,
    existing_capacity_core_secs REAL    NOT NULL,
    gap_core_secs               REAL    NOT NULL,
    gap_duration_secs           INTEGER NOT NULL,
    target_delta                INTEGER NOT NULL DEFAULT 0,
    related_task_ids_json       TEXT,
    instance_ids_json           TEXT,
    created_at                  TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_autoscaler_events_time ON autoscaler_events(created_at DESC);
CREATE TABLE IF NOT EXISTS cloud_instance_ops (
    op_id             TEXT    PRIMARY KEY,
    config_version    INTEGER NOT NULL,
    op_kind           TEXT    NOT NULL,
    provider          TEXT    NOT NULL,
    billing_kind      TEXT,
    instance_type     TEXT,
    cloud_instance_id TEXT,
    status            TEXT    NOT NULL,
    error_message     TEXT,
    created_at        TEXT    NOT NULL,
    updated_at        TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_cloud_ops_status ON cloud_instance_ops(status, updated_at);
CREATE TABLE IF NOT EXISTS system_alerts (
    alert_id         INTEGER PRIMARY KEY,
    target_kind      TEXT    NOT NULL,
    target_id        TEXT    NOT NULL,
    alert_reason     TEXT    NOT NULL,
    severity         TEXT    NOT NULL,
    status           TEXT    NOT NULL,
    occurrence_count INTEGER NOT NULL DEFAULT 1,
    first_seen_at    TEXT    NOT NULL,
    last_seen_at     TEXT    NOT NULL,
    resolved_at      TEXT,
    detail_json      TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_system_alerts_active_dedup
    ON system_alerts(target_kind, target_id, alert_reason) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_system_alerts_query ON system_alerts(status, last_seen_at DESC);
CREATE TRIGGER IF NOT EXISTS task_display_event AFTER UPDATE OF stage,wait_reason ON tasks
WHEN NEW.stage IS NOT OLD.stage OR NEW.wait_reason IS NOT OLD.wait_reason BEGIN
    INSERT INTO task_events(task_id,run_epoch,event_kind,stage,wait_reason,created_at)
    VALUES(NEW.task_id,NEW.run_epoch,CASE WHEN NEW.stage IS NOT OLD.stage THEN 'stage' ELSE 'wait' END,NEW.stage,NEW.wait_reason,NEW.updated_at);
END;
CREATE TRIGGER IF NOT EXISTS task_status_event AFTER UPDATE OF status ON tasks
WHEN NEW.status<>OLD.status BEGIN
    UPDATE tasks SET wait_reason=NULL,wait_started_at=NULL WHERE task_id=NEW.task_id AND wait_reason IS NOT NULL;
    INSERT INTO task_events(task_id,run_epoch,event_kind,from_status,to_status,stage,created_at)
    VALUES(NEW.task_id,NEW.run_epoch,'status',OLD.status,NEW.status,NEW.stage,NEW.updated_at);
    INSERT INTO task_stats(task_id,last_run_epoch,is_finalized,updated_at)
    VALUES(NEW.task_id,NEW.run_epoch,NEW.status IN ('failed','completed','cancelled'),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET last_run_epoch=excluded.last_run_epoch,
        is_finalized=excluded.is_finalized, updated_at=excluded.updated_at;
END;
