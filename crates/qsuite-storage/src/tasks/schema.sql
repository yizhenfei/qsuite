CREATE TABLE tasks (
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
CREATE INDEX idx_tasks_claim ON tasks(status, priority DESC, enqueued_at ASC, task_id ASC);
CREATE INDEX idx_tasks_filter ON tasks(study_id, kind, status, task_id DESC);
CREATE TABLE task_checkpoints (
    task_id          INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    schema_version   INTEGER NOT NULL,
    commit_seq       INTEGER NOT NULL,
    snapshot_ref     TEXT,
    cursor_json      TEXT    NOT NULL,
    artifact_refs    TEXT,
    updated_at       TEXT    NOT NULL
);
CREATE TABLE task_events (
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
CREATE INDEX idx_task_events_cursor ON task_events(task_id, event_id);
CREATE TABLE task_stats (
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
CREATE TABLE compute_cost_stats (
    compute_kind           TEXT    NOT NULL,
    cost_version           INTEGER NOT NULL,
    work_unit              TEXT    NOT NULL,
    sample_count           INTEGER NOT NULL DEFAULT 0,
    ema_core_secs_per_unit REAL    NOT NULL,
    updated_at             TEXT    NOT NULL,
    PRIMARY KEY (compute_kind, cost_version)
);
CREATE TABLE worker_metrics (
    granularity TEXT NOT NULL CHECK(granularity IN ('1m','1h')),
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
CREATE INDEX idx_worker_metrics_cleanup ON worker_metrics(granularity, bucket_utc);
CREATE TABLE autoscaler_events (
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
CREATE INDEX idx_autoscaler_events_time ON autoscaler_events(created_at DESC);
CREATE TABLE cloud_instance_ops (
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
CREATE INDEX idx_cloud_ops_status ON cloud_instance_ops(status, updated_at);
CREATE TABLE system_alerts (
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
CREATE UNIQUE INDEX idx_system_alerts_active_dedup
    ON system_alerts(target_kind, target_id, alert_reason) WHERE status = 'active';
CREATE INDEX idx_system_alerts_query ON system_alerts(status, last_seen_at DESC);
