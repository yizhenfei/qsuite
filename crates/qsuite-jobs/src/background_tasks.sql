CREATE TABLE background_tasks (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    kind            TEXT NOT NULL,
    title           TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('queued', 'running', 'pausing', 'paused', 'cancelling', 'completed', 'failed', 'cancelled')),
    stage           TEXT NOT NULL DEFAULT '',
    progress_done   INTEGER NOT NULL DEFAULT 0,
    progress_total  INTEGER NOT NULL DEFAULT 0,
    params_json     TEXT NOT NULL DEFAULT '{}',
    checkpoint_json TEXT NOT NULL DEFAULT '{}',
    summary_json    TEXT NOT NULL DEFAULT '{}',
    error_message   TEXT,
    active_ms       INTEGER NOT NULL DEFAULT 0,
    created_at      TEXT NOT NULL,
    started_at      TEXT,
    finished_at     TEXT,
    updated_at      TEXT NOT NULL
);
CREATE INDEX idx_background_tasks_status_id ON background_tasks(status, id DESC);
CREATE INDEX idx_background_tasks_kind_status ON background_tasks(kind, status, id DESC);
