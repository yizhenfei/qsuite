-- Factor domain v18: converge task-backed tables onto `tasks` as the single lifecycle source of truth.
-- Table rebuilds with explicit DDL, FK remapping, and bidirectional EXCEPT checks execute in
-- `store::convergence::converge_factor_tasks_in`.

CREATE TABLE IF NOT EXISTS curation_tasks (
    task_id      INTEGER PRIMARY KEY REFERENCES tasks(task_id),
    params_json  TEXT NOT NULL DEFAULT '{}',
    summary_json TEXT NOT NULL DEFAULT '{}',
    active_ms    INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS study_seed_inputs (
    task_id            INTEGER PRIMARY KEY REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
    candidate_ids_json TEXT NOT NULL,
    end_date           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS study_factor_set_tasks (
    task_id     INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    set_id      INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
    segment_seq INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_study_factor_set_tasks_set
    ON study_factor_set_tasks(set_id, task_id DESC);

CREATE TABLE IF NOT EXISTS study_factor_set_inputs (
    task_id   INTEGER NOT NULL REFERENCES study_factor_set_tasks(task_id) ON DELETE CASCADE,
    seq       INTEGER NOT NULL,
    factor_id INTEGER NOT NULL,
    PRIMARY KEY (task_id, seq)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_study_factor_set_inputs_factor
    ON study_factor_set_inputs(task_id, factor_id);

CREATE TABLE IF NOT EXISTS study_factor_eval_tasks (
    task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    study_id            INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER NOT NULL,
    factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'gru')),
    request_json        TEXT    NOT NULL,
    result_summary_json TEXT,
    created_at          TEXT    NOT NULL,
    updated_at          TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_study_factor_eval_tasks_study
    ON study_factor_eval_tasks(study_id, segment_seq, task_id DESC);

CREATE TABLE IF NOT EXISTS study_segment_eval_tasks (
    task_id               INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    study_id              INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq           INTEGER NOT NULL,
    after_combine_task_id INTEGER NOT NULL DEFAULT 0,
    factor_ids_json       TEXT    NOT NULL,
    consecutive_failures  INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_study_segment_eval_tasks_study
    ON study_segment_eval_tasks(study_id, segment_seq, task_id DESC);
