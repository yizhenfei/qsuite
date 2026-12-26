-- Migration v35: factor_eval_tasks_allow_linear (disable_foreign_keys: true)
-- Rebuild factor_eval_tasks so target_kind accepts 'linear' (matching factors.kind since v25).
CREATE TABLE factor_eval_tasks_new (
    task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_arena_id     INTEGER REFERENCES mining_arenas(id) ON DELETE CASCADE,
    study_id            INTEGER REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq         INTEGER,
    factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'linear', 'gru')),
    request_json        TEXT    NOT NULL,
    result_summary_json TEXT,
    created_at          TEXT    NOT NULL,
    updated_at          TEXT    NOT NULL,
    CHECK (
        (mining_arena_id IS NOT NULL AND study_id IS NULL AND segment_seq IS NULL)
        OR (mining_arena_id IS NULL AND study_id IS NOT NULL AND segment_seq IS NOT NULL)
    )
);

INSERT INTO factor_eval_tasks_new (
    task_id, mining_arena_id, study_id, segment_seq, factor_id,
    target_kind, request_json, result_summary_json, created_at, updated_at
)
SELECT
    task_id, mining_arena_id, study_id, segment_seq, factor_id,
    target_kind, request_json, result_summary_json, created_at, updated_at
FROM factor_eval_tasks;

DROP TABLE factor_eval_tasks;
ALTER TABLE factor_eval_tasks_new RENAME TO factor_eval_tasks;

CREATE INDEX idx_factor_eval_tasks_arena
    ON factor_eval_tasks(mining_arena_id, task_id DESC)
    WHERE mining_arena_id IS NOT NULL;
CREATE INDEX idx_factor_eval_tasks_study
    ON factor_eval_tasks(study_id, segment_seq, task_id DESC);
