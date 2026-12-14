ALTER TABLE factor_lgbm_specs ADD COLUMN base_factor_id INTEGER REFERENCES factors(id);

CREATE TABLE study_combine_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'cancelled', 'failed')),
    target_name TEXT,
    description TEXT,
    base_factor_id INTEGER REFERENCES factors(id),
    input_factor_ids_json TEXT NOT NULL,
    combine_config_json TEXT NOT NULL,
    done_folds INTEGER NOT NULL DEFAULT 0,
    total_folds INTEGER NOT NULL DEFAULT 0,
    result_factor_id INTEGER REFERENCES factors(id),
    log_text TEXT NOT NULL DEFAULT '',
    error_message TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    started_at TEXT,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE INDEX idx_study_combine_runs_study ON study_combine_runs(study_id, id DESC);
CREATE INDEX idx_study_combine_runs_queue ON study_combine_runs(status, id);
