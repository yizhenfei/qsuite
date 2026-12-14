CREATE TABLE study_seed_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id INTEGER NOT NULL REFERENCES studies(id),
    segment_seq INTEGER NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'cancelled', 'failed')),
    phase TEXT NOT NULL DEFAULT 'queued' CHECK (phase IN ('queued', 'curating', 'selecting', 'evaluating', 'deduping', 'admitting', 'completed', 'cancelled', 'failed')),
    options_json TEXT NOT NULL,
    candidates_total INTEGER NOT NULL DEFAULT 0,
    evaluated_count INTEGER NOT NULL DEFAULT 0,
    eval_cache_hits INTEGER NOT NULL DEFAULT 0,
    signal_passed_count INTEGER NOT NULL DEFAULT 0,
    quality_passed_count INTEGER NOT NULL DEFAULT 0,
    deduped_count INTEGER NOT NULL DEFAULT 0,
    corr_rejected_count INTEGER NOT NULL DEFAULT 0,
    accepted_count INTEGER NOT NULL DEFAULT 0,
    flipped_count INTEGER NOT NULL DEFAULT 0,
    already_in_study_count INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    resume_count INTEGER NOT NULL DEFAULT 0,
    report_json TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    updated_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE INDEX idx_study_seed_runs_study ON study_seed_runs(study_id, id DESC);
CREATE INDEX idx_study_seed_runs_active ON study_seed_runs(status, id);
CREATE UNIQUE INDEX idx_study_seed_runs_one_active ON study_seed_runs(study_id)
    WHERE status IN ('queued', 'running');

CREATE TABLE study_seed_run_items (
    run_id INTEGER NOT NULL REFERENCES study_seed_runs(id) ON DELETE CASCADE,
    factor_id INTEGER NOT NULL,
    signal_passed INTEGER NOT NULL DEFAULT 0,
    quality_passed INTEGER NOT NULL DEFAULT 0,
    flipped INTEGER NOT NULL DEFAULT 0,
    eval_cache_hit INTEGER NOT NULL DEFAULT 0,
    score_fitness REAL,
    score_ir REAL,
    cached_eval_id INTEGER,
    eval_report_json TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (run_id, factor_id)
);

ALTER TABLE factor_curation_runs ADD COLUMN seed_run_id INTEGER REFERENCES study_seed_runs(id);
