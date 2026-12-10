CREATE TABLE IF NOT EXISTS mining_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    model TEXT NOT NULL, endpoint TEXT NOT NULL,
    config_hash TEXT NOT NULL, config_toml TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'completed', 'stopped', 'failed')),
    rounds_completed INTEGER NOT NULL DEFAULT 0, total_generated INTEGER NOT NULL DEFAULT 0,
    total_accepted INTEGER NOT NULL DEFAULT 0,
    prompt_tokens INTEGER NOT NULL DEFAULT 0, completion_tokens INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mining_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES mining_runs(id),
    round_no INTEGER NOT NULL, candidate_index INTEGER NOT NULL,
    factor_id INTEGER REFERENCES factors(id), expr_hash TEXT, hypothesis TEXT,
    raw_expr_toml TEXT NOT NULL, repair_count INTEGER NOT NULL DEFAULT 0,
    outcome TEXT NOT NULL CHECK (outcome IN ('parse_error', 'type_error', 'complexity_exceeded',
        'hash_dup', 'gate1_failed', 'gate2_dup', 'accepted')),
    diagnostic_json TEXT NOT NULL, created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mining_attempts_run ON mining_attempts(run_id, round_no);
