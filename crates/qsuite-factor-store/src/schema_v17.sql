CREATE TEMP TABLE saved_factor_seq AS SELECT seq FROM sqlite_sequence WHERE name='factors';
CREATE TABLE factors_new (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT UNIQUE,
    description TEXT,
    expr_toml   TEXT NOT NULL,
    expr_hash   TEXT NOT NULL UNIQUE,
    source      TEXT NOT NULL CHECK (source IN ('manual', 'llm','gru')),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr','lgbm','gru')),
    source_model TEXT,
    canonical_hash TEXT
);
INSERT INTO factors_new SELECT id,name,description,expr_toml,expr_hash,source,created_at,updated_at,kind,source_model,canonical_hash FROM factors;
DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;
UPDATE sqlite_sequence SET seq=max(seq,coalesce((SELECT seq FROM saved_factor_seq),0)) WHERE name='factors';
DROP TABLE saved_factor_seq;
CREATE INDEX idx_factors_canonical_hash ON factors(canonical_hash) WHERE canonical_hash IS NOT NULL;

CREATE TABLE factor_gru_specs (
    factor_id            INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    train_universe       TEXT NOT NULL,
    train_benchmark      TEXT NOT NULL,
    train_min_list_days  INTEGER NOT NULL,
    train_start_date     TEXT NOT NULL,
    train_end_date       TEXT NOT NULL,
    gru_config_json      TEXT NOT NULL,
    extra_factors_json   TEXT NOT NULL,
    model_blob_sha256    TEXT NOT NULL,
    folds_json           TEXT NOT NULL,
    oos_predicted_cells  INTEGER NOT NULL,
    factor_set_id        INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL
);

CREATE TABLE gru_mining_runs (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id          INTEGER REFERENCES studies(id) ON DELETE CASCADE,
    segment_seq       INTEGER,
    config_hash       TEXT NOT NULL,
    config_toml       TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'stopped', 'cancelled', 'failed')),
    trials_total      INTEGER NOT NULL DEFAULT 0,
    trials_completed  INTEGER NOT NULL DEFAULT 0,
    total_accepted    INTEGER NOT NULL DEFAULT 0,
    error_message     TEXT,
    started_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    finished_at       TEXT
);
CREATE INDEX idx_gru_mining_runs_study ON gru_mining_runs(study_id, id DESC);

CREATE TABLE gru_mining_attempts (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id             INTEGER NOT NULL REFERENCES gru_mining_runs(id) ON DELETE CASCADE,
    trial_index        INTEGER NOT NULL,
    factor_id          INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    spec_hash          TEXT NOT NULL,
    candidate_json     TEXT NOT NULL,
    outcome            TEXT NOT NULL CHECK (outcome IN ('hash_dup', 'train_failed', 'gate1_failed', 'gate2_dup', 'accepted')),
    diagnostic_json    TEXT NOT NULL,
    elapsed_ms         INTEGER NOT NULL DEFAULT 0,
    created_at         TEXT NOT NULL
);
CREATE INDEX idx_gru_mining_attempts_run ON gru_mining_attempts(run_id, trial_index);
