-- Factor domain v21: converge StudySeed schema and preserve legacy reports read-only.
-- Table rebuilds, preflight checks, and row-by-row legacy archival run in `store::upgrade_v21`.

CREATE TABLE IF NOT EXISTS study_seed_run_legacy_reports (
    task_id              INTEGER PRIMARY KEY REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
    schema_version       INTEGER NOT NULL,
    legacy_phase         TEXT,
    legacy_options_json  TEXT NOT NULL,
    signal_passed_count  INTEGER,
    quality_passed_count INTEGER,
    deduped_count        INTEGER,
    corr_rejected_count  INTEGER,
    accepted_count       INTEGER,
    flipped_count        INTEGER,
    legacy_report_json   TEXT
);

CREATE TABLE IF NOT EXISTS study_seed_run_legacy_items (
    run_id           INTEGER NOT NULL REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
    factor_id        INTEGER NOT NULL,
    signal_passed    INTEGER,
    quality_passed   INTEGER,
    flipped          INTEGER,
    eval_cache_hit   INTEGER NOT NULL,
    cached_eval_id   INTEGER,
    eval_report_json TEXT,
    updated_at       TEXT NOT NULL,
    PRIMARY KEY (run_id, factor_id)
);
