CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL DEFAULT 'factor_mine',
    status TEXT NOT NULL DEFAULT 'queued' CHECK(status IN ('queued','running','completed','failed','cancelled')),
    title TEXT NOT NULL,
    stop_reason TEXT,
    config_toml_path TEXT NOT NULL DEFAULT '',
    pricing_model TEXT NOT NULL,
    currency TEXT NOT NULL,
    max_cost_per_factor TEXT NOT NULL,
    window_secs INTEGER NOT NULL,
    max_total_cost TEXT,
    total_cost TEXT NOT NULL DEFAULT '0',
    total_rounds INTEGER NOT NULL DEFAULT 0,
    total_generated INTEGER NOT NULL DEFAULT 0,
    total_accepted INTEGER NOT NULL DEFAULT 0,
    active_ms INTEGER NOT NULL DEFAULT 0,
    active_secs INTEGER GENERATED ALWAYS AS (active_ms / 1000) VIRTUAL,
    waves_completed INTEGER NOT NULL DEFAULT 0,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    current_run_id INTEGER,
    current_pid INTEGER,
    log_path TEXT NOT NULL DEFAULT '',
    error_message TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(status, id);
CREATE INDEX IF NOT EXISTS jobs_pricing ON jobs(pricing_model, status);

CREATE TABLE IF NOT EXISTS mining_round_metrics (
    id INTEGER PRIMARY KEY,
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    wave_no INTEGER NOT NULL,
    run_id INTEGER NOT NULL,
    round_no INTEGER NOT NULL,
    recorded_at TEXT NOT NULL,
    generated INTEGER NOT NULL,
    accepted INTEGER NOT NULL,
    gate1_failed INTEGER NOT NULL,
    gate2_dup INTEGER NOT NULL,
    hash_dup INTEGER NOT NULL,
    rejected_syntax INTEGER NOT NULL,
    input_cache_hit_tokens INTEGER NOT NULL,
    input_cache_miss_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    pricing_tier TEXT NOT NULL,
    round_cost TEXT NOT NULL,
    currency TEXT NOT NULL,
    active_ms INTEGER NOT NULL,
    timing_json TEXT NOT NULL,
    UNIQUE(job_id, wave_no, run_id, round_no)
);
CREATE INDEX IF NOT EXISTS mining_active_window ON mining_round_metrics(job_id, active_ms);
CREATE INDEX IF NOT EXISTS mining_recorded_at ON mining_round_metrics(job_id, recorded_at);

CREATE TABLE IF NOT EXISTS pricing_sources (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    url TEXT NOT NULL,
    auto_sync_enabled INTEGER NOT NULL,
    sync_interval_secs INTEGER NOT NULL,
    last_checked_at TEXT,
    last_verified_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS model_pricing (
    model TEXT PRIMARY KEY,
    source_id INTEGER REFERENCES pricing_sources(id) ON DELETE SET NULL,
    currency TEXT NOT NULL,
    timezone_offset_minutes INTEGER NOT NULL,
    tiers_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS model_pricing_source ON model_pricing(source_id);
CREATE TABLE IF NOT EXISTS maintenance_events (
    id INTEGER PRIMARY KEY,
    event_type TEXT NOT NULL,
    status TEXT NOT NULL,
    title TEXT NOT NULL,
    summary TEXT NOT NULL,
    source_id INTEGER,
    payload_json TEXT NOT NULL,
    resolution_note TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS maintenance_pending ON maintenance_events(source_id) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS maintenance_status ON maintenance_events(status, id);
CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
