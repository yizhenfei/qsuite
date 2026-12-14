CREATE TABLE strategies (
    id                    INTEGER PRIMARY KEY AUTOINCREMENT,
    name                  TEXT NOT NULL UNIQUE,
    description           TEXT NOT NULL DEFAULT '',
    source_code           TEXT NOT NULL,
    factor_slots_json     TEXT NOT NULL DEFAULT '[]',
    param_specs_json      TEXT NOT NULL DEFAULT '[]',
    latest_build_id       INTEGER REFERENCES strategy_builds(id),
    last_compile_status   TEXT NOT NULL DEFAULT 'never'
                          CHECK (last_compile_status IN ('never', 'building', 'succeeded', 'failed')),
    last_compile_output   TEXT NOT NULL DEFAULT '',
    last_diagnostics_json TEXT NOT NULL DEFAULT '[]',
    last_compiled_at      TEXT,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE TABLE strategy_builds (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy_id         INTEGER NOT NULL REFERENCES strategies(id) ON DELETE CASCADE,
    build_seq           INTEGER NOT NULL CHECK (build_seq >= 1),
    source_code         TEXT NOT NULL,
    source_sha256       TEXT NOT NULL,
    plugin_sha256       TEXT NOT NULL,
    artifact_rel_path   TEXT NOT NULL,
    abi_version         INTEGER NOT NULL,
    meta_name           TEXT NOT NULL,
    meta_version        TEXT NOT NULL,
    meta_description    TEXT NOT NULL,
    factor_slots_json   TEXT NOT NULL DEFAULT '[]',
    param_specs_json    TEXT NOT NULL DEFAULT '[]',
    compiler_output     TEXT NOT NULL DEFAULT '',
    compile_duration_ms INTEGER NOT NULL,
    created_at          TEXT NOT NULL,
    UNIQUE (strategy_id, build_seq)
);

CREATE INDEX idx_strategy_builds_strategy ON strategy_builds(strategy_id, build_seq DESC);

ALTER TABLE backtest_runs ADD COLUMN strategy_id INTEGER REFERENCES strategies(id);
ALTER TABLE backtest_runs ADD COLUMN strategy_build_id INTEGER REFERENCES strategy_builds(id);
ALTER TABLE backtest_runs ADD COLUMN factor_bindings_json TEXT NOT NULL DEFAULT '[]';

CREATE TABLE backtest_tasks (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id          INTEGER NOT NULL,
    segment_seq       INTEGER NOT NULL,
    name              TEXT,
    strategy_id       INTEGER NOT NULL REFERENCES strategies(id),
    strategy_build_id INTEGER NOT NULL REFERENCES strategy_builds(id),
    status            TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled')),
    request_json      TEXT NOT NULL,
    run_id            INTEGER REFERENCES backtest_runs(id) ON DELETE SET NULL,
    error_message     TEXT,
    created_at        TEXT NOT NULL,
    started_at        TEXT,
    finished_at       TEXT,
    updated_at        TEXT NOT NULL
);

CREATE INDEX idx_backtest_tasks_study ON backtest_tasks(study_id, segment_seq, id DESC);
CREATE INDEX idx_backtest_tasks_status ON backtest_tasks(status, id ASC);
