-- Schema v33: allow 'quota_exceeded' outcome in gp_mining_elites so max_accepted truncation
-- is tracked separately from Gate 1 quality failures.

CREATE TABLE gp_mining_elites_new (
    id                     INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id                 INTEGER NOT NULL REFERENCES gp_mining_runs(task_id) ON DELETE CASCADE,
    elite_index            INTEGER NOT NULL,
    generation_found       INTEGER NOT NULL,
    factor_id              INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    expr_hash              TEXT NOT NULL,
    expr_toml              TEXT NOT NULL,
    parent_factor_ids_json TEXT NOT NULL DEFAULT '[]',
    ast_nodes              INTEGER NOT NULL,
    ast_depth              INTEGER NOT NULL,
    train_icir             REAL,
    val_icir               REAL,
    rank_autocorr_1d       REAL,
    max_range_corr         REAL,
    outcome                TEXT NOT NULL CHECK (outcome IN (
                               'val_failed',
                               'hash_dup',
                               'window_probe_failed',
                               'gate1_failed',
                               'gate2_dup',
                               'quota_exceeded',
                               'accepted',
                               'eval_failed'
                           )),
    diagnostic_json        TEXT NOT NULL DEFAULT '{}',
    elapsed_ms             INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    UNIQUE (run_id, elite_index)
);

INSERT INTO gp_mining_elites_new(
    id, run_id, elite_index, generation_found, factor_id, expr_hash, expr_toml,
    parent_factor_ids_json, ast_nodes, ast_depth, train_icir, val_icir,
    rank_autocorr_1d, max_range_corr, outcome, diagnostic_json, elapsed_ms, created_at
)
SELECT
    id, run_id, elite_index, generation_found, factor_id, expr_hash, expr_toml,
    parent_factor_ids_json, ast_nodes, ast_depth, train_icir, val_icir,
    rank_autocorr_1d, max_range_corr, outcome, diagnostic_json, elapsed_ms, created_at
FROM gp_mining_elites;

DROP TABLE gp_mining_elites;
ALTER TABLE gp_mining_elites_new RENAME TO gp_mining_elites;
CREATE INDEX idx_gp_mining_elites_run ON gp_mining_elites(run_id, outcome, elite_index);
