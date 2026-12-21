-- Migration v26: gp_mining (disable_foreign_keys: true)
-- 1. Drop all triggers referencing factors or mining_range_factors before rebuilding tables.
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
DROP VIEW IF EXISTS accepted_attempt_fitness;

-- 2. Rebuild factors to widen source CHECK to include 'gp' (exact match with schema_v22 + v23 + v25).
CREATE TEMP TABLE saved_factor_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'factors';

CREATE TABLE factors_new (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name               TEXT,
    description        TEXT,
    expr_toml          TEXT NOT NULL,
    expr_hash          TEXT NOT NULL,
    source             TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru', 'gp')),
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL,
    kind               TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'linear', 'gru')),
    source_model       TEXT,
    canonical_hash     TEXT,
    discovery_end_date TEXT,
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);

INSERT INTO factors_new (
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
)
SELECT
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
FROM factors;

DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;

UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0))
 WHERE name = 'factors';
DROP TABLE saved_factor_seq;

CREATE INDEX idx_factors_market_kind ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash ON factors(market, canonical_hash)
    WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end ON factors(discovery_end_date)
    WHERE discovery_end_date IS NOT NULL;

-- 3. Rebuild mining_range_factors to widen origin CHECK to include 'gp'.
CREATE TABLE mining_range_factors_new (
    range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gru', 'manual', 'gp')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (range_id, factor_id)
);

INSERT INTO mining_range_factors_new (
    range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
)
SELECT
    range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
FROM mining_range_factors;

DROP TABLE mining_range_factors;
ALTER TABLE mining_range_factors_new RENAME TO mining_range_factors;

CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

-- 4. Recreate all 7 triggers (exact match with schema_v22 + schema_v23 + schema_v24).
CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_insert
AFTER INSERT ON study_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_update
AFTER UPDATE OF status ON study_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_delete
AFTER DELETE ON study_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_insert
AFTER INSERT ON mining_range_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_range_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_delete
AFTER DELETE ON mining_range_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.range_id;
END;

CREATE TRIGGER trg_factors_accepted_expr_update
AFTER UPDATE OF expr_toml, expr_hash ON factors
WHEN OLD.kind = 'expr'
 AND (OLD.expr_toml != NEW.expr_toml OR OLD.expr_hash != NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT range_id FROM mining_range_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;

-- 5. GP mining run main table (IS-A shared PK task_id = tasks.task_id, no redundant parent status columns).
CREATE TABLE gp_mining_runs (
    task_id               INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_range_id       INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    name                  TEXT NOT NULL DEFAULT '',
    config_hash           TEXT NOT NULL,
    config_json           TEXT NOT NULL,
    seed_mode             TEXT NOT NULL CHECK (seed_mode IN ('random', 'hybrid', 'seed_only')),
    rng_seed              INTEGER NOT NULL,
    generations_total     INTEGER NOT NULL CHECK (generations_total >= 1),
    generations_completed INTEGER NOT NULL DEFAULT 0 CHECK (generations_completed >= 0),
    population_size       INTEGER NOT NULL CHECK (population_size >= 10),
    total_evaluated       INTEGER NOT NULL DEFAULT 0,
    total_dedup_skipped   INTEGER NOT NULL DEFAULT 0,
    hall_of_fame_size     INTEGER NOT NULL DEFAULT 0,
    total_accepted        INTEGER NOT NULL DEFAULT 0,
    best_train_icir       REAL,
    best_val_icir         REAL,
    created_at            TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);
CREATE INDEX idx_gp_mining_runs_range ON gp_mining_runs(mining_range_id, task_id DESC);

-- 6. Generation-level aggregated convergence statistics (intermediate populations never pollute factors).
CREATE TABLE gp_generation_stats (
    run_id              INTEGER NOT NULL REFERENCES gp_mining_runs(task_id) ON DELETE CASCADE,
    generation          INTEGER NOT NULL CHECK (generation >= 0),
    evaluated_count     INTEGER NOT NULL,
    dedup_skipped_count INTEGER NOT NULL,
    viable_count        INTEGER NOT NULL,
    best_fitness        REAL,
    best_train_icir     REAL,
    median_train_icir   REAL,
    mean_ast_nodes      REAL NOT NULL,
    mean_ast_depth      REAL NOT NULL,
    unique_skeletons    INTEGER NOT NULL,
    hall_of_fame_count  INTEGER NOT NULL,
    elapsed_ms          INTEGER NOT NULL,
    created_at          TEXT NOT NULL,
    PRIMARY KEY (run_id, generation)
);

-- 7. Final Hall-of-Fame Top-K elite admission audit records.
CREATE TABLE gp_mining_elites (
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
                               'accepted',
                               'eval_failed'
                           )),
    diagnostic_json        TEXT NOT NULL DEFAULT '{}',
    elapsed_ms             INTEGER NOT NULL DEFAULT 0,
    created_at             TEXT NOT NULL,
    UNIQUE (run_id, elite_index)
);
CREATE INDEX idx_gp_mining_elites_run ON gp_mining_elites(run_id, outcome, elite_index);
