-- Migration v41: mining_arena_batch_eval_import
-- 1. Rebuild mining_arena_factors to add origin='import', preserving v38 job_id, indexes, and triggers.
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
DROP VIEW IF EXISTS accepted_attempt_fitness;

CREATE TABLE mining_arena_factors_new (
    arena_id    INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'gru', 'import')),
    job_id      INTEGER,
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (arena_id, factor_id)
);

INSERT INTO mining_arena_factors_new (
    arena_id, factor_id, eval_id, status, status_note, origin, job_id, added_at, updated_at
)
SELECT
    arena_id, factor_id, eval_id, status, status_note, origin, job_id, added_at, updated_at
FROM mining_arena_factors;

DROP TABLE mining_arena_factors;
ALTER TABLE mining_arena_factors_new RENAME TO mining_arena_factors;

CREATE INDEX idx_mining_arena_factors_status ON mining_arena_factors(arena_id, status);
CREATE INDEX idx_mining_arena_factors_factor ON mining_arena_factors(factor_id);
CREATE INDEX IF NOT EXISTS idx_mining_arena_factors_arena_job
    ON mining_arena_factors(arena_id, job_id)
    WHERE job_id IS NOT NULL;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_insert
AFTER INSERT ON mining_arena_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_arena_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER trg_mining_arena_factors_accepted_expr_delete
AFTER DELETE ON mining_arena_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = OLD.arena_id;
END;

CREATE TRIGGER trg_factors_accepted_expr_update
AFTER UPDATE OF expr_toml, expr_hash ON factors
WHEN OLD.kind = 'expr'
 AND (OLD.expr_toml IS NOT NEW.expr_toml OR OLD.expr_hash IS NOT NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT arena_id FROM mining_arena_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;

-- 2. Rebuild mining_arena_rejections to add origin='import', preserving v38 job_id and v39 ic_horizon.
CREATE TABLE mining_arena_rejections_new (
    arena_id     INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    candidate_id INTEGER NOT NULL REFERENCES expr_candidates(id) ON DELETE CASCADE,
    origin       TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'import')),
    reason       TEXT NOT NULL CHECK (reason IN ('pathological', 'deadwood', 'quality_failed', 'too_correlated')),
    summary_json TEXT NOT NULL DEFAULT '{}',
    job_id       INTEGER,
    created_at   TEXT NOT NULL,
    ic_horizon   INTEGER CHECK (ic_horizon IS NULL OR ic_horizon IN (1, 5)),
    PRIMARY KEY (arena_id, candidate_id)
);

INSERT INTO mining_arena_rejections_new (
    arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
)
SELECT
    arena_id, candidate_id, origin, reason, summary_json, job_id, created_at, ic_horizon
FROM mining_arena_rejections;

DROP TABLE mining_arena_rejections;
ALTER TABLE mining_arena_rejections_new RENAME TO mining_arena_rejections;

CREATE INDEX idx_mining_arena_rejections_candidate
    ON mining_arena_rejections(candidate_id);
CREATE INDEX IF NOT EXISTS idx_mining_arena_rejections_arena_job
    ON mining_arena_rejections(arena_id, job_id)
    WHERE job_id IS NOT NULL;

-- 3. Batch eval & admission import run header table (1 active run per arena).
CREATE TABLE mining_arena_import_runs (
    task_id                INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
    mining_arena_id        INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    ic_horizon             INTEGER NOT NULL CHECK (ic_horizon IN (1, 5)),
    is_active              INTEGER NOT NULL DEFAULT 1 CHECK (is_active IN (0, 1)),
    options_json           TEXT NOT NULL,
    total_candidates       INTEGER NOT NULL DEFAULT 0,
    firewall_blocked_count INTEGER NOT NULL DEFAULT 0,
    skipped_existing_count INTEGER NOT NULL DEFAULT 0,
    eval_cache_hit_count   INTEGER NOT NULL DEFAULT 0,
    evaluated_count        INTEGER NOT NULL DEFAULT 0,
    eval_failed_count      INTEGER NOT NULL DEFAULT 0,
    quality_failed_count   INTEGER NOT NULL DEFAULT 0,
    corr_rejected_count    INTEGER NOT NULL DEFAULT 0,
    accepted_count         INTEGER NOT NULL DEFAULT 0,
    report_json            TEXT,
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL
);

CREATE INDEX idx_mining_arena_import_runs_arena
    ON mining_arena_import_runs(mining_arena_id, task_id DESC);
CREATE UNIQUE INDEX idx_mining_arena_import_runs_one_active
    ON mining_arena_import_runs(mining_arena_id)
    WHERE is_active = 1;

CREATE TRIGGER trg_tasks_sync_arena_import_active
AFTER UPDATE OF status ON tasks
WHEN NEW.kind = 'arena_import'
 AND NEW.status IN ('completed', 'cancelled', 'failed')
BEGIN
    UPDATE mining_arena_import_runs
       SET is_active = 0, updated_at = NEW.updated_at
     WHERE task_id = NEW.task_id AND is_active = 1;
END;

-- 4. Per-factor import audit items (bounded pagination by ordinal/outcome).
CREATE TABLE mining_arena_import_items (
    run_id             INTEGER NOT NULL REFERENCES mining_arena_import_runs(task_id) ON DELETE CASCADE,
    factor_id          INTEGER NOT NULL,
    ordinal            INTEGER NOT NULL,
    outcome            TEXT NOT NULL CHECK (outcome IN (
                           'pending', 'firewall_blocked', 'skipped_existing',
                           'eval_failed', 'quality_failed', 'too_correlated', 'accepted'
                       )),
    eval_id            INTEGER REFERENCES factor_evals(id) ON DELETE SET NULL,
    eval_cache_hit     INTEGER NOT NULL DEFAULT 0 CHECK (eval_cache_hit IN (0, 1)),
    rank_ic_mean       REAL,
    rank_ic_ann_ir     REAL,
    conflict_factor_id INTEGER,
    max_abs_corr       REAL,
    detail_json        TEXT,
    updated_at         TEXT NOT NULL,
    PRIMARY KEY (run_id, factor_id)
);

CREATE INDEX idx_mining_arena_import_items_outcome
    ON mining_arena_import_items(run_id, outcome, ordinal);
CREATE INDEX idx_mining_arena_import_items_ordinal
    ON mining_arena_import_items(run_id, ordinal);
