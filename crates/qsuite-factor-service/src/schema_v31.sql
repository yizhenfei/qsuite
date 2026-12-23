-- Migration v31: factor_library_refactor (disable_foreign_keys: true)
-- 1. Drop triggers, legacy range indexes, and cross-namespace views referencing factors or mining_ranges.
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_arena_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
DROP VIEW IF EXISTS accepted_attempt_fitness;
DROP INDEX IF EXISTS idx_mining_ranges_market;
DROP INDEX IF EXISTS idx_mining_ranges_status;
DROP INDEX IF EXISTS idx_mining_ranges_universe;
DROP INDEX IF EXISTS idx_mining_range_factors_status;
DROP INDEX IF EXISTS idx_mining_range_factors_factor;

-- 2. Rebuild factors:
--    - drop is_composite
--    - allow source = 'combine' and backfill lgbm / linear / study-gru to 'combine'
--    - make expr_toml nullable (NULL for non-expr, NOT NULL & non-empty for expr)
--    - add oriented_canonical_hash (exact hashes backfilled in migrate_v31::apply)
CREATE TEMP TABLE saved_factor_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'factors';

CREATE TABLE factors_new (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    market                  TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name                    TEXT,
    description             TEXT,
    kind                    TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'linear', 'gru')),
    source                  TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru', 'gp', 'combine')),
    source_model            TEXT,
    expr_toml               TEXT,
    expr_hash               TEXT NOT NULL,
    canonical_hash          TEXT,
    oriented_canonical_hash TEXT,
    discovery_end_date      TEXT,
    created_at              TEXT NOT NULL,
    updated_at              TEXT NOT NULL,
    CHECK (
        (kind = 'expr' AND expr_toml IS NOT NULL AND expr_toml != ''
         AND canonical_hash IS NOT NULL AND oriented_canonical_hash IS NOT NULL)
        OR
        (kind != 'expr' AND expr_toml IS NULL
         AND canonical_hash IS NULL AND oriented_canonical_hash IS NULL)
    ),
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);

INSERT INTO factors_new (
    id, market, name, description, kind, source, source_model,
    expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
    discovery_end_date, created_at, updated_at
)
SELECT
    id,
    market,
    name,
    description,
    kind,
    CASE
        WHEN kind IN ('lgbm', 'linear')
          OR (kind = 'gru' AND EXISTS (
              SELECT 1 FROM factor_gru_specs g
              WHERE g.factor_id = factors.id AND g.factor_set_id IS NOT NULL
          ))
        THEN 'combine'
        ELSE source
    END,
    source_model,
    CASE WHEN kind = 'expr' THEN expr_toml ELSE NULL END,
    expr_hash,
    CASE WHEN kind = 'expr' THEN COALESCE(canonical_hash, expr_hash) ELSE NULL END,
    CASE WHEN kind = 'expr' THEN COALESCE(canonical_hash, expr_hash) ELSE NULL END,
    discovery_end_date,
    created_at,
    updated_at
FROM factors;

DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;

UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0))
 WHERE name = 'factors';
DROP TABLE saved_factor_seq;

CREATE INDEX idx_factors_market_kind
    ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash
    ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_market_oriented_canonical_hash
    ON factors(market, oriented_canonical_hash) WHERE oriented_canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end
    ON factors(discovery_end_date) WHERE discovery_end_date IS NOT NULL;

-- 3. Rename mining_ranges -> mining_arenas and rebuild mining_range_factors -> mining_arena_factors
--    enforcing automated-only origin ('llm', 'gp', 'gru').
--    Legacy origin='manual' memberships are dropped while factors & factor_evals remain intact.
ALTER TABLE mining_ranges RENAME TO mining_arenas;

CREATE INDEX idx_mining_arenas_market ON mining_arenas(market, status, id DESC);
CREATE INDEX idx_mining_arenas_status ON mining_arenas(status, id DESC);
CREATE INDEX idx_mining_arenas_universe ON mining_arenas(universe, status);

CREATE TABLE mining_arena_factors (
    arena_id    INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'gru')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (arena_id, factor_id)
);

INSERT INTO mining_arena_factors (
    arena_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
)
SELECT
    range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
FROM mining_range_factors
WHERE origin IN ('llm', 'gp', 'gru');

DROP TABLE mining_range_factors;

CREATE INDEX idx_mining_arena_factors_status ON mining_arena_factors(arena_id, status);
CREATE INDEX idx_mining_arena_factors_factor ON mining_arena_factors(factor_id);

-- Rename mining_range_id -> mining_arena_id across factor-owned tables.
DROP INDEX IF EXISTS idx_mining_runs_range;
ALTER TABLE mining_runs RENAME COLUMN mining_range_id TO mining_arena_id;
CREATE INDEX idx_mining_runs_arena ON mining_runs(mining_arena_id, id DESC);

DROP INDEX IF EXISTS idx_gru_mining_runs_range;
ALTER TABLE gru_mining_runs RENAME COLUMN mining_range_id TO mining_arena_id;
CREATE INDEX idx_gru_mining_runs_arena ON gru_mining_runs(mining_arena_id, task_id DESC);

DROP INDEX IF EXISTS idx_gp_mining_runs_range;
ALTER TABLE gp_mining_runs RENAME COLUMN mining_range_id TO mining_arena_id;
CREATE INDEX idx_gp_mining_runs_arena ON gp_mining_runs(mining_arena_id, task_id DESC);

DROP INDEX IF EXISTS idx_factor_eval_tasks_range;
ALTER TABLE factor_eval_tasks RENAME COLUMN mining_range_id TO mining_arena_id;
CREATE INDEX IF NOT EXISTS idx_factor_eval_tasks_arena
    ON factor_eval_tasks(mining_arena_id, task_id DESC)
    WHERE mining_arena_id IS NOT NULL;

-- 4. Create global lightweight expression candidate pool (isolated from factors).
CREATE TABLE expr_candidates (
    id                      INTEGER PRIMARY KEY AUTOINCREMENT,
    market                  TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    expr_toml               TEXT NOT NULL,
    expr_hash               TEXT NOT NULL,
    canonical_hash          TEXT NOT NULL,
    oriented_canonical_hash TEXT NOT NULL,
    source                  TEXT NOT NULL CHECK (source IN ('llm', 'gp', 'manual')),
    source_model            TEXT,
    hypothesis              TEXT,
    generated_end_date      TEXT,
    promoted_factor_id      INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    created_at              TEXT NOT NULL,
    UNIQUE (market, expr_hash)
);

CREATE INDEX idx_expr_candidates_market_oriented
    ON expr_candidates(market, oriented_canonical_hash);
CREATE INDEX idx_expr_candidates_market_canonical
    ON expr_candidates(market, canonical_hash);
CREATE INDEX idx_expr_candidates_unpromoted
    ON expr_candidates(market, generated_end_date, id)
    WHERE promoted_factor_id IS NULL;

-- 5. Arena-scoped candidate rejections (engine-agnostic, decoupled from mining_attempts).
CREATE TABLE mining_arena_rejections (
    arena_id     INTEGER NOT NULL REFERENCES mining_arenas(id) ON DELETE CASCADE,
    candidate_id INTEGER NOT NULL REFERENCES expr_candidates(id) ON DELETE CASCADE,
    origin       TEXT NOT NULL CHECK (origin IN ('llm', 'gp')),
    reason       TEXT NOT NULL CHECK (reason IN ('pathological', 'deadwood', 'quality_failed', 'too_correlated')),
    summary_json TEXT NOT NULL DEFAULT '{}',
    created_at   TEXT NOT NULL,
    PRIMARY KEY (arena_id, candidate_id)
);

CREATE INDEX idx_mining_arena_rejections_candidate
    ON mining_arena_rejections(candidate_id);

-- 6. Recreate all 7 triggers targeting mining_arenas / mining_arena_factors (NULL-safe IS NOT for expr_toml).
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

CREATE TRIGGER IF NOT EXISTS trg_mining_arena_factors_accepted_expr_insert
AFTER INSERT ON mining_arena_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_arena_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_arena_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_arenas SET accepted_expr_generation = accepted_expr_generation + 1 WHERE id = NEW.arena_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_arena_factors_accepted_expr_delete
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

-- 7. Rebuild factor_curations & factor_curation_runs for conservative pure-X directed curation.
--    Removes dup_rank_wrapper, untradable_flicker, empirical_deadwood, dup_dense_param,
--    evidence_start_date, evidence_end_date, anchor_max_abs_ic, stock_anchor_range, etf_anchor_range.
DROP INDEX IF EXISTS idx_factor_curations_seed;
DROP INDEX IF EXISTS idx_factor_curations_canon_h;
DROP INDEX IF EXISTS idx_factor_curations_rank_h;
DROP INDEX IF EXISTS idx_factor_curations_skel_h;
DROP INDEX IF EXISTS idx_factor_curations_canonical;

CREATE TABLE factor_curations_new (
    factor_id               INTEGER PRIMARY KEY REFERENCES factors(id) ON DELETE CASCADE,
    curation_version        INTEGER NOT NULL,
    verdict                 TEXT NOT NULL CHECK (verdict IN (
        'keep', 'mixed_invalid', 'dup_algebraic', 'low_coverage', 'degenerate_ties', 'dup_near_identical'
    )),
    manual_override         TEXT CHECK (manual_override IN ('force_keep', 'force_skip')),
    canonical_hash          TEXT NOT NULL,
    oriented_canonical_hash TEXT NOT NULL,
    canonical_factor_id     INTEGER REFERENCES factors(id),
    canonical_corr          REAL,
    asset_scope             TEXT NOT NULL CHECK (asset_scope IN ('universal','stock_only','etf_only','mixed_invalid')),
    field_groups            TEXT NOT NULL DEFAULT '',
    has_outer_ind_neut      INTEGER NOT NULL DEFAULT 0 CHECK (has_outer_ind_neut IN (0,1)),
    has_standard_windows    INTEGER NOT NULL DEFAULT 1 CHECK (has_standard_windows IN (0,1)),
    ast_nodes               INTEGER NOT NULL,
    ast_depth               INTEGER NOT NULL,
    warmup_days             INTEGER NOT NULL,
    fp_config_hash          TEXT,
    coverage_ratio          REAL,
    max_tie_ratio           REAL,
    rank_autocorr_1d        REAL,
    curated_at              TEXT NOT NULL,
    CHECK (
        (verdict = 'keep' AND canonical_factor_id = factor_id)
        OR (verdict LIKE 'dup_%' AND canonical_factor_id IS NOT NULL AND canonical_factor_id != factor_id)
        OR (verdict != 'keep' AND verdict NOT LIKE 'dup_%' AND canonical_factor_id IS NULL)
    )
);

INSERT INTO factor_curations_new (
    factor_id, curation_version, verdict, manual_override,
    canonical_hash, oriented_canonical_hash, canonical_factor_id, canonical_corr,
    asset_scope, field_groups, has_outer_ind_neut, has_standard_windows,
    ast_nodes, ast_depth, warmup_days, fp_config_hash,
    coverage_ratio, max_tie_ratio, rank_autocorr_1d, curated_at
)
SELECT
    fc.factor_id,
    CASE
        WHEN fc.verdict IN ('dup_rank_wrapper', 'untradable_flicker', 'empirical_deadwood', 'dup_dense_param') THEN 0
        WHEN fc.verdict IN ('dup_algebraic', 'dup_near_identical')
             AND (fc.canonical_factor_id IS NULL
                  OR fc.canonical_factor_id = fc.factor_id
                  OR NOT EXISTS (SELECT 1 FROM factors pf WHERE pf.id = fc.canonical_factor_id)) THEN 0
        ELSE fc.curation_version
    END,
    CASE
        WHEN fc.verdict IN ('mixed_invalid', 'low_coverage', 'degenerate_ties') THEN fc.verdict
        WHEN fc.verdict IN ('dup_algebraic', 'dup_near_identical')
             AND fc.canonical_factor_id IS NOT NULL
             AND fc.canonical_factor_id != fc.factor_id
             AND EXISTS (SELECT 1 FROM factors pf WHERE pf.id = fc.canonical_factor_id) THEN fc.verdict
        ELSE 'keep'
    END,
    fc.manual_override,
    fc.canonical_hash,
    COALESCE((SELECT f.oriented_canonical_hash FROM factors f WHERE f.id = fc.factor_id), fc.canonical_hash),
    CASE
        WHEN fc.verdict IN ('mixed_invalid', 'low_coverage', 'degenerate_ties') THEN NULL
        WHEN fc.verdict IN ('dup_algebraic', 'dup_near_identical')
             AND fc.canonical_factor_id IS NOT NULL
             AND fc.canonical_factor_id != fc.factor_id
             AND EXISTS (SELECT 1 FROM factors pf WHERE pf.id = fc.canonical_factor_id) THEN fc.canonical_factor_id
        ELSE fc.factor_id
    END,
    CASE
        WHEN fc.verdict IN ('dup_algebraic', 'dup_near_identical')
             AND fc.canonical_factor_id IS NOT NULL
             AND fc.canonical_factor_id != fc.factor_id
             AND EXISTS (SELECT 1 FROM factors pf WHERE pf.id = fc.canonical_factor_id) THEN fc.canonical_corr
        ELSE NULL
    END,
    fc.asset_scope,
    fc.field_groups,
    fc.has_outer_ind_neut,
    fc.has_standard_windows,
    fc.ast_nodes,
    fc.ast_depth,
    fc.warmup_days,
    fc.fp_config_hash,
    fc.coverage_ratio,
    fc.max_tie_ratio,
    fc.rank_autocorr_1d,
    fc.curated_at
FROM factor_curations fc
WHERE EXISTS (SELECT 1 FROM factors f WHERE f.id = fc.factor_id);

DROP TABLE factor_curations;
ALTER TABLE factor_curations_new RENAME TO factor_curations;

CREATE INDEX idx_factor_curations_seed ON factor_curations(verdict, asset_scope);
CREATE INDEX idx_factor_curations_oriented_h ON factor_curations(oriented_canonical_hash);
CREATE INDEX idx_factor_curations_canon_h ON factor_curations(canonical_hash);
CREATE INDEX idx_factor_curations_canonical ON factor_curations(canonical_factor_id) WHERE canonical_factor_id IS NOT NULL;

CREATE TABLE saved_curation_run_seq AS
SELECT seq FROM sqlite_sequence WHERE name = 'factor_curation_runs';

CREATE TABLE factor_curation_runs_new (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    mode               TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
    status             TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
    curation_version   INTEGER NOT NULL,
    anchor_config_json TEXT NOT NULL DEFAULT '{}',
    scanned_from_id    INTEGER NOT NULL,
    scanned_to_id      INTEGER NOT NULL,
    scanned_count      INTEGER NOT NULL,
    kept_count         INTEGER NOT NULL,
    dup_count          INTEGER NOT NULL,
    low_quality_count  INTEGER NOT NULL,
    elapsed_ms         INTEGER NOT NULL,
    detail_json        TEXT NOT NULL,
    error_message      TEXT,
    started_at         TEXT NOT NULL,
    finished_at        TEXT,
    seed_run_id        INTEGER REFERENCES study_seed_runs(task_id),
    curation_task_id   INTEGER REFERENCES curation_tasks(task_id),
    CHECK (seed_run_id IS NULL OR curation_task_id IS NULL)
);

INSERT INTO factor_curation_runs_new (
    id, market, mode, status, curation_version, anchor_config_json,
    scanned_from_id, scanned_to_id, scanned_count, kept_count, dup_count,
    low_quality_count, elapsed_ms, detail_json, error_message,
    started_at, finished_at, seed_run_id, curation_task_id
)
SELECT
    id,
    'cn_a',
    mode,
    status,
    curation_version,
    json_patch(
        CASE
            WHEN length(stock_anchor_range) = 22 AND substr(stock_anchor_range, 11, 2) = '..'
            THEN json_object('stock', json_object(
                'start_date', substr(stock_anchor_range, 1, 10),
                'end_date', substr(stock_anchor_range, 13, 10),
                'fp_config_hash', NULLIF(stock_fp_hash, '')
            ))
            ELSE '{}'
        END,
        CASE
            WHEN etf_anchor_range IS NOT NULL AND length(etf_anchor_range) = 22 AND substr(etf_anchor_range, 11, 2) = '..'
            THEN json_object('etf', json_object(
                'start_date', substr(etf_anchor_range, 1, 10),
                'end_date', substr(etf_anchor_range, 13, 10),
                'fp_config_hash', NULLIF(etf_fp_hash, '')
            ))
            ELSE '{}'
        END
    ),
    scanned_from_id,
    scanned_to_id,
    scanned_count,
    kept_count,
    dup_count,
    low_quality_count,
    elapsed_ms,
    detail_json,
    error_message,
    started_at,
    finished_at,
    seed_run_id,
    curation_task_id
FROM factor_curation_runs;

DROP TABLE factor_curation_runs;
ALTER TABLE factor_curation_runs_new RENAME TO factor_curation_runs;

UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_curation_run_seq), 0))
 WHERE name = 'factor_curation_runs';
DROP TABLE saved_curation_run_seq;
