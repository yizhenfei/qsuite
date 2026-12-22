-- Migration v31: factor_library_refactor (disable_foreign_keys: true)
-- 1. Drop triggers and cross-namespace views referencing factors or mining_range_factors.
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
DROP VIEW IF EXISTS accepted_attempt_fitness;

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

-- 3. Rebuild mining_range_factors to enforce automated-only origin ('llm', 'gp', 'gru').
--    Legacy origin='manual' memberships are dropped while factors & factor_evals remain intact.
CREATE TABLE mining_range_factors_new (
    range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gp', 'gru')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (range_id, factor_id)
);

INSERT INTO mining_range_factors_new (
    range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
)
SELECT
    range_id, factor_id, eval_id, status, status_note, origin, added_at, updated_at
FROM mining_range_factors
WHERE origin IN ('llm', 'gp', 'gru');

DROP TABLE mining_range_factors;
ALTER TABLE mining_range_factors_new RENAME TO mining_range_factors;

CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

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

-- 5. Recreate all 7 triggers (exact semantics with v26, NULL-safe IS NOT for expr_toml).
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
 AND (OLD.expr_toml IS NOT NEW.expr_toml OR OLD.expr_hash IS NOT NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT range_id FROM mining_range_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;
