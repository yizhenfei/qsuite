-- Migration v24: size_neutralize_modes (disable_foreign_keys: true)
-- Drop triggers referencing mining_ranges before dropping/renaming the table.
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;

CREATE TEMP TABLE saved_mining_range_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'mining_ranges';

CREATE TABLE mining_ranges_new (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    market                   TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    bar_interval             TEXT NOT NULL DEFAULT '1d' CHECK (bar_interval IN ('15m', '1h', '4h', '1d')),
    fee_bps                  REAL NOT NULL DEFAULT 0.0 CHECK (fee_bps >= 0.0),
    name                     TEXT NOT NULL UNIQUE,
    description              TEXT NOT NULL DEFAULT '',
    universe                 TEXT NOT NULL,
    benchmark                TEXT NOT NULL,
    min_list_days            INTEGER NOT NULL DEFAULT 60 CHECK (min_list_days >= 0),
    neutralize               TEXT NOT NULL CHECK (neutralize IN (
        'none', 'market', 'sector', 'industry', 'market_size', 'sector_size', 'industry_size'
    )),
    exec_price               TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    start_date               TEXT NOT NULL,
    end_date                 TEXT NOT NULL,
    status                   TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    accepted_expr_generation INTEGER NOT NULL DEFAULT 0,
    created_at               TEXT NOT NULL,
    updated_at               TEXT NOT NULL,
    CHECK (start_date <= end_date)
);

INSERT INTO mining_ranges_new(
    id, market, bar_interval, fee_bps, name, description, universe, benchmark,
    min_list_days, neutralize, exec_price, start_date, end_date, status,
    accepted_expr_generation, created_at, updated_at
)
SELECT
    id, market, bar_interval, fee_bps, name, description, universe, benchmark,
    min_list_days, neutralize, exec_price, start_date, end_date, status,
    accepted_expr_generation, created_at, updated_at
FROM mining_ranges;

DROP TABLE mining_ranges;
ALTER TABLE mining_ranges_new RENAME TO mining_ranges;

UPDATE sqlite_sequence
SET seq = max(seq, coalesce((SELECT seq FROM saved_mining_range_seq), 0))
WHERE name = 'mining_ranges';
DROP TABLE saved_mining_range_seq;

CREATE INDEX idx_mining_ranges_market ON mining_ranges(market, status, id DESC);
CREATE INDEX idx_mining_ranges_status ON mining_ranges(status, id DESC);
CREATE INDEX idx_mining_ranges_universe ON mining_ranges(universe, status);

-- Recreate triggers dropped before rebuilding mining_ranges (exact match with v23).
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
