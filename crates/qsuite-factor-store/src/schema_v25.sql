-- Migration v25: linear_combine (disable_foreign_keys: true)
-- 1. 先删除全部 7 个引用 factors 的触发器，避免重建及 RENAME TO factors 报错
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_mining_range_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;

-- 2. 无损重建 factors 主表，放宽 kind 约束增加 'linear'
CREATE TEMP TABLE saved_factor_seq AS
    SELECT seq FROM sqlite_sequence WHERE name = 'factors';

CREATE TABLE factors_new (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    market             TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name               TEXT,
    description        TEXT,
    expr_toml          TEXT NOT NULL,
    expr_hash          TEXT NOT NULL,
    source             TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru')),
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
SELECT id, market, name, description, expr_toml, expr_hash, source,
       created_at, updated_at, kind, source_model, canonical_hash, discovery_end_date
FROM factors;

DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;

UPDATE sqlite_sequence
   SET seq = max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0))
 WHERE name = 'factors';
DROP TABLE saved_factor_seq;

-- 3. 重建 factors 上全部 3 个索引
CREATE INDEX idx_factors_market_kind
    ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash
    ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_factors_discovery_end
    ON factors(discovery_end_date) WHERE discovery_end_date IS NOT NULL;

-- 4. 重建全部 7 个关联触发器（对齐 schema_v22 + schema_v23 + schema_v24）
CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_insert
AFTER INSERT ON study_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_update
AFTER UPDATE OF status ON study_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_study_factors_accepted_expr_delete
AFTER DELETE ON study_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = OLD.study_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_insert
AFTER INSERT ON mining_range_factors
WHEN NEW.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_update
AFTER UPDATE OF status ON mining_range_factors
WHEN (OLD.status = 'accepted' OR NEW.status = 'accepted')
 AND OLD.status != NEW.status
 AND EXISTS (SELECT 1 FROM factors WHERE id = NEW.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = NEW.range_id;
END;

CREATE TRIGGER IF NOT EXISTS trg_mining_range_factors_accepted_expr_delete
AFTER DELETE ON mining_range_factors
WHEN OLD.status = 'accepted'
 AND EXISTS (SELECT 1 FROM factors WHERE id = OLD.factor_id AND kind = 'expr')
BEGIN
    UPDATE mining_ranges SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id = OLD.range_id;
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

-- 5. 将 1:1 扩展表无损重命名为通用组合规格表 factor_combine_specs
ALTER TABLE factor_lgbm_specs RENAME TO factor_combine_specs;
