-- 1. 研究课题扩展市场域、K 线周期与时序交易费率契约（存量课题自动归为 'cn_a' + '1d'）
ALTER TABLE studies ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE studies ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('15m', '1h', '4h', '1d'));
ALTER TABLE studies ADD COLUMN fee_bps REAL NOT NULL DEFAULT 0.0
    CHECK (fee_bps >= 0.0);

CREATE INDEX idx_studies_market ON studies(market, id DESC);

-- 2. 取消全局仅允许 1 个默认课题的单列唯一索引，升级为「每个市场域各自允许 1 个默认活跃课题」
DROP INDEX IF EXISTS idx_studies_single_default;
CREATE UNIQUE INDEX idx_studies_default_per_market
    ON studies(market) WHERE is_default = 1;

-- 3. 无损重建 factors 表（Migration v22 声明 disable_foreign_keys: true），
-- 将全局 UNIQUE(expr_hash)/UNIQUE(name) 升级为按市场隔离的 UNIQUE(market, expr_hash) 与 UNIQUE(market, name)
-- 先删除引用 factors 的触发器，避免 ALTER TABLE ... RENAME TO factors 时触发 SQLite 触发器校验报错
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_insert;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_update;
DROP TRIGGER IF EXISTS trg_study_factors_accepted_expr_delete;
DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
CREATE TEMP TABLE saved_factor_seq AS SELECT seq FROM sqlite_sequence WHERE name='factors';
CREATE TABLE factors_new (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    market         TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    name           TEXT,
    description    TEXT,
    expr_toml      TEXT NOT NULL,
    expr_hash      TEXT NOT NULL,
    source         TEXT NOT NULL CHECK (source IN ('manual', 'llm', 'gru')),
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    kind           TEXT NOT NULL DEFAULT 'expr' CHECK (kind IN ('expr', 'lgbm', 'gru')),
    source_model   TEXT,
    canonical_hash TEXT,
    UNIQUE (market, expr_hash),
    UNIQUE (market, name)
);
INSERT INTO factors_new (
    id, market, name, description, expr_toml, expr_hash, source,
    created_at, updated_at, kind, source_model, canonical_hash
)
SELECT id, 'cn_a', name, description, expr_toml, expr_hash, source,
       created_at, updated_at, kind, source_model, canonical_hash
FROM factors;
DROP TABLE factors;
ALTER TABLE factors_new RENAME TO factors;
UPDATE sqlite_sequence SET seq=max(seq, coalesce((SELECT seq FROM saved_factor_seq), 0)) WHERE name='factors';
DROP TABLE saved_factor_seq;
CREATE INDEX idx_factors_market_kind ON factors(market, kind, id DESC);
CREATE INDEX idx_factors_market_canonical_hash ON factors(market, canonical_hash) WHERE canonical_hash IS NOT NULL;

-- Recreate all v19 triggers dropped before rebuilding factors table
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

CREATE TRIGGER IF NOT EXISTS trg_factors_accepted_expr_update
AFTER UPDATE OF expr_toml, expr_hash ON factors
WHEN OLD.kind = 'expr'
 AND (OLD.expr_toml != NEW.expr_toml OR OLD.expr_hash != NEW.expr_hash)
BEGIN
    UPDATE studies SET accepted_expr_generation = accepted_expr_generation + 1
    WHERE id IN (SELECT study_id FROM study_factors WHERE factor_id = NEW.id AND status = 'accepted');
END;

-- 4. 因子评测记录表扩展周期与结构化时序指标列
ALTER TABLE factor_evals ADD COLUMN market TEXT NOT NULL DEFAULT 'cn_a'
    CHECK (market IN ('cn_a', 'crypto'));
ALTER TABLE factor_evals ADD COLUMN bar_interval TEXT NOT NULL DEFAULT '1d'
    CHECK (bar_interval IN ('15m', '1h', '4h', '1d'));
ALTER TABLE factor_evals ADD COLUMN fee_bps REAL NOT NULL DEFAULT 0.0;
ALTER TABLE factor_evals ADD COLUMN ts_metrics_json TEXT;
