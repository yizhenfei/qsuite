-- Migration v23: global_factor_mining (disable_foreign_keys: true)
-- 1. 全局挖掘靶场主表（强制闭合时间窗，支持 cn_a / crypto 多市场契约）
CREATE TABLE mining_ranges (
    id                       INTEGER PRIMARY KEY AUTOINCREMENT,
    market                   TEXT NOT NULL DEFAULT 'cn_a' CHECK (market IN ('cn_a', 'crypto')),
    bar_interval             TEXT NOT NULL DEFAULT '1d' CHECK (bar_interval IN ('15m', '1h', '4h', '1d')),
    fee_bps                  REAL NOT NULL DEFAULT 0.0 CHECK (fee_bps >= 0.0),
    name                     TEXT NOT NULL UNIQUE,
    description              TEXT NOT NULL DEFAULT '',
    universe                 TEXT NOT NULL,
    benchmark                TEXT NOT NULL,
    min_list_days            INTEGER NOT NULL DEFAULT 60 CHECK (min_list_days >= 0),
    neutralize               TEXT NOT NULL CHECK (neutralize IN ('none', 'market', 'sector', 'industry', 'subindustry')),
    exec_price               TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    start_date               TEXT NOT NULL,
    end_date                 TEXT NOT NULL,
    status                   TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'archived')),
    accepted_expr_generation INTEGER NOT NULL DEFAULT 0,
    created_at               TEXT NOT NULL,
    updated_at               TEXT NOT NULL,
    CHECK (start_date <= end_date)
);

CREATE INDEX idx_mining_ranges_market ON mining_ranges(market, status, id DESC);
CREATE INDEX idx_mining_ranges_status ON mining_ranges(status, id DESC);
CREATE INDEX idx_mining_ranges_universe ON mining_ranges(universe, status);

-- 2. 靶场内因子名册与排斥圈表（直接锚定唯一权威 eval_id）
CREATE TABLE mining_range_factors (
    range_id    INTEGER NOT NULL REFERENCES mining_ranges(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    status      TEXT NOT NULL CHECK (status IN ('accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('llm', 'gru', 'manual')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (range_id, factor_id)
);

CREATE INDEX idx_mining_range_factors_status ON mining_range_factors(range_id, status);
CREATE INDEX idx_mining_range_factors_factor ON mining_range_factors(factor_id);

-- 3. 全局因子主表新增发现时间水印
ALTER TABLE factors ADD COLUMN discovery_end_date TEXT;
CREATE INDEX idx_factors_discovery_end ON factors(discovery_end_date)
    WHERE discovery_end_date IS NOT NULL;

-- 4. 因子同步运行记录新增时间防火墙拦截计数
ALTER TABLE study_seed_runs ADD COLUMN firewall_blocked_count INTEGER NOT NULL DEFAULT 0;

-- 5. 靶场内已采纳表达式因子修订代际触发器（对齐 #83 Worker 端增量筛选）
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

DROP TRIGGER IF EXISTS trg_factors_accepted_expr_update;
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
