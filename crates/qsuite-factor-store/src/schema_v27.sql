-- Migration v27: factor is_composite metadata & backfill
ALTER TABLE factors
    ADD COLUMN is_composite INTEGER NOT NULL DEFAULT 0
    CHECK (is_composite IN (0, 1));

-- 存量无损回填：所有模型合成因子 (lgbm/linear/gru) 及有父因子的衍生因子标记为 composite
UPDATE factors
   SET is_composite = 1
 WHERE kind IN ('lgbm', 'linear', 'gru')
    OR EXISTS (SELECT 1 FROM factor_parents p WHERE p.child_id = factors.id);

CREATE INDEX idx_factors_market_kind_composite
    ON factors(market, kind, is_composite, id DESC);
