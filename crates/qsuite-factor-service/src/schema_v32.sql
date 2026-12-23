-- STRICT ANY keeps bound doubles as REAL, including -0.0, without integer affinity conversion.
CREATE TABLE factor_top5_screens (
    factor_id          INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    eval_config_hash   TEXT NOT NULL CHECK (eval_config_hash <> ''),
    horizon            INTEGER NOT NULL CHECK (horizon IN (1, 5, 10, 20)),
    ann_excess         ANY CHECK (typeof(ann_excess) IN ('real', 'null')),
    ir                 ANY CHECK (typeof(ir) IN ('real', 'null')),
    one_sided_turnover ANY CHECK (typeof(one_sided_turnover) IN ('real', 'null')),
    PRIMARY KEY (factor_id, eval_config_hash, horizon)
) STRICT, WITHOUT ROWID;

-- Readers get the current hash from factors. Invalidate all windows in the same transaction.
CREATE TRIGGER trg_factors_invalidate_top5_screens
AFTER UPDATE OF expr_hash ON factors
WHEN NEW.expr_hash <> OLD.expr_hash
BEGIN
    DELETE FROM factor_top5_screens WHERE factor_id = OLD.id;
END;
