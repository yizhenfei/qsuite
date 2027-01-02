-- Match only the candidate window and the four list projections. Curves and
-- the larger diagnostic payload stay out of the read path.
CREATE INDEX idx_factor_cne5_spec_factor ON factor_cne5_evals (
    cne5_spec_hash, cne5_spec_version, factor_id, window_hash,
    r2_total_mean, r2_style_mean, pure_rank_ic_ann_ir_5d, ic_retention_5d
);

-- Freeze just the compact diagnostic projections used by each selection.
ALTER TABLE study_factor_sets ADD COLUMN cne5_json TEXT
    CHECK (cne5_json IS NULL OR json_type(cne5_json) = 'object');
ALTER TABLE study_factor_set_slices ADD COLUMN cne5_json TEXT
    CHECK (cne5_json IS NULL OR json_type(cne5_json) = 'object');
