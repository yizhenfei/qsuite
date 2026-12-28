-- NULL is missing evidence, never a fixed-column plan. Both owners outlive
-- the optional factor-set reference and may be removed independently.
ALTER TABLE study_combine_runs ADD COLUMN training_plan_json TEXT;
ALTER TABLE study_combine_runs ADD COLUMN reuse_factor_id INTEGER REFERENCES factors(id);
ALTER TABLE factor_combine_specs ADD COLUMN training_plan_json TEXT;
ALTER TABLE factor_combine_segment_models ADD COLUMN continuation_slices_json TEXT;
