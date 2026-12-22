-- Migration v29: pit_factor_sets_and_combine_context
ALTER TABLE study_factor_sets ADD COLUMN eval_config_hash TEXT;
ALTER TABLE factor_combine_specs ADD COLUMN context_factors_json TEXT NOT NULL DEFAULT '[]';
