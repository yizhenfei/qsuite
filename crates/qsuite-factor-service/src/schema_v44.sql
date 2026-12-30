-- Scope-aware GRU runs and models retain independent replay evidence.
ALTER TABLE gru_mining_runs ADD COLUMN training_plan_json TEXT;
ALTER TABLE factor_gru_specs ADD COLUMN training_plan_json TEXT;
ALTER TABLE factor_gru_segment_models ADD COLUMN continuation_slices_json TEXT;
