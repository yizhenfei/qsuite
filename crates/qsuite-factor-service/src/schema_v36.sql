-- Migration v36: factor_field_groups_and_quotas
-- Persist static field_groups metadata on factors and quota shortfall summaries on factor sets / rolling slices.

ALTER TABLE factors ADD COLUMN field_groups_json TEXT;
ALTER TABLE study_factor_sets ADD COLUMN quota_shortfalls_json TEXT;
ALTER TABLE study_factor_set_slices ADD COLUMN quota_shortfalls_json TEXT;
