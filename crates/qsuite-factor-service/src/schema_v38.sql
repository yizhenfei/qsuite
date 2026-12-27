-- Migration v38: mining_lineage_attribution
-- Adds nullable job_id provenance to mining_arena_factors and mining_arena_rejections
-- without cross-namespace foreign keys so standalone factor-service databases remain valid.

ALTER TABLE mining_arena_factors ADD COLUMN job_id INTEGER;
CREATE INDEX IF NOT EXISTS idx_mining_arena_factors_arena_job
    ON mining_arena_factors(arena_id, job_id)
    WHERE job_id IS NOT NULL;

ALTER TABLE mining_arena_rejections ADD COLUMN job_id INTEGER;
CREATE INDEX IF NOT EXISTS idx_mining_arena_rejections_arena_job
    ON mining_arena_rejections(arena_id, job_id)
    WHERE job_id IS NOT NULL;
