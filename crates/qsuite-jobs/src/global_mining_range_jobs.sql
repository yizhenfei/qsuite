-- Migration v19: global_mining_range_jobs (disable_foreign_keys: true)
-- The jobs table rebuild, tasks.study_id cleanup, and accepted_attempt_fitness view execute in apply_jobs_v19(tx).
DROP VIEW IF EXISTS accepted_attempt_fitness;
