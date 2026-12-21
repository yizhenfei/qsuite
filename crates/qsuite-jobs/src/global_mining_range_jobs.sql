-- Migration v19: global_mining_range_jobs (disable_foreign_keys: true)
-- The jobs table rebuild and tasks.study_id cleanup execute in apply_jobs_v19(tx).
DROP VIEW IF EXISTS accepted_attempt_fitness;
CREATE VIEW accepted_attempt_fitness AS
SELECT a.run_id, a.round_no, r.mining_range_id, e.fitness
FROM mining_attempts a
JOIN mining_runs r ON r.id = a.run_id
JOIN mining_range_factors rf ON rf.range_id = r.mining_range_id AND rf.factor_id = a.factor_id
JOIN factor_evals e ON e.id = rf.eval_id
WHERE a.outcome = 'accepted';
