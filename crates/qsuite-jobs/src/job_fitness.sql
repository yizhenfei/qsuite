ALTER TABLE jobs ADD COLUMN total_fitness REAL DEFAULT 0;

CREATE VIEW accepted_attempt_fitness AS
SELECT a.run_id, a.round_no, r.study_id, e.fitness
FROM mining_attempts a
JOIN mining_runs r ON r.id = a.run_id
JOIN study_phases p ON p.study_id = r.study_id AND p.phase_kind = 'factor_mining'
JOIN study_segment_evals s ON s.study_id = r.study_id AND s.factor_id = a.factor_id
    AND s.segment_seq = p.segment_seq
JOIN factor_evals e ON e.id = s.eval_id
WHERE a.outcome = 'accepted';

UPDATE jobs SET total_fitness = (
    SELECT CASE WHEN COUNT(f.fitness) = jobs.total_accepted THEN SUM(f.fitness) END
    FROM mining_round_metrics m
    JOIN accepted_attempt_fitness f ON f.run_id = m.run_id AND f.round_no = m.round_no
    WHERE m.job_id = jobs.id AND m.accepted > 0 AND f.study_id = jobs.study_id
) WHERE total_accepted > 0;
