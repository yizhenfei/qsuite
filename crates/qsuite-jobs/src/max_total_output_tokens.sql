ALTER TABLE jobs ADD COLUMN max_total_output_tokens INTEGER;
ALTER TABLE jobs ADD COLUMN total_output_tokens INTEGER NOT NULL DEFAULT 0;

UPDATE jobs
SET total_output_tokens = COALESCE((
    SELECT SUM(output_tokens)
    FROM mining_round_metrics
    WHERE job_id = jobs.id
), 0);
