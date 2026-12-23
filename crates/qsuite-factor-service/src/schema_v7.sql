ALTER TABLE factors ADD COLUMN source_model TEXT;

UPDATE factors
SET source_model = (
    SELECT r.model
    FROM mining_attempts a
    JOIN mining_runs r ON r.id = a.run_id
    WHERE a.factor_id = factors.id
    ORDER BY a.id ASC
    LIMIT 1
)
WHERE source = 'llm' AND source_model IS NULL;
