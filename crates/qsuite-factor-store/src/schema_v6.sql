CREATE TABLE mining_attempts_v6 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id INTEGER NOT NULL REFERENCES mining_runs(id),
    round_no INTEGER NOT NULL, candidate_index INTEGER NOT NULL,
    factor_id INTEGER REFERENCES factors(id), expr_hash TEXT, hypothesis TEXT,
    raw_expr_toml TEXT NOT NULL, repair_count INTEGER NOT NULL DEFAULT 0,
    outcome TEXT NOT NULL CHECK (outcome IN ('accepted', 'quality_failed', 'too_correlated',
        'hash_dup', 'parse_error', 'type_error', 'complexity_exceeded')),
    diagnostic_json TEXT NOT NULL, created_at TEXT NOT NULL
);

INSERT INTO mining_attempts_v6 (
    id, run_id, round_no, candidate_index, factor_id, expr_hash, hypothesis,
    raw_expr_toml, repair_count, outcome, diagnostic_json, created_at
)
SELECT id, run_id, round_no, candidate_index, factor_id, expr_hash, hypothesis,
       raw_expr_toml, repair_count,
       CASE outcome
           WHEN 'gate1_failed' THEN 'quality_failed'
           WHEN 'gate2_dup' THEN 'too_correlated'
           ELSE outcome
       END,
       diagnostic_json, created_at
FROM mining_attempts;

UPDATE sqlite_sequence
SET seq = max(seq, (SELECT seq FROM sqlite_sequence WHERE name = 'mining_attempts'))
WHERE name = 'mining_attempts_v6'
  AND EXISTS (SELECT 1 FROM sqlite_sequence WHERE name = 'mining_attempts');

DROP TABLE mining_attempts;
ALTER TABLE mining_attempts_v6 RENAME TO mining_attempts;
CREATE INDEX idx_mining_attempts_run ON mining_attempts(run_id, round_no);
