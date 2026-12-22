ALTER TABLE factors ADD COLUMN canonical_hash TEXT;
CREATE INDEX idx_factors_canonical_hash ON factors(canonical_hash)
    WHERE canonical_hash IS NOT NULL;

ALTER TABLE mining_attempts ADD COLUMN canonical_hash TEXT;
CREATE INDEX idx_mining_attempts_canonical ON mining_attempts(run_id, canonical_hash)
    WHERE canonical_hash IS NOT NULL;
CREATE INDEX idx_mining_attempts_canon_global ON mining_attempts(canonical_hash)
    WHERE canonical_hash IS NOT NULL;
