CREATE TABLE IF NOT EXISTS factor_fingerprints (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    factor_id          INTEGER NOT NULL REFERENCES factors(id),
    fp_config_hash     TEXT NOT NULL,
    data_latest_date   TEXT NOT NULL,
    start_date         TEXT NOT NULL,
    end_date           TEXT NOT NULL,
    universe           TEXT NOT NULL,
    neutralize         TEXT NOT NULL,
    sample_days        INTEGER NOT NULL,
    security_count     INTEGER NOT NULL,
    coverage_ratio     REAL NOT NULL,
    fingerprint_blob   BLOB NOT NULL,
    created_at         TEXT NOT NULL,
    UNIQUE (factor_id, fp_config_hash)
);

CREATE INDEX IF NOT EXISTS idx_factor_fingerprints_cfg ON factor_fingerprints(fp_config_hash);
