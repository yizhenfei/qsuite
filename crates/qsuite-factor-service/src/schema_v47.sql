-- Keep rowid for FIFO eviction. STRICT ANY preserves the sign bit of bound -0.0.
CREATE TABLE rolling_rank_corr_cache (
    pair_key       BLOB PRIMARY KEY CHECK (length(pair_key) = 32),
    mean_rank_corr ANY,
    overlap_days   INTEGER NOT NULL,
    CHECK (
        (overlap_days = 0 AND mean_rank_corr IS NULL) OR
        (overlap_days > 0 AND typeof(mean_rank_corr) = 'real' AND mean_rank_corr BETWEEN -1 AND 1)
    )
) STRICT;
