ALTER TABLE mining_arenas ADD COLUMN min_corr_vol REAL CHECK (min_corr_vol BETWEEN -1.0 AND 1.0);
ALTER TABLE mining_arenas ADD COLUMN min_corr_size REAL CHECK (min_corr_size BETWEEN -1.0 AND 1.0);
ALTER TABLE mining_arenas ADD COLUMN max_corr_vol REAL CHECK (max_corr_vol BETWEEN -1.0 AND 1.0);
ALTER TABLE mining_arenas ADD COLUMN max_abs_corr_vol REAL CHECK (max_abs_corr_vol BETWEEN 0.0 AND 1.0);
ALTER TABLE mining_arenas ADD COLUMN max_corr_size REAL CHECK (max_corr_size BETWEEN -1.0 AND 1.0);
ALTER TABLE mining_arenas ADD COLUMN max_abs_corr_size REAL CHECK (max_abs_corr_size BETWEEN 0.0 AND 1.0);
