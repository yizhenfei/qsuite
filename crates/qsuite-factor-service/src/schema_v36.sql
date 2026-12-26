-- Migration v36: mining_arena_admission_gates
ALTER TABLE mining_arenas ADD COLUMN max_two_sided_turnover REAL;
ALTER TABLE mining_arenas ADD COLUMN min_margin_bps REAL;
ALTER TABLE mining_arenas ADD COLUMN min_rank_autocorr_1d REAL;
