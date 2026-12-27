-- Migration v39: mining_arena_ic_horizon_and_rank_ic_gates
ALTER TABLE mining_arenas ADD COLUMN ic_horizon INTEGER NOT NULL DEFAULT 1 CHECK (ic_horizon IN (1, 5));
ALTER TABLE mining_arenas ADD COLUMN min_rank_ic REAL;
ALTER TABLE mining_arenas ADD COLUMN min_rank_ic_ann_ir REAL;
ALTER TABLE mining_arena_rejections ADD COLUMN ic_horizon INTEGER CHECK (ic_horizon IS NULL OR ic_horizon IN (1, 5));
