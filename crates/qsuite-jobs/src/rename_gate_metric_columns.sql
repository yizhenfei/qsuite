ALTER TABLE mining_round_metrics RENAME COLUMN gate1_failed TO quality_failed;
ALTER TABLE mining_round_metrics RENAME COLUMN gate2_dup TO too_correlated;
