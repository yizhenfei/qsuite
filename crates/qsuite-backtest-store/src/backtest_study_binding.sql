ALTER TABLE backtest_runs ADD COLUMN study_id INTEGER;
ALTER TABLE backtest_runs ADD COLUMN segment_seq INTEGER;
CREATE INDEX idx_backtest_runs_study ON backtest_runs(study_id, segment_seq, id DESC);
