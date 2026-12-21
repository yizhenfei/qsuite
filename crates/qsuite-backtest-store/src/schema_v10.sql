-- 1. 回测任务表记录上游定版来源回测 ID（常规自由回测为 NULL，样本外零调优重放非空）
ALTER TABLE backtest_tasks
    ADD COLUMN source_run_id INTEGER REFERENCES backtest_runs(id);

CREATE INDEX idx_backtest_tasks_source_run
    ON backtest_tasks(study_id, segment_seq, source_run_id)
    WHERE source_run_id IS NOT NULL;

-- 2. 回测运行归档表持久化上游定版来源回测 ID，支撑 O(1) 配对连接与防重复重放
ALTER TABLE backtest_runs
    ADD COLUMN source_run_id INTEGER REFERENCES backtest_runs(id);

CREATE UNIQUE INDEX idx_backtest_runs_unique_source
    ON backtest_runs(study_id, segment_seq, source_run_id)
    WHERE source_run_id IS NOT NULL;
