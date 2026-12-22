-- 改进 6：实验资产元数据、归档与 phase-sweep 分组字段物化（保留 v10 source_run_id 不变）
ALTER TABLE backtest_runs ADD COLUMN phase_group_id TEXT;
ALTER TABLE backtest_runs ADD COLUMN phase_offset INTEGER;
ALTER TABLE backtest_runs ADD COLUMN phase_count INTEGER;
ALTER TABLE backtest_runs ADD COLUMN group_name TEXT;
ALTER TABLE backtest_runs ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE backtest_runs ADD COLUMN note TEXT;
ALTER TABLE backtest_runs ADD COLUMN archived_at TEXT;

-- 从历史 backtest_tasks.request_json 无损回填 phase-sweep 分组信息
UPDATE backtest_runs
SET
    phase_group_id = (
        SELECT json_extract(bt.request_json, '$.phase.group_id')
        FROM backtest_tasks bt
        WHERE bt.run_id = backtest_runs.id
          AND json_valid(bt.request_json)
          AND json_extract(bt.request_json, '$.phase.group_id') IS NOT NULL
        ORDER BY bt.task_id DESC LIMIT 1
    ),
    phase_offset = (
        SELECT CAST(json_extract(bt.request_json, '$.phase.offset') AS INTEGER)
        FROM backtest_tasks bt
        WHERE bt.run_id = backtest_runs.id
          AND json_valid(bt.request_json)
          AND json_extract(bt.request_json, '$.phase.offset') IS NOT NULL
        ORDER BY bt.task_id DESC LIMIT 1
    ),
    phase_count = (
        SELECT CAST(json_extract(bt.request_json, '$.phase.count') AS INTEGER)
        FROM backtest_tasks bt
        WHERE bt.run_id = backtest_runs.id
          AND json_valid(bt.request_json)
          AND json_extract(bt.request_json, '$.phase.count') IS NOT NULL
        ORDER BY bt.task_id DESC LIMIT 1
    )
WHERE EXISTS (
    SELECT 1 FROM backtest_tasks bt
    WHERE bt.run_id = backtest_runs.id
      AND json_valid(bt.request_json)
      AND json_extract(bt.request_json, '$.phase.group_id') IS NOT NULL
);

-- 从历史 `<base>-p00` 命名反推 group_name
UPDATE backtest_runs
SET group_name = substr(name, 1, length(name) - 4)
WHERE phase_group_id IS NOT NULL
  AND name IS NOT NULL
  AND length(name) > 4
  AND name LIKE '%-p__'
  AND substr(name, length(name) - 1, 2) GLOB '[0-9][0-9]';

CREATE INDEX idx_backtest_runs_study_group
    ON backtest_runs(study_id, phase_group_id, phase_offset)
    WHERE phase_group_id IS NOT NULL;
CREATE INDEX idx_backtest_runs_study_archived
    ON backtest_runs(study_id, segment_seq, archived_at, id DESC);
CREATE INDEX idx_backtest_runs_study_group_name
    ON backtest_runs(study_id, group_name)
    WHERE group_name IS NOT NULL;
