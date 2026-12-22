-- Migration v11: materialize phase_group_id on backtest_tasks for O(log N) group report/compare lookup
ALTER TABLE backtest_tasks
    ADD COLUMN phase_group_id TEXT;

UPDATE backtest_tasks
   SET phase_group_id = json_extract(request_json, '$.phase.group_id')
 WHERE json_extract(request_json, '$.phase.group_id') IS NOT NULL;

CREATE INDEX idx_backtest_tasks_study_phase_group
    ON backtest_tasks(study_id, phase_group_id, task_id ASC)
    WHERE phase_group_id IS NOT NULL;
