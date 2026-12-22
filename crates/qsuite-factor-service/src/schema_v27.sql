-- 改进 6：合成任务与因子集补充正交标签与归档标记
ALTER TABLE study_combine_runs ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE study_combine_runs ADD COLUMN archived_at TEXT;

ALTER TABLE study_factor_sets ADD COLUMN tags_json TEXT NOT NULL DEFAULT '[]';
ALTER TABLE study_factor_sets ADD COLUMN archived_at TEXT;

CREATE INDEX idx_study_combine_runs_study_archived
    ON study_combine_runs(study_id, archived_at, task_id DESC);
CREATE INDEX idx_study_factor_sets_study_archived
    ON study_factor_sets(study_id, archived_at, id DESC);
