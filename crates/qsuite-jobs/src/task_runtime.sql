CREATE TRIGGER IF NOT EXISTS task_display_event AFTER UPDATE OF stage,wait_reason ON tasks
WHEN NEW.stage IS NOT OLD.stage OR NEW.wait_reason IS NOT OLD.wait_reason BEGIN
INSERT INTO task_events(task_id,run_epoch,event_kind,stage,wait_reason,created_at)
VALUES(NEW.task_id,NEW.run_epoch,CASE WHEN NEW.stage IS NOT OLD.stage THEN 'stage' ELSE 'wait' END,NEW.stage,NEW.wait_reason,NEW.updated_at);
END;
CREATE TABLE IF NOT EXISTS task_retries(
    source_task_id INTEGER NOT NULL REFERENCES tasks(task_id),
    op_id TEXT NOT NULL,
    task_id INTEGER UNIQUE NOT NULL REFERENCES tasks(task_id),
    PRIMARY KEY(source_task_id,op_id)
);
CREATE TABLE IF NOT EXISTS mining_requests(
    task_id INTEGER NOT NULL REFERENCES tasks(task_id),
    run_id INTEGER NOT NULL,
    round_no INTEGER NOT NULL,
    digest TEXT NOT NULL,
    response_json TEXT,
    reconcile_status TEXT NOT NULL DEFAULT 'pending' CHECK (reconcile_status IN ('pending','confirmed','discarded')),
    updated_at TEXT NOT NULL DEFAULT '',
    PRIMARY KEY(task_id,run_id,round_no)
);
CREATE TRIGGER IF NOT EXISTS task_status_event AFTER UPDATE OF status ON tasks
WHEN NEW.status<>OLD.status BEGIN
    UPDATE tasks SET wait_reason=NULL,wait_started_at=NULL WHERE task_id=NEW.task_id AND wait_reason IS NOT NULL;
    INSERT INTO task_events(task_id,run_epoch,event_kind,from_status,to_status,stage,created_at)
    VALUES(NEW.task_id,NEW.run_epoch,'status',OLD.status,NEW.status,NEW.stage,NEW.updated_at);
    INSERT INTO task_stats(task_id,last_run_epoch,is_finalized,updated_at)
    VALUES(NEW.task_id,NEW.run_epoch,NEW.status IN ('failed','completed','cancelled'),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET last_run_epoch=excluded.last_run_epoch,
        is_finalized=excluded.is_finalized, updated_at=excluded.updated_at;
END;
CREATE TRIGGER IF NOT EXISTS task_pause_curation AFTER UPDATE OF status ON tasks
WHEN NEW.kind='curation' AND NEW.status='paused' BEGIN
    UPDATE background_tasks SET status='paused',stage='已暂停',updated_at=NEW.updated_at WHERE task_id=NEW.task_id;
END;
CREATE TRIGGER IF NOT EXISTS task_cancel_curation AFTER UPDATE OF status ON tasks
WHEN NEW.kind='curation' AND NEW.status='cancelled' BEGIN
    UPDATE factor_curation_runs SET status='failed',error_message='cancelled',finished_at=NEW.updated_at
    WHERE id=(SELECT json_extract(checkpoint_json,'$.wave.run_id') FROM background_tasks WHERE task_id=NEW.task_id)
        AND status='running';
END;
CREATE TRIGGER IF NOT EXISTS task_cancel_seed AFTER UPDATE OF status ON tasks
WHEN NEW.kind='seed' AND NEW.status='cancelled' BEGIN
    UPDATE study_seed_runs SET phase='cancelled' WHERE task_id=NEW.task_id;
    UPDATE factor_curation_runs SET status='failed',error_message='seed interrupted',finished_at=NEW.updated_at
    WHERE seed_run_id=NEW.task_id AND status='running';
END;
CREATE TRIGGER IF NOT EXISTS mining_stats AFTER INSERT ON mining_round_metrics BEGIN
    UPDATE task_stats SET llm_input_tokens=llm_input_tokens+NEW.input_cache_hit_tokens+NEW.input_cache_miss_tokens,
        llm_output_tokens=llm_output_tokens+NEW.output_tokens,updated_at=NEW.recorded_at WHERE task_id=NEW.job_id;
END;
CREATE TRIGGER IF NOT EXISTS checkpoint_background_tasks AFTER UPDATE OF checkpoint_json ON background_tasks
WHEN NEW.status IN ('running','paused','queued','completed') AND (NEW.checkpoint_json IS NOT OLD.checkpoint_json)
BEGIN
    INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
    VALUES(NEW.task_id,1,1,NEW.checkpoint_json,NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET commit_seq=commit_seq+1,cursor_json=excluded.cursor_json,updated_at=excluded.updated_at;
END;
CREATE TRIGGER IF NOT EXISTS checkpoint_jobs AFTER UPDATE OF current_run_id,total_rounds,waves_completed ON jobs
WHEN NEW.status IN ('running','paused','queued','completed') AND (NEW.current_run_id IS NOT OLD.current_run_id OR NEW.total_rounds IS NOT OLD.total_rounds OR NEW.waves_completed IS NOT OLD.waves_completed)
BEGIN
    INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
    VALUES(NEW.task_id,1,1,json_object('run',NEW.current_run_id,'rounds',NEW.total_rounds,'waves',NEW.waves_completed),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET commit_seq=commit_seq+1,cursor_json=excluded.cursor_json,updated_at=excluded.updated_at;
    UPDATE tasks SET progress_done=NEW.total_rounds,progress_unit='轮' WHERE task_id=NEW.task_id;
    UPDATE task_stats SET llm_cost_usd=NEW.total_cost WHERE task_id=NEW.task_id AND NEW.currency='USD';
END;
CREATE TRIGGER IF NOT EXISTS checkpoint_study_seed_runs AFTER UPDATE OF phase,evaluated_count,candidates_total ON study_seed_runs
WHEN NEW.status IN ('running','paused','queued','completed') AND (NEW.phase IS NOT OLD.phase OR NEW.evaluated_count IS NOT OLD.evaluated_count OR NEW.candidates_total IS NOT OLD.candidates_total)
BEGIN
    INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
    VALUES(NEW.task_id,1,1,json_object('segment',NEW.segment_seq,'phase',NEW.phase,'evaluated',NEW.evaluated_count,'total',NEW.candidates_total),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET commit_seq=commit_seq+1,cursor_json=excluded.cursor_json,updated_at=excluded.updated_at;
END;
CREATE TRIGGER IF NOT EXISTS checkpoint_gru_mining_runs AFTER UPDATE OF trials_completed,trials_total ON gru_mining_runs
WHEN NEW.trials_completed IS NOT OLD.trials_completed OR NEW.trials_total IS NOT OLD.trials_total
BEGIN
    INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
    VALUES(NEW.task_id,1,1,json_object('segment',NEW.segment_seq,'config_hash',NEW.config_hash,'trials_total',NEW.trials_total),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET commit_seq=commit_seq+1,cursor_json=excluded.cursor_json,updated_at=excluded.updated_at;
END;
CREATE TRIGGER IF NOT EXISTS checkpoint_study_combine_runs AFTER UPDATE OF done_folds,total_folds ON study_combine_runs
WHEN NEW.status IN ('running','paused','queued','completed') AND (NEW.done_folds IS NOT OLD.done_folds OR NEW.total_folds IS NOT OLD.total_folds)
BEGIN
    INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
    VALUES(NEW.task_id,1,1,json_object('segment',NEW.segment_seq,'inputs',NEW.input_factor_ids_json,'config',NEW.combine_config_json),NEW.updated_at)
    ON CONFLICT(task_id) DO UPDATE SET commit_seq=commit_seq+1,cursor_json=excluded.cursor_json,updated_at=excluded.updated_at;
END;
