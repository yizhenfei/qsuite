mod common;
use common::*;
use qsuite_factor_store::{FactorStore, MiningRunStatus};
use serde_json::json;
use std::time::Duration;
use tokio::{
    process::Command,
    time::{Instant, sleep, timeout},
};

async fn launch(server: &Server) -> Worker {
    let mut command = Command::new(env!("CARGO_BIN_EXE_qworker"));
    command.arg("--config").arg(&server.path);
    Worker::launch(command).await
}

#[tokio::test]
async fn combine_and_holdout_ipc_report_progress_interruptions_and_errors() {
    use qsuite_factor_store::*;
    let server = Server::new(0).await;
    let store = FactorStore::new(server.dir.path().join("home/db/qsuite.db"));
    let study = store
        .create_study(CreateStudyInput {
            name: "combine",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            set_default: true,
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-17".into()),
                },
                StudySegmentInput {
                    name: "test".into(),
                    start_date: "2024-01-18".into(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorMining,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
        })
        .unwrap();
    for name in ["open", "volume"] {
        store
            .create_factor(CreateFactorInput {
                name: Some(name),
                description: None,
                expr_toml: &format!("[steps]\noutput = '{name}'"),
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            })
            .unwrap();
    }
    qsuite_storage::sqlite::open_read_write(store.path(), &Default::default())
        .unwrap()
        .execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
    let mut worker = launch(&server).await;
    let combine =
        |task_id, run_id| json!({"cmd":"run_study_combine","task_id":task_id,"run_id":run_id});
    let evaluate = |task_id| json!({"cmd":"run_study_segment_lgbm_eval","task_id":task_id,"study_id":study.id,"segment_seq":2});
    worker.send(combine(1, 999)).await;
    let missing = worker.event().await;
    assert_eq!(missing["exit_code"], 1);
    assert_eq!(missing["error_kind"], "not_found");
    worker.send(evaluate(2)).await;
    let locked = worker.event().await;
    assert_eq!(locked["exit_code"], 1);
    assert!(locked["error"].is_string());
    let mut input = CreateStudyCombineRunInput::default();
    let short = store.create_study_combine_run(None, &input).unwrap();
    worker.send(combine(3, short.id)).await;
    let failure = worker.event().await;
    assert_eq!(failure["error_kind"], "invalid", "{failure}");
    assert!(
        failure["error"]
            .as_str()
            .unwrap()
            .contains("insufficient history")
    );
    store.cancel_study_combine_run(None, short.id).unwrap();
    worker.send(combine(4, short.id)).await;
    let cancelled = worker.event().await;
    assert_eq!(cancelled["stop_reason"], "cancelled");
    assert_eq!(cancelled["interrupted"], true);

    input.combine_config.train_window = 4;
    input.combine_config.valid_window = 0;
    input.combine_config.retrain_every = 3;
    input.combine_config.label_horizon = 1;
    input.combine_config.lgbm.num_boost_round = 3;
    let run = store.create_study_combine_run(None, &input).unwrap();
    worker.send(combine(5, run.id)).await;
    let completed = worker.event().await;
    assert_eq!(completed["event"], "study_combine_completed", "{completed}");
    assert_eq!(completed["task_id"], 5);
    assert_eq!(completed["run"]["id"], run.id);
    assert_eq!(completed["run"]["status"], "completed");
    let finished = worker.event().await;
    assert_eq!(finished["exit_code"], 0);
    assert_eq!(finished["interrupted"], false);
    let name = completed["run"]["result_factor_name"].as_str().unwrap();
    store
        .update_factor_status(UpdateStatusInput {
            target: name,
            new_status: FactorStatus::Accepted,
            status_note: None,
            name: None,
            description: None,
        })
        .unwrap();
    store.advance_study("combine").unwrap();
    for (task, count) in [(6, 1), (7, 0)] {
        worker.send(evaluate(task)).await;
        let progress = worker.event().await;
        assert_eq!(progress["event"], "task_progress", "{progress}");
        assert_eq!(progress["task_id"], task);
        assert_eq!(progress["progress"]["evaluated_count"], count);
        assert_eq!(worker.event().await["exit_code"], 0);
    }
    assert_eq!(
        store.get_factor_detail(name).unwrap().segment_evals.len(),
        2
    );
    worker.send(json!({"cmd":"drain","grace_secs":1})).await;
    worker.exit().await;
}

#[tokio::test]
async fn scheduler_runs_curation_and_seed_without_llm() {
    use qsuite_factor_store::{CurationRunMode, CurationRunStatus, StudySeedOptions};
    use qsuite_jobs::{JobManager, JobsConfig, JobsError};
    let server = Server::new(0).await;
    let mut cfg =
        JobsConfig::new(qsuite_storage::config::resolve(Some(server.path.clone())).unwrap());
    cfg.qworker_bin = env!("CARGO_BIN_EXE_qworker").into();
    let store = FactorStore::new(cfg.layout.db_path());
    let study = seed_study(&store, "baseline");
    let stale = store
        .start_curation_run(CurationRunMode::Incremental)
        .unwrap();
    let manager = JobManager::new(cfg).unwrap();
    assert_eq!(
        store.get_curation_run(stale.id).unwrap().status,
        CurationRunStatus::Failed
    );
    let (tx, rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    tokio::task::yield_now().await;
    timeout(Duration::from_secs(30), async {
        let run = manager
            .trigger_curation(CurationRunMode::Incremental, true)
            .await
            .unwrap();
        assert_eq!(run.status, CurationRunStatus::Completed);
        assert_eq!(
            store.get_curation_run(run.id).unwrap().status,
            CurationRunStatus::Completed
        );
        assert!(matches!(
            manager
                .start_study_seed(
                    study.name.clone(),
                    StudySeedOptions {
                        max_abs_rank_corr: 2.0,
                        ..Default::default()
                    },
                    true
                )
                .await,
            Err(JobsError::Invalid(_))
        ));
        let report = manager
            .start_study_seed(study.name, Default::default(), true)
            .await
            .unwrap();
        assert_eq!(report.report.unwrap().study_id, study.id);
    })
    .await
    .unwrap();
    tx.send(true).unwrap();
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn concurrent_waves_reuse_blocks_and_cancel_only_the_waiting_request() {
    let server = Server::new(0).await;
    let mut worker = launch(&server).await;
    let pid = worker.child.id();
    let mut invalid = server.wave(9);
    invalid["api_key"] = json!("");
    worker.send(invalid).await;
    assert_eq!(worker.event().await["exit_code"], 1);
    let store = FactorStore::new(server.dir.path().join("home/db/qsuite.db"));
    assert!(!store.path().exists());
    seed_study(&store, "default");
    worker.send(server.wave(1)).await;
    let first = worker.event().await;
    assert_eq!(first["progress"]["model"], "override-model");
    let run = first["progress"]["run_id"].as_i64().unwrap();
    let (socket, body) = server.request().await;
    assert_eq!(body["model"], "override-model");
    assert_eq!(body["reasoning_effort"], "medium");
    assert!(body.get("temperature").is_none() && body.get("response_format").is_none());
    respond(socket, &["to_raw_number(volume)", "-to_raw_number(volume)"]).await;
    let event = worker.event().await;
    let progress = &event["progress"];
    assert_eq!(progress["event"], "round_completed", "{event}");
    assert_eq!(progress["input_cache_hit_tokens"], 30);
    assert_eq!(progress["input_cache_miss_tokens"], 25);
    assert_eq!(progress["output_tokens"], 10);
    assert_eq!(progress["timing"]["eval_breakdown"]["workers"], 2);
    let engine = &progress["timing"]["data_engine"];
    assert!(engine["field_cache_mb"].is_u64());
    assert!(engine["field_cache_blocks"].as_u64().unwrap() > 0);
    assert_eq!(progress["accepted"], 1);
    assert_eq!(progress["quality_failed"], 1);
    assert_eq!(progress["too_correlated"], 0);
    let (_slow, _) = server.request().await;
    worker.send(server.wave(2)).await;
    assert_eq!(worker.event().await["task_id"], 2);
    let (socket, body) = server.request().await;
    let prompts = body["messages"].to_string();
    for forbidden in [
        "mock-toml-key",
        "000300.SH",
        "2024-01-05",
        "沪深300",
        "涨跌停",
        "limit_up",
        "is_st",
    ] {
        assert!(!prompts.contains(forbidden));
    }
    let opening = body["messages"][1]["content"].as_str().unwrap();
    let coverage = opening
        .split_once("Library coverage stats")
        .unwrap()
        .1
        .split_once(":\n")
        .unwrap()
        .1;
    let coverage: serde_json::Value = serde_json::Deserializer::from_str(coverage)
        .into_iter()
        .next()
        .unwrap()
        .unwrap();
    assert_eq!(coverage["accepted_count"], 1);
    assert_eq!(coverage["field_usage"]["volume"], 1);
    respond(
        socket,
        &[
            "ts_mean(to_raw_number(volume), 2)",
            "abs(to_raw_number(volume))",
        ],
    )
    .await;
    let event = worker.event().await;
    assert_eq!(event["task_id"], 2);
    let timing = &event["progress"]["timing"];
    assert!(
        timing["data_engine"]["fields_reused"].as_u64().unwrap() > 0,
        "{event}"
    );
    let dedup = &timing["dedup_breakdown"];
    assert!(dedup["panel_cache_hits"].as_u64().unwrap() > 0, "{event}");
    assert_eq!(dedup["panels_recomputed"], 0);
    let eval = &timing["eval_breakdown"];
    assert_eq!(eval["workers"], 2);
    assert!(eval["worker_busy_sum_ms"].is_u64() && eval["tail_idle_ms"].is_u64());
    let (sibling, _) = server.request().await;
    let start = Instant::now();
    worker.send(json!({"cmd":"cancel_task","task_id":1})).await;
    let cancelled = worker.event().await;
    assert!(start.elapsed() <= Duration::from_millis(500));
    assert_eq!(cancelled["task_id"], 1);
    assert_eq!(cancelled["exit_code"], 0);
    assert_eq!(cancelled["interrupted"], true);
    assert_eq!(cancelled["stop_reason"], "stop_requested");
    let record = store.get_mining_run(run).unwrap();
    assert_eq!(record.status, MiningRunStatus::Stopped);
    assert!(!record.config_toml.contains("mock-toml-key"));
    respond(sibling, &[]).await;
    assert_eq!(worker.event().await["progress"]["round_no"], 2);
    let done = worker.event().await;
    assert_eq!(done["task_id"], 2);
    assert_eq!(done["exit_code"], 0);
    assert_eq!(done["interrupted"], false);
    assert_eq!(worker.child.id(), pid);
    drop(worker.child.stdin.take());
    worker.exit().await;
}

#[tokio::test]
async fn drain_commits_the_current_round_and_idle_worker_exits() {
    let server = Server::new(1).await;
    seed_study(
        &FactorStore::new(server.dir.path().join("home/db/qsuite.db")),
        "default",
    );
    let mut worker = launch(&server).await;
    worker.send(server.wave(1)).await;
    let run = worker.event().await["progress"]["run_id"].as_i64().unwrap();
    let (socket, _) = server.request().await;
    worker.send(json!({"cmd":"drain","grace_secs":5})).await;
    sleep(Duration::from_millis(50)).await;
    respond(socket, &["to_raw_number(volume)"]).await;
    assert_eq!(worker.event().await["progress"]["round_no"], 1);
    let finished = worker.event().await;
    assert_eq!(finished["stop_reason"], "drain_requested");
    assert_eq!(finished["exit_code"], 0);
    assert_eq!(finished["interrupted"], true);
    worker.exit().await;
    let store = FactorStore::new(server.dir.path().join("home/db/qsuite.db"));
    let run = store.get_mining_run(run).unwrap();
    assert_eq!(run.status, MiningRunStatus::Stopped);
    assert_eq!(run.rounds_completed, 1);
    let mut idle = launch(&server).await;
    let start = Instant::now();
    let _keep_open = idle.child.stdin.take();
    idle.exit().await;
    assert!(start.elapsed() >= Duration::from_millis(850));
}

#[cfg(unix)]
#[tokio::test]
async fn scheduler_recovers_both_runs_after_sigkill_then_respawns_after_idle() {
    use qsuite_jobs::{CostPolicy, JobManager, JobStatus, JobsConfig, SubmitMiningJobRequest};
    use rust_decimal::Decimal;
    let server = Server::new(1).await;
    seed_study(
        &FactorStore::new(server.dir.path().join("home/db/qsuite.db")),
        "default",
    );
    let mut cfg =
        JobsConfig::new(qsuite_storage::config::resolve(Some(server.path.clone())).unwrap());
    cfg.qworker_bin = env!("CARGO_BIN_EXE_qworker").into();
    cfg.retry_backoff_secs = vec![0];
    cfg.max_concurrent_jobs = 2;
    let manager = JobManager::new(cfg).unwrap();
    let mut provider = manager.store().get_provider("deepseek").unwrap().input;
    provider.endpoint = server.endpoint.clone();
    manager
        .store()
        .update_provider("deepseek", &provider)
        .unwrap();
    let submit = |limit| {
        manager
            .submit_mining_job(SubmitMiningJobRequest {
                study_id: None,
                title: None,
                model_id: 1,
                config_toml: Some(
                    CONFIG
                        .replace("[eval]", "[eval]\nend_date = ''")
                        .replace("max_rounds = 2", "max_rounds = 1")
                        .replace("reasoning_effort = \"medium\"", ""),
                ),
                config_path: None,
                extra_prompt: None,
                cost_policy: CostPolicy {
                    max_cost_per_factor: Some(Decimal::ONE),
                    window_secs: 3600,
                    max_total_cost: limit,
                    max_total_output_tokens: None,
                },
            })
            .unwrap()
            .id
    };
    let ids = [submit(Some(Decimal::ONE)), submit(Some(Decimal::ONE))];
    let (tx, rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    let wait = |id, completed: bool, old: Option<u32>| {
        let manager = manager.clone();
        async move {
            timeout(Duration::from_secs(10), async {
                loop {
                    let job = manager.store().get_job(id).unwrap();
                    assert_ne!(job.status, JobStatus::Failed, "{:?}", job.error_message);
                    if (completed && job.status == JobStatus::Completed)
                        || (!completed
                            && job.current_run_id.is_some()
                            && job.current_pid.is_some()
                            && job.current_pid != old)
                    {
                        return job;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap()
        }
    };
    let _requests = [server.request().await, server.request().await];
    let first = wait(ids[0], false, None).await;
    let second = wait(ids[1], false, None).await;
    let pid = first.current_pid.unwrap();
    assert_eq!(second.current_pid, Some(pid));
    assert!(
        Command::new("/bin/kill")
            .args(["-KILL", &pid.to_string()])
            .status()
            .await
            .unwrap()
            .success()
    );
    let requests = [server.request().await, server.request().await];
    let new_pid = wait(ids[0], false, Some(pid)).await.current_pid.unwrap();
    for job in [&first, &second] {
        let resumed = wait(job.id, false, Some(pid)).await;
        assert_eq!(resumed.current_pid, Some(new_pid));
        assert_eq!(resumed.current_run_id, job.current_run_id);
        assert_eq!(resumed.consecutive_failures, 1);
    }
    for (socket, _) in requests {
        respond(socket, &["to_raw_number(volume)"]).await;
    }
    for id in ids {
        let complete = wait(id, true, None).await;
        assert_eq!(complete.current_pid, None);
        assert_eq!(complete.total_rounds, 1);
        assert_eq!(complete.stop_reason.as_deref(), Some("total_cost_exceeded"));
    }
    sleep(Duration::from_millis(1400)).await;
    let cancelled = submit(None);
    let (_blocked, _) = server.request().await;
    let running = wait(cancelled, false, None).await;
    let id = submit(None);
    let (socket, _) = server.request().await;
    let fresh = wait(id, false, None).await;
    assert_ne!(fresh.current_pid, Some(new_pid));
    assert_eq!(fresh.consecutive_failures, 0);
    assert_eq!(fresh.current_pid, running.current_pid);
    manager.cancel_job(cancelled).unwrap();
    timeout(Duration::from_secs(2), async {
        loop {
            let stopped = manager.store().get_job(cancelled).unwrap();
            if stopped.status == JobStatus::Cancelled {
                assert_eq!(stopped.current_pid, None);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        manager.store().get_job(id).unwrap().current_pid,
        fresh.current_pid
    );
    tx.send_replace(true);
    sleep(Duration::from_millis(50)).await;
    respond(socket, &[]).await;
    timeout(Duration::from_secs(5), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let job = manager.store().get_job(id).unwrap();
    assert_eq!(job.current_pid, None);
    assert_eq!(job.total_rounds, 1);
    assert_eq!(job.status, JobStatus::Running);
    assert_eq!(job.current_run_id, fresh.current_run_id);
    assert_eq!(job.waves_completed, 0);
    let store = FactorStore::new(manager.layout().db_path());
    assert_eq!(
        store
            .get_mining_run(job.current_run_id.unwrap())
            .unwrap()
            .status,
        MiningRunStatus::Stopped
    );
    let log = manager.read_logs(id, 0, 64000).await.unwrap().content;
    assert!(log.contains("daemon shutting down"));
    assert!(!log.contains("mock-cli-key"));
}

#[cfg(unix)]
#[tokio::test]
async fn codex_wave_reports_cache_usage_and_stops_on_quota() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let server = Server::new(0).await;
    seed_study(
        &FactorStore::new(server.dir.path().join("home/db/qsuite.db")),
        "default",
    );
    let binary = server.dir.path().join("mock-codex");
    let state = server.dir.path().join("resumed");
    fs::write(&binary, format!(r#"#!/bin/sh
case "$1" in
features|delete) exit 0 ;;
esac
cat >/dev/null
if [ "$2" = resume ]; then
    if [ -e "{}" ]; then
        echo '{{"type":"turn.failed","error":{{"message":"429 usage limit"}}}}'
        exit 1
    fi
    touch "{}"
    echo '{{"type":"item.completed","item":{{"type":"agent_message","text":"{{\"candidates\":[]}}"}}}}'
    echo '{{"type":"turn.completed","usage":{{"input_tokens":125,"cached_input_tokens":80,"output_tokens":24}}}}'
    exit 0
fi
echo '{{"type":"thread.started","thread_id":"run"}}'
echo '{{"type":"item.completed","item":{{"type":"agent_message","text":"{{\"candidates\":[]}}"}}}}'
echo '{{"type":"turn.completed","usage":{{"input_tokens":55,"cached_input_tokens":30,"output_tokens":10}}}}'
"#, state.display(), state.display())).unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let mut wave = server.wave(1);
    wave["protocol"] = json!("codex_cli");
    wave["endpoint"] = json!(binary);
    wave["api_key"] = json!("");
    wave["supports_json_object"] = json!(true);
    wave["mine_config"] = json!(
        CONFIG
            .replace("api_key = \"mock-toml-key\"", "api_key_env = \"\"")
            .replace("max_rounds = 2", "max_rounds = 3")
    );
    let mut worker = launch(&server).await;
    worker.send(wave).await;
    assert_eq!(worker.event().await["progress"]["event"], "run_started");
    let event = worker.event().await;
    let progress = &event["progress"];
    assert_eq!(progress["event"], "round_completed", "{event}");
    assert_eq!(progress["input_cache_hit_tokens"], 30);
    assert_eq!(progress["input_cache_miss_tokens"], 25);
    assert_eq!(progress["output_tokens"], 10);
    let event2 = worker.event().await;
    let progress2 = &event2["progress"];
    assert_eq!(progress2["event"], "round_completed", "{event2}");
    assert_eq!(progress2["input_cache_hit_tokens"], 50);
    assert_eq!(progress2["input_cache_miss_tokens"], 20);
    assert_eq!(progress2["output_tokens"], 14);
    let done = worker.event().await;
    assert_eq!(done["exit_code"], 1, "{done}");
    drop(worker.child.stdin.take());
    worker.exit().await;
}
