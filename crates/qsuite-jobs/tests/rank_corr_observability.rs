#![cfg(unix)]
#[expect(
    dead_code,
    reason = "only a subset of shared test helpers is used by this integration test"
)]
mod common;
#[path = "common/worker.rs"]
mod worker;

use common::{Server, seed_study};
use qsuite_factor_service::{CreateFactorCmd, FactorDefinition, FactorService};
use qsuite_jobs::{JobManager, JobsConfig, SubmitFactorCorr};
use qsuite_storage::{config::WorkerServerConfig, tasks::TaskStatus};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    process::Command,
    time::{Duration, Instant},
};
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

async fn wait_background(
    m: &JobManager,
    id: i64,
    condition: impl Fn(&qsuite_jobs::TaskViewDto) -> bool,
) -> qsuite_jobs::TaskViewDto {
    timeout(Duration::from_secs(30), async {
        loop {
            let task = m.task_view(id).unwrap();
            assert_ne!(task.status, TaskStatus::Failed, "{task:?}");
            if condition(&task) {
                return task;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

fn create_expr_in_study(
    store: &FactorService,
    study_id: i64,
    name: &str,
    expr_toml: &str,
) -> qsuite_factor_service::FactorRecord {
    let study = store.resolve_study(Some(&study_id.to_string())).unwrap();
    let market = study.market.parse::<qsuite_core::MarketDomain>().unwrap();
    let checked = qsuite_factor::compile_expr(market, expr_toml).unwrap();
    let outcome = store
        .create_factor(CreateFactorCmd {
            market,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    let id = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    store
        .attach_factor_to_study(
            study_id,
            id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap()
}

async fn run_child_scenario() -> Value {
    let server = Server::with_stocks(0, 40).await;
    let layout = qsuite_storage::config::resolve(Some(server.path.clone())).unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.worker_server = Some(WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret_token_never_log".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 4,
        ..Default::default()
    });
    cfg.qworker_bin = worker::binary();
    cfg.worker.local_enabled = true;
    cfg.worker.compute_threads = Some(2);
    cfg.worker.idle_timeout_secs = 30;

    let manager = JobManager::new(cfg).unwrap();
    let store = manager.factor_service();
    seed_study(&store, "default");
    let study = store.resolve_study(Some("default")).unwrap();

    // Include valid, longer-warmup, and all-missing (NaN/None) factors.
    let f1 = create_expr_in_study(
        &store,
        study.id,
        "secret_corr_f1",
        "[steps]\noutput='close'",
    );
    let f2 = create_expr_in_study(
        &store,
        study.id,
        "secret_corr_f2",
        "[steps]\noutput='ts_ret(close, 3)'",
    );
    let f3 = create_expr_in_study(
        &store,
        study.id,
        "secret_corr_f3",
        "[steps]\noutput='volume'",
    );
    let f4 = create_expr_in_study(
        &store,
        study.id,
        "secret_corr_f4",
        "[steps]\noutput='ts_rank(close, 5)'",
    );
    let f5 = create_expr_in_study(
        &store,
        study.id,
        "secret_corr_f5_missing",
        "[steps]\noutput='ts_ret(close, 252)'",
    );

    let (stop, rx) = watch::channel(false);
    let sched_task = tokio::spawn({
        let m = manager.clone();
        async move { m.run_scheduler(rx).await }
    });
    timeout(Duration::from_secs(10), async {
        while manager.cluster_status().worker_server_addr.is_none() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // Evaluate f1..f4 first so exact_orthogonal has evaluated candidates and the
    // on-demand local qworker (2T) is already spawned and registered.
    for f in [&f1, &f2, &f3, &f4] {
        let eval = manager
            .submit_factor_eval(
                "default",
                qsuite_jobs::SubmitFactorEval {
                    factor: f.id.to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        wait_background(&manager, eval.task_id, |t| {
            t.status == TaskStatus::Completed
        })
        .await;
    }

    // Spawn a real second remote qworker (4T) alongside the local qworker (2T).
    let ws_addr = manager.cluster_status().worker_server_addr.unwrap();
    let remote_root = manager.layout().home_dir.join("remote-obs-4t");
    let remote_cfg = remote_root.with_extension("toml");
    qsuite_storage::fs::atomic_write_str(
        &remote_cfg,
        &format!(
            "[node]\nmaster='{ws_addr}'\nname='remote-obs-4t'\nauth_token='secret_token_never_log'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=4\nidle_timeout_secs=0\n",
            remote_root.display()
        ),
    )
    .unwrap();
    let mut remote_child = tokio::process::Command::new(worker::binary())
        .arg("--config")
        .arg(&remote_cfg)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            let st = manager.cluster_status();
            let has_local = st
                .workers
                .iter()
                .any(|w| w.hello.kind == qsuite_worker_proto::WorkerKind::Local);
            let has_remote = st.workers.iter().any(|w| w.hello.name == "remote-obs-4t");
            if has_local && has_remote {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();

    let started = Instant::now();
    // 1. Matrix mode: 5 factors -> 2 blocks [4,1] -> 3 tasks (diag0, diag1, cross01).
    let job = manager
        .submit_factor_corr(
            "default",
            SubmitFactorCorr {
                factor_ids: vec![f1.id, f2.id, f3.id, f4.id, f5.id],
                segment_seq: None,
                against_set_id: None,
            },
        )
        .unwrap();
    let task_done =
        wait_background(&manager, job.task_id, |t| t.status == TaskStatus::Completed).await;
    let rec = manager.get_factor_corr("default", &job.corr_id).unwrap();
    let result = rec.result.unwrap();

    // 2. Static exact_orthogonal alternative entry using a factor set.
    let fs = manager
        .create_study_factor_set(
            "default".into(),
            serde_json::from_value(serde_json::json!({
                "name": "secret_corr_set",
                "spec": {
                    "include_ids": [f1.id, f2.id, f3.id, f4.id],
                    "exact_orthogonal": true,
                    "max_abs_rank_corr": 0.99
                }
            }))
            .unwrap(),
        )
        .await
        .unwrap();
    let fs_task = fs.set.build_task_id.unwrap();
    let fs_done = wait_background(&manager, fs_task, |t| t.status == TaskStatus::Completed).await;
    assert_eq!(fs_done.status, TaskStatus::Completed);

    // 3. against_set mode (cross blocks only).
    let against = manager
        .submit_factor_corr(
            "default",
            SubmitFactorCorr {
                factor_ids: vec![f1.id, f5.id],
                segment_seq: None,
                against_set_id: Some(fs.set.id),
            },
        )
        .unwrap();
    let against_done = wait_background(&manager, against.task_id, |t| {
        t.status == TaskStatus::Completed
    })
    .await;
    let against_rec = manager
        .get_factor_corr("default", &against.corr_id)
        .unwrap();

    let wall_us = started.elapsed().as_micros() as u64;
    let status = manager.cluster_status();
    assert_eq!(
        status
            .workers
            .iter()
            .map(|w| w.active_batches)
            .sum::<usize>(),
        0
    );

    stop.send_replace(true);
    timeout(Duration::from_secs(8), sched_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = remote_child.start_kill();
    let _ = timeout(Duration::from_secs(5), remote_child.wait()).await;

    // Encode exact f64 bit patterns to avoid JSON decimal formatting drift.
    let corr_bits: Vec<Vec<Option<u64>>> = result
        .corr
        .unwrap()
        .into_iter()
        .map(|row| row.into_iter().map(|c| c.map(f64::to_bits)).collect())
        .collect();
    let against_neighbors: Vec<Value> = against_rec
        .result
        .unwrap()
        .neighbors
        .unwrap()
        .into_iter()
        .map(|n| {
            serde_json::json!({
                "factor_id": n.factor_id,
                "nearest_factor_id": n.nearest_factor_id,
                "max_abs_bits": n.max_abs_corr.map(f64::to_bits),
                "mean_bits": n.mean_rank_corr.map(f64::to_bits),
                "overlap_days": n.overlap_days,
            })
        })
        .collect();

    serde_json::json!({
        "wall_us": wall_us,
        "matrix_task_id": job.task_id,
        "fs_task_id": fs_task,
        "against_task_id": against.task_id,
        "matrix_core_secs_positive": task_done.total_core_secs > 0.0,
        "against_core_secs_positive": against_done.total_core_secs > 0.0,
        "corr_bits": corr_bits,
        "overlap_days": result.overlap_days.unwrap(),
        "against_neighbors": against_neighbors,
    })
}

#[expect(
    clippy::float_arithmetic,
    reason = "offline replay mirrors the f64 finish-time formula in scheduler.rs"
)]
fn replay_frame_winner(frame: &Value, use_alt_par: bool) -> Option<u64> {
    if frame["outcome"] != "granted" {
        return None;
    }
    if frame["truncated_nodes"].as_u64()? > 0 {
        return None;
    }
    let candidates = frame["candidates"].as_array()?;
    let total_nodes = frame["total_nodes"].as_u64()?;
    if candidates.len() as u64 != total_nodes {
        return None;
    }
    let mut scored: Vec<&Value> = candidates
        .iter()
        .filter(|c| c["state"] == "scored" && c["scored"] == true)
        .collect();
    if scored.is_empty() {
        return None;
    }
    scored.sort_by_key(|c| c["worker_id"].as_u64().unwrap_or(u64::MAX));
    let mut best: Option<(u64, f64)> = None;
    for c in scored {
        let wid = c["worker_id"].as_u64()?;
        let eff = c["effective_threads"].as_u64()?;
        let item_max = c["item_max_parallelism"].as_u64()?;
        let scoring_par = c["scoring_parallelism"].as_u64()?;
        let par = if use_alt_par {
            item_max.min(eff).max(1)
        } else {
            scoring_par.max(1)
        };
        let queue = c["queue_secs"].as_f64()?;
        let fetch = c["fetch_secs"].as_f64()?;
        let est = c["estimate_core_secs"].as_f64()?;
        let avoid = c["avoid_penalty_secs"].as_f64()?;
        let finish = queue + fetch + est / par as f64 + avoid;
        if !finish.is_finite() {
            return None;
        }
        if best.is_none_or(|(_, bf)| finish < bf) {
            best = Some((wid, finish));
        }
    }
    best.map(|(wid, _)| wid)
}

#[tokio::test]
async fn rank_corr_observability_round_trip_bit_exact_and_paired() {
    if std::env::var_os("QSUITE_TEST_RANK_OBS_CHILD").is_some() {
        let summary = run_child_scenario().await;
        println!("RANK_OBS_SUMMARY:{summary}");
        return;
    }

    let run_mode = |secs: &str, rank: &str| {
        let out = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "rank_corr_observability_round_trip_bit_exact_and_paired",
                "--nocapture",
            ])
            .env("QSUITE_TEST_RANK_OBS_CHILD", "1")
            .env("QSUITE_TAIL_SECS", secs)
            .env("QSUITE_TAIL_EVERY", "1")
            .env("QSUITE_TAIL_RANK", rank)
            .output()
            .unwrap();
        let stdout = String::from_utf8(out.stdout).unwrap();
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(out.status.success(), "stdout={stdout}\nstderr={stderr}");
        let summary: Value = stdout
            .lines()
            .find_map(|l| l.strip_prefix("RANK_OBS_SUMMARY:"))
            .map(|j| serde_json::from_str(j).unwrap())
            .unwrap();
        (summary, stdout, stderr)
    };

    let (off_summary, off_stdout, off_stderr) = run_mode("0", "1");
    let (on_summary, on_stdout, on_stderr) = run_mode("300", "1");

    assert!(!off_stdout.contains("qsuite_tail"));
    assert!(!off_stderr.contains("qsuite_tail"));
    assert!(!on_stdout.contains("qsuite_tail"));

    // Bit-exact results between observe OFF and ON (including None missing factor #5).
    assert_eq!(off_summary["corr_bits"], on_summary["corr_bits"]);
    assert_eq!(off_summary["overlap_days"], on_summary["overlap_days"]);
    assert_eq!(
        off_summary["against_neighbors"],
        on_summary["against_neighbors"]
    );
    assert_eq!(on_summary["matrix_core_secs_positive"], true);
    assert_eq!(on_summary["against_core_secs_positive"], true);
    let corr_bits = on_summary["corr_bits"].as_array().unwrap();
    assert!(corr_bits[4].as_array().unwrap().iter().all(Value::is_null));

    // Secret/path leak check over all tail rows.
    let mut tail_lines = 0usize;
    let mut tail_bytes = 0usize;
    let mut rows = Vec::new();
    for line in on_stderr.lines() {
        if let Ok(v) = serde_json::from_str::<Value>(line)
            && v["qsuite_tail"] == 1
        {
            tail_lines += 1;
            tail_bytes += line.len() + 1;
            for secret in [
                "secret_corr_f",
                "secret_corr_set",
                "secret_token_never_log",
                "127.0.0.1",
                "ts_ret(",
                "/tmp/",
            ] {
                assert!(!line.contains(secret), "leaked {secret} in {line}");
            }
            rows.push(v);
        }
    }
    assert!(tail_lines > 0);

    let events = |name: &str| -> Vec<&Value> {
        rows.iter()
            .filter(|r| r["data"]["event"] == name)
            .map(|r| &r["data"]["fields"])
            .collect()
    };

    let placements = events("rank_placement");
    let attempts = events("attempt");
    let workers = events("worker");
    let batches = events("batch");
    assert!(!placements.is_empty(), "expected rank_placement events");
    assert!(
        batches.iter().any(|b| b.get("rank_placement").is_some()),
        "expected batch.rank_placement summary"
    );

    // Pair granted rank_placement <-> attempt <-> worker.rank_corr by (session, req_id, kind, action).
    let mut rank_workers: HashMap<(String, u64, String, String), Vec<&Value>> = HashMap::new();
    for w in &workers {
        if w["request"]["kind"] == "RankCorrelation" {
            let key = (
                w["key"]["session"].as_str().unwrap().to_owned(),
                w["key"]["req_id"].as_u64().unwrap(),
                w["request"]["kind"].as_str().unwrap().to_owned(),
                w["request"]["action"].as_str().unwrap().to_owned(),
            );
            rank_workers.entry(key).or_default().push(w);
        }
    }
    let mut rank_attempts: HashMap<(String, u64, String, String), Vec<&Value>> = HashMap::new();
    for a in &attempts {
        if a["request"]["kind"] == "RankCorrelation" && a["disposition"] == "inserted" {
            let key = (
                a["key"]["session"].as_str().unwrap().to_owned(),
                a["key"]["req_id"].as_u64().unwrap(),
                a["request"]["kind"].as_str().unwrap().to_owned(),
                a["request"]["action"].as_str().unwrap().to_owned(),
            );
            rank_attempts.entry(key).or_default().push(a);
        }
    }

    let mut seen_frames = HashSet::new();
    let mut granted = 0usize;
    let mut multi_node_frames = 0usize;
    let mut paired = 0usize;
    let mut local_denom = 0usize;
    let mut local_with_faster_remote = 0usize;
    let mut recon_denom = 0usize;
    let mut recon_flip = 0usize;
    let mut truncated = 0usize;
    let mut duplicate = 0usize;
    let mut unreconstructible = 0usize;
    let mut failed_frames = 0usize;
    let mut missing_attempt = 0usize;
    let mut missing_worker = 0usize;
    let mut failed_suppressed = 0u64;
    for b in &batches {
        if let Some(rp) = b.get("rank_placement") {
            failed_suppressed = failed_suppressed
                .saturating_add(rp["failed_suppressed"].as_u64().unwrap_or(0))
                .saturating_add(rp["failed_suppressed_pending"].as_u64().unwrap_or(0));
        }
    }
    let mut max_dropped_by_proc: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    for row in &rows {
        let proc_id = row["process"].as_str().unwrap().to_owned();
        let entry = max_dropped_by_proc.entry(proc_id).or_default();
        entry.0 = entry.0.max(row["dropped"].as_u64().unwrap_or(0));
        entry.1 = entry.1.max(row["rate_dropped"].as_u64().unwrap_or(0));
    }

    for p in &placements {
        let fid = p["frame_id"].as_u64().unwrap();
        if !seen_frames.insert(fid) {
            duplicate += 1;
            continue;
        }
        if p["truncated_nodes"].as_u64().unwrap_or(0) > 0 {
            truncated += 1;
        }
        if p["outcome"] != "granted" {
            failed_frames += 1;
            assert!(p["key"].is_null());
            assert!(p["attempt_id"].is_null());
            assert!(p["winner"].is_null());
            assert_eq!(p["identifiable"], false);
            assert!(replay_frame_winner(p, false).is_none());
            continue;
        }
        granted += 1;
        assert_eq!(p["identifiable"], true);
        for c in p["candidates"].as_array().unwrap() {
            if c["state"] != "scored" && c["state"] != "admitted" {
                assert!(c.get("finish_secs").is_none());
            }
            if matches!(
                c["state"].as_str(),
                Some(
                    "ineligible_draining"
                        | "ineligible_local_disabled"
                        | "ineligible_pinned"
                        | "ineligible_capability"
                )
            ) {
                assert!(c["in_dispatch_pool"].is_null());
                assert!(c["has_gap"].is_null());
                assert!(c["demand_memory_mb"].is_null());
            }
        }
        let key = (
            p["key"]["session"].as_str().unwrap().to_owned(),
            p["key"]["req_id"].as_u64().unwrap(),
            "RankCorrelation".to_owned(),
            p["action"].as_str().unwrap().to_owned(),
        );
        let matched_w = rank_workers.get(&key).map_or(&[][..], Vec::as_slice);
        let matched_a = rank_attempts.get(&key).map_or(&[][..], Vec::as_slice);
        if matched_a.is_empty() {
            missing_attempt += 1;
        }
        if matched_w.is_empty() {
            missing_worker += 1;
        }
        assert_eq!(matched_a.len(), 1, "expected 1 attempt for {key:?}");
        assert_eq!(matched_w.len(), 1, "expected 1 worker for {key:?}");
        let w = matched_w[0];
        let rc = &w["rank_corr"];
        assert!(rc.is_object(), "missing worker.rank_corr for {key:?}");
        assert_eq!(rc["mode"], p["action"]);
        assert!(rc["prepare"]["unique_sources"].as_u64().is_some());
        assert!(rc["pairwise"]["pairs_completed"].as_u64().is_some());
        paired += 1;

        let cands = p["candidates"].as_array().unwrap();
        let has_local = cands.iter().any(|c| c["remote"] == false);
        let has_remote = cands.iter().any(|c| c["remote"] == true);
        if has_local && has_remote && p["total_nodes"].as_u64().unwrap_or(0) >= 2 {
            multi_node_frames += 1;
        }
        if p["truncated_nodes"].as_u64().unwrap_or(0) == 0
            && cands.len() as u64 == p["total_nodes"].as_u64().unwrap_or(0)
        {
            let winner_id = p["winner"]["worker_id"].as_u64().unwrap();
            let winner_eff = p["winner"]["effective_threads"].as_u64().unwrap();
            if p["winner"]["remote"] == false {
                local_denom += 1;
                let has_faster_remote = p["candidates"].as_array().unwrap().iter().any(|c| {
                    c["remote"] == true
                        && c["state"] == "scored"
                        && c["effective_threads"].as_u64().unwrap_or(0) > winner_eff
                });
                if has_faster_remote {
                    local_with_faster_remote += 1;
                }
            }
            if replay_frame_winner(p, false) == Some(winner_id) {
                recon_denom += 1;
                if replay_frame_winner(p, true) != Some(winner_id) {
                    recon_flip += 1;
                }
            } else {
                unreconstructible += 1;
            }
        }
    }

    assert!(
        granted >= 5,
        "expected matrix + exact_orthogonal + against_set frames, got {granted}"
    );
    assert!(
        multi_node_frames >= 5,
        "expected real multi-node (local+remote) candidate frames, got {multi_node_frames}"
    );
    assert_eq!(paired, granted);
    assert_eq!(missing_attempt, 0);
    assert_eq!(missing_worker, 0);
    assert_eq!(duplicate, 0);
    assert_eq!(truncated, 0);
    assert_eq!(unreconstructible, 0);
    assert_eq!(recon_denom, granted);

    println!(
        "RANK_OBS_METRICS:{}",
        serde_json::json!({
            "off_wall_us": off_summary["wall_us"],
            "on_wall_us": on_summary["wall_us"],
            "tail_lines": tail_lines,
            "tail_bytes": tail_bytes,
            "granted_frames": granted,
            "multi_node_frames": multi_node_frames,
            "paired_frames": paired,
            "failed_frames": failed_frames,
            "failed_suppressed": failed_suppressed,
            "missing_attempt": missing_attempt,
            "missing_worker": missing_worker,
            "local_denom": local_denom,
            "local_with_faster_remote": local_with_faster_remote,
            "recon_denom": recon_denom,
            "recon_flip": recon_flip,
            "truncated": truncated,
            "duplicate": duplicate,
            "unreconstructible": unreconstructible,
            "max_dropped_by_proc": max_dropped_by_proc,
            "exit_tail_loss": "unknown",
        })
    );
}
