#![cfg(unix)]
#[path = "common/market.rs"]
mod market;
#[path = "common/worker.rs"]
mod worker;

use qsuite_core::{
    MarketDomain, TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SPEC_VERSION},
};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    CreateFactorCmd, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin, FactorDefinition,
    FactorStatus, HoldoutCombinePolicy, PhaseKind, StudyFactorOrigin, StudyPhaseBinding,
    StudySegmentInput, UpdateStatusInput,
};
use qsuite_jobs::{Cne5Backfill, Cne5Query, JobManager, JobsConfig, JobsError, TaskActor};
use qsuite_storage::tasks::TaskStatus;
use qsuite_store::{Cne5Source, DataStore, PartitionedTableManifest};
use std::{collections::BTreeMap, time::Duration};
use tokio::time::{sleep, timeout};

#[expect(
    clippy::float_arithmetic,
    reason = "synthetic standardized exposures and residuals"
)]
fn publish(store: &DataStore) {
    store.publish_security_industry(&[]).unwrap();
    store.publish_financial_report(&[]).unwrap();
    store.publish_share_capital(&[]).unwrap();
    let mut manifest = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut session = store.begin_publish().unwrap();
    let mut rows = Vec::new();
    let mut returns = Vec::new();
    let mut seed = 55u32;
    for day in 1..=24 {
        let trade_date: TradeDate = format!("2024-01-{day:02}").parse().unwrap();
        let start = returns.len();
        for ret_kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
            if day < 24 && (day < 23 || ret_kind == Cne5ReturnKind::C2c) {
                returns.push(Cne5FactorReturnRow {
                    trade_date,
                    ret_kind,
                    country: 0.,
                    styles: [0.; 10],
                    industries: [0.; 31],
                    r2: 0.,
                    adj_r2: 0.,
                    sample_count: 100,
                });
            }
        }
        let mut draw = || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            (seed >> 24) as i16 - 128
        };
        let batch: Vec<_> = (0..100)
            .map(|stock| {
                let residual = f64::from(draw()) / 10000.;
                Cne5ExposureRow {
                    trade_date,
                    security_id: format!("6000{stock:02}.SH").parse().unwrap(),
                    styles: std::array::from_fn(|_| f32::from(draw()) / 64.),
                    sector_code: if stock % 2 == 0 { 801010 } else { 801030 },
                    in_est_universe: true,
                    est_weight: 0.01,
                    specific_ret_c2c: (day < 24).then_some(residual),
                    specific_ret_o2o: (day < 23).then_some(residual),
                }
            })
            .collect();
        manifest.tables.cne5_digests.insert(
            trade_date,
            qsuite_risk_cne5::signal_hash::day_digest(&batch, &returns[start..]),
        );
        manifest
            .tables
            .cne5_input_digests
            .insert(trade_date, ["1".repeat(64), "2".repeat(64)]);
        rows.extend(batch);
    }
    rows.sort_by_key(|row| (row.security_id, row.trade_date));
    manifest.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: rows.len() as u64,
        partitions: vec![session.stage_cne5_year(2024, &rows).unwrap()],
        latest_trade_date: Some("2024-01-24".into()),
    });
    manifest.tables.cne5_factor_return = Some(session.stage_cne5_returns(&returns).unwrap());
    manifest.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: manifest.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    manifest.tables.cne5_input_source = Some(manifest.cne5_input_source());
    session.commit(manifest).unwrap();
    store.verify_cne5().unwrap();
}

async fn wait_for(manager: &JobManager, ids: &[i64]) {
    timeout(Duration::from_secs(60), async {
        for &id in ids {
            loop {
                let t = manager.task(id).unwrap();
                assert_ne!(t.status, TaskStatus::Failed, "{:?}", t.error_message);
                if t.status == TaskStatus::Completed {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn study_diagnostics_pin_inputs_and_publish_only_completed_curves() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("config.toml");
    qsuite_storage::fs::atomic_write_str(
        &cfg_path,
        "[paths]\nhome_dir='home'\nmarket_dir='market'\n[worker]\ncompute_threads=2\nidle_timeout_secs=0\n",
    )
    .unwrap();
    let market = market::fixture(&dir.path().join("market"), 100);
    let mut cfg = JobsConfig::new(qsuite_storage::config::resolve(Some(cfg_path)).unwrap());
    cfg.qworker_bin = worker::binary();
    let manager = JobManager::new(cfg).unwrap();
    let fstore = manager.factor_service();

    let checked = compile_expr(MarketDomain::CnA, "[steps]\noutput = 'volume'").unwrap();
    let factor_id = match fstore
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("eval_cov_vol"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };

    let study = fstore
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "eval_cov_study",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "s1".into(),
                    start_date: "2024-01-05".into(),
                    end_date: Some("2024-01-15".into()),
                },
                StudySegmentInput {
                    name: "s2".into(),
                    start_date: "2024-01-16".into(),
                    end_date: Some("2024-01-24".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::RollingContinuation,
            set_default: true,
        })
        .unwrap();
    fstore
        .attach_factor_to_study(study.id, factor_id, StudyFactorOrigin::Manual)
        .unwrap();
    let sid = study.id.to_string();
    let query = |ret_kind| Cne5Query {
        ret_kind: Some(ret_kind),
        ..Default::default()
    };
    let get = |kind| {
        manager
            .get_factor_cne5(
                &sid,
                factor_id,
                Cne5Query {
                    daily: Some(true),
                    ..query(kind)
                },
            )
            .unwrap()
    };
    let submit = |kind| {
        manager.submit_factor_cne5_for_actor(&TaskActor::Admin, &sid, factor_id, query(kind))
    };
    let open = Cne5ReturnKind::O2o;
    let close = Cne5ReturnKind::C2c;
    assert_eq!(get(open)["status"], "missing");
    assert!(matches!(submit(open),Err(JobsError::Invalid(s)) if s.contains("qdata")));
    assert!(matches!(
        manager.submit_factor_cne5_for_actor(&TaskActor::ReadOnly, &sid, factor_id, query(open)),
        Err(JobsError::Forbidden(_))
    ));
    assert!(matches!(
        manager.get_factor_cne5(
            &sid,
            factor_id,
            Cne5Query {
                segment: Some(2),
                ..query(open)
            }
        ),
        Err(JobsError::Conflict(_))
    ));
    publish(&market);
    manager.disable_auto_dispatch();
    let cancel_id = submit(close).unwrap()["task_id"].as_i64().unwrap();
    let pins = fstore
        .write_tx(|tx| Ok(qsuite_storage::tasks::TaskStore::persistent_pinned_manifests_in(tx)?))
        .unwrap();
    assert_eq!(pins.len(), 1);
    let state = manager.task(cancel_id).unwrap();
    let cancelled = manager
        .task_command(
            cancel_id,
            "cancel",
            &serde_json::json!({"expected_state_version":state.state_version}),
        )
        .unwrap();
    assert_eq!(cancelled.status, TaskStatus::Cancelled);
    assert_eq!(get(close)["status"], "missing");
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move {
            manager
                .run_scheduler_with_ready(stop_rx, Some(ready_tx))
                .await
        }
    });
    ready_rx.await.unwrap();
    let regular = manager
        .submit_factor_eval(
            &sid,
            qsuite_jobs::SubmitFactorEval {
                factor: factor_id.to_string(),
                segment_seq: Some(1),
                params: BTreeMap::new(),
                backfill: None,
                include_series: false,
                overrides: Default::default(),
            },
        )
        .unwrap();
    wait_for(&manager, &[regular.task_id]).await;
    fstore
        .update_factor_status_in_study(
            study.id,
            UpdateStatusInput {
                target: &factor_id.to_string(),
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: None,
                description: None,
            },
        )
        .unwrap();
    let backfill = |apply| {
        manager
            .backfill_factor_cne5_for_actor(
                &TaskActor::Admin,
                &sid,
                Cne5Backfill {
                    ret_kind: None,
                    factor_ids: None,
                    segment: 1,
                    scope: None,
                    limit: Some(1),
                    after: None,
                    apply: Some(apply),
                },
            )
            .unwrap()
    };
    let set = fstore
        .create_study_factor_set(
            Some(&sid),
            &serde_json::from_value(serde_json::json!({
                "name":"selected","factor_ids":[factor_id]
            }))
            .unwrap(),
        )
        .unwrap();
    let preview_set = |scope: String, after: i64| {
        manager.backfill_factor_cne5_for_actor(
            &TaskActor::Admin,
            &sid,
            Cne5Backfill {
                ret_kind: None,
                factor_ids: None,
                segment: 1,
                scope: Some(scope),
                after: Some(after),
                limit: Some(1),
                apply: None,
            },
        )
    };
    let scope = format!("factor-set:{}", set.set.id);
    assert_eq!(
        preview_set(scope.clone(), 0).unwrap()["missing_ids"],
        serde_json::json!([factor_id])
    );
    assert_eq!(preview_set(scope, factor_id).unwrap()["scanned"], 0);
    assert!(matches!(
        preview_set("factor-set:999".into(), 0),
        Err(JobsError::NotFound(_))
    ));
    assert!(matches!(
        preview_set("factor-set:0".into(), 0),
        Err(JobsError::Invalid(_))
    ));
    assert!(matches!(
        preview_set("accepted".into(), -1),
        Err(JobsError::Invalid(_))
    ));
    let preview = backfill(false);
    assert_eq!(preview["missing_ids"], serde_json::json!([factor_id]));
    assert_eq!(preview["tasks"], serde_json::json!([]));
    let batch = backfill(true);
    let open_id = batch["tasks"][0]["task_id"].as_i64().unwrap();
    assert_eq!(submit(open).unwrap()["task_id"], open_id);
    let close_id = submit(close).unwrap()["task_id"].as_i64().unwrap();
    assert_ne!(open_id, close_id);
    assert!(matches!(
        manager.get_factor_eval(&sid, &format!("fe_{open_id}")),
        Err(JobsError::NotFound(_))
    ));
    assert_eq!(
        manager.task_view(open_id).unwrap().detail_route,
        format!("/api/studies/{sid}/factors/{factor_id}/cne5?segment=1&ret_kind=o2o")
    );
    wait_for(&manager, &[open_id, close_id]).await;
    stop_tx.send(true).unwrap();
    scheduler.await.unwrap().unwrap();
    let open_report = get(open);
    let close_report = get(close);
    assert_ne!(
        open_report["cne5_spec_hash"],
        close_report["cne5_spec_hash"]
    );
    for (kind, report) in [(open, open_report), (close, close_report)] {
        let cached = submit(kind).unwrap();
        assert_eq!(cached["status"], "completed");
        assert!(cached.get("daily").is_none());
        assert_eq!(cached["summary"], report["summary"]);
        assert_eq!(report["end_date"], "2024-01-15");
        let days = report["daily"].as_array().unwrap();
        assert_eq!(days.len(), 10);
        assert_eq!(report["summary"]["valid_days"], 10);
        assert!(report["summary"]["pure_rank_ic_5d"].is_number());
        assert_eq!(days.last().unwrap()["date"], "2024-01-14");
        assert!(
            days.iter()
                .all(|d| d["styles"].as_array().unwrap().len() == 10)
        );
    }
    assert_eq!(backfill(true)["missing"], 0);
    assert!(
        fstore
            .get_global_factor_detail(&factor_id.to_string())
            .unwrap()
            .evals
            .len()
            == 1
    );
}
