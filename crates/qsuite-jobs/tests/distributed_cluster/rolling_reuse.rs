use super::{Cluster, JobManager, rolling_input, rolling_server, wait_background};
use qsuite_factor_service::{CreateStudyFactorSetInput, FactorSetPriority, StudyFactorSetDetail};
use qsuite_jobs::TaskViewDto;
use qsuite_storage::tasks::{TaskStatus, TaskStore};

fn attempts(task: &TaskViewDto, kind: &str) -> u64 {
    task.biz_counters["compute"][kind]
        .get("attempts")
        .map_or(0, |n| n.as_u64().unwrap())
}

async fn build(
    manager: &JobManager,
    input: CreateStudyFactorSetInput,
) -> (TaskViewDto, StudyFactorSetDetail) {
    let submitted = manager
        .create_study_factor_set("default".into(), input)
        .await
        .unwrap();
    let id = submitted.set.build_task_id.unwrap();
    let task = wait_background(manager, id, |t| t.status == TaskStatus::Completed).await;
    assert!(attempts(&task, "PrepareSeedEval") > 0);
    let detail = manager
        .factor_service()
        .get_study_factor_set(Some("default"), submitted.set.id)
        .unwrap();
    eprintln!(
        "{} task {id}: RankCorrelation={}, ScreenTop5={}, EvalSeeds={}",
        detail.set.name,
        attempts(&task, "RankCorrelation"),
        attempts(&task, "ScreenTop5"),
        attempts(&task, "EvalSeeds"),
    );
    (task, detail)
}

#[tokio::test]
async fn rolling_builds_reuse_rank_correlations_and_reapply_the_limit() {
    let (server, market) = rolling_server().await;
    let cluster = Cluster::start(&server, 0).await;
    let worker = cluster.remote("rolling-reuse", 2).await;
    let manager = &cluster.manager;
    let manifest = market.current_manifest_id().unwrap().unwrap();
    let mut input = rolling_input(&manager.factor_service());
    input.spec.sort_by = FactorSetPriority::Top5Ir;
    input.spec.max_factors = Some(3);
    let (cold, mut first) = build(manager, input.clone()).await;
    input.name = "rolling-repeat".into();
    let (warm, mut second) = build(manager, input.clone()).await;
    input.name = "rolling-relaxed".into();
    input.spec.max_abs_rank_corr = Some(1.0);
    let (relaxed, third) = build(manager, input).await;
    for task in [&cold, &warm, &relaxed] {
        let checkpoint = TaskStore::get_checkpoint_in(
            &manager.db_pool().read().transaction().unwrap(),
            task.task_id,
        )
        .unwrap()
        .unwrap();
        assert_eq!(checkpoint.snapshot_ref.as_deref(), Some(manifest.as_str()));
        assert_eq!((task.progress_done, task.progress_total), (8, Some(8)));
    }
    cluster.finish().await;
    worker.stop().await;

    assert_ne!(cold.task_id, warm.task_id);
    assert_ne!(first.set.id, second.set.id);
    assert!(attempts(&cold, "RankCorrelation") > 0);
    assert_eq!(attempts(&warm, "RankCorrelation"), 0);
    assert_eq!(attempts(&relaxed, "RankCorrelation"), 0);
    assert_eq!(first.factor_ids, second.factor_ids);
    for detail in [&mut first, &mut second] {
        for slice in &mut detail.slices {
            assert_eq!(slice.set_id, detail.set.id);
            slice.set_id = 0;
            slice.created_at.clear();
        }
    }
    assert_eq!(first.slices, second.slices);
    let sizes = |set: &StudyFactorSetDetail| {
        set.slices
            .iter()
            .map(|s| s.factor_ids.len())
            .collect::<Vec<_>>()
    };
    // Close and volume have identical ranks. At the inclusive limit both fit,
    // alongside the forced member that becomes eligible in the fourth window.
    assert_eq!(sizes(&first), [1, 1, 1, 2, 2, 2, 2, 2]);
    assert_eq!(sizes(&third), [2, 2, 2, 3, 3, 3, 3, 3]);
    for (strict, loose) in first.slices.iter().zip(&third.slices) {
        assert_eq!(strict.eval_config_hash, loose.eval_config_hash);
        assert!(
            strict
                .factor_ids
                .iter()
                .all(|id| loose.factor_ids.contains(id))
        );
    }
}

#[tokio::test]
async fn capped_top5_ir_skips_a_newly_eligible_lower_ranked_report() {
    let (server, _market) = rolling_server().await;
    let cluster = Cluster::start(&server, 0).await;
    let worker = cluster.remote("rolling-top5", 2).await;
    let manager = &cluster.manager;
    let store = manager.factor_service();
    let mut input = rolling_input(&store);
    // Keep only the first window so prefetch cannot fill the tail.
    input.spec.rolling.as_mut().unwrap().step_bars = 8;
    input.spec.max_factors = Some(1);
    input.spec.max_abs_rank_corr = None;
    input.spec.sort_by = FactorSetPriority::Top5Ir;
    let (cold, first) = build(manager, input.clone()).await;
    assert_eq!(first.slices.len(), 1);
    let hash = &first.slices[0].eval_config_hash;
    let ids: Vec<_> = store
        .list_factors(&Default::default())
        .unwrap()
        .into_iter()
        .map(|row| row.factor.id)
        .collect();
    let screens = store.load_top5_screens(hash, 1, &ids).unwrap();
    let reports = store.cached_window_eval_ids(hash, &ids).unwrap();
    assert_eq!(screens.len(), 3);
    assert_eq!(reports.len(), 2);
    let tail = screens
        .values()
        .find(|s| !reports.contains(&s.factor_id))
        .unwrap();
    let lower_ir = tail.ir.unwrap();
    assert!(lower_ir < 0.0);
    assert_eq!(first.factor_ids.len(), 1);
    assert!(screens[&first.factor_ids[0]].ir.unwrap() > lower_ir);

    // The new floor admits -close, but its score cannot beat the cached winner.
    input.name = "rolling-lower-floor".into();
    input.spec.research.min_top5_ir = Some(lower_ir.floor());
    let (warm, second) = build(manager, input.clone()).await;
    let capped_reports = store.cached_window_eval_ids(hash, &ids).unwrap();

    // Removing only the cap must evaluate and select the same challenger.
    input.name = "rolling-uncapped".into();
    input.spec.max_factors = None;
    let (uncapped, full) = build(manager, input).await;
    cluster.finish().await;
    worker.stop().await;
    assert!(attempts(&cold, "ScreenTop5") > 0);
    assert!(attempts(&cold, "EvalSeeds") > 0);
    assert_eq!(attempts(&warm, "EvalSeeds"), 0);
    assert_eq!(second.slices.len(), 1);
    assert_eq!(&second.slices[0].eval_config_hash, hash);
    assert_eq!(second.factor_ids, first.factor_ids);
    assert_eq!(capped_reports, reports);
    assert!(attempts(&uncapped, "EvalSeeds") > 0);
    assert_eq!(full.slices.len(), 1);
    assert_eq!(&full.slices[0].eval_config_hash, hash);
    assert_eq!(full.slices[0].factor_ids.len(), 3);
    assert_eq!(full.slices[0].factor_ids[0], second.factor_ids[0]);
    assert_eq!(full.slices[0].factor_ids.last(), Some(&tail.factor_id));
}
