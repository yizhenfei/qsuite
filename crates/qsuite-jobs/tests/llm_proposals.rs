use qsuite_factor_service::{CreateMiningArenaInput, MiningArenaStatus, UpdateMiningArenaInput};
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JobManager, JobStatus, JobsConfig,
    JobsError, ListLlmMiningProposalsQuery, LlmMiningProposalStatus, RejectLlmMiningProposalInput,
    TaskActor,
};
use qsuite_storage::{PathSource, StorageLayout};
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tempfile::tempdir;

fn make_manager_with_hook(
    dir: &std::path::Path,
    wave_calls: Option<Arc<AtomicUsize>>,
) -> (JobManager, i64) {
    let layout = StorageLayout::new(dir.join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    if let Some(counter) = wave_calls {
        cfg.wave_hook = Some(Arc::new(move |_ctx| {
            counter.fetch_add(1, Ordering::SeqCst);
            0
        }));
    }
    let manager = JobManager::new(cfg).unwrap();
    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "a_2023",
            description: "closed arena through 2023",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2018-01-01",
            end_date: "2023-12-31",
        })
        .unwrap();
    (manager, arena.id)
}

fn research_actor(id: &str) -> TaskActor {
    TaskActor::Research {
        principal_id: id.into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proposal_approval_monotonic_tightening_and_single_wave_stop() {
    let tmp = tempdir().unwrap();
    let wave_calls = Arc::new(AtomicUsize::new(0));
    let (manager, arena_id) = make_manager_with_hook(tmp.path(), Some(wave_calls.clone()));
    let research_a = research_actor("pid-research-a");

    // Input validation checks
    let err_blank = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "   ".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 48,
                max_rounds: None,
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err_blank, JobsError::Invalid(_)));

    let err_group = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "valid topic".into(),
                preferred_field_groups: vec!["bad_group".into()],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 48,
                max_rounds: None,
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err_group, JobsError::Invalid(_)));

    let err_bounds = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "valid topic".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: Some(2.5),
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 48,
                max_rounds: None,
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err_bounds, JobsError::Invalid(_)));

    let err_ro = manager
        .create_llm_mining_proposal(
            &TaskActor::ReadOnly,
            "viewer",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "valid".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 16,
                max_rounds: None,
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        )
        .unwrap_err();
    assert!(matches!(err_ro, JobsError::Forbidden(_)));

    // 1. Tighter constraints than defaults must tighten the synthesized MineConfig
    let tight = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: Some("低换手盈利成长".into()),
                topic: "低换手盈利成长与业绩超预期".into(),
                preferred_field_groups: vec!["fundamental".into(), "event".into()],
                guidance_notes: Some("侧重季度财报同比与业绩预告".into()),
                max_two_sided_turnover: Some(0.55),
                max_ast_nodes: Some(28),
                max_ast_depth: Some(5),
                max_candidates: 48,
                max_rounds: None,
                max_total_cost: Some(Decimal::from_str("3.50").unwrap()),
                max_total_output_tokens: Some(120_000),
                requested_model_id: None,
            },
        )
        .unwrap();
    assert_eq!(tight.status, LlmMiningProposalStatus::Pending);
    assert_eq!(tight.mining_arena_id, arena_id);
    assert_eq!(tight.preferred_field_groups, vec!["fundamental", "event"]);

    // Non-admin cannot approve or reject
    assert!(matches!(
        manager.approve_llm_mining_proposal(&research_a, "alice", tight.id, Default::default()),
        Err(JobsError::Forbidden(_))
    ));
    assert!(matches!(
        manager.reject_llm_mining_proposal(&research_a, "alice", tight.id, Default::default()),
        Err(JobsError::Forbidden(_))
    ));

    let approved = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            tight.id,
            ApproveLlmMiningProposalInput {
                model_id: None,
                batch_size: None,
                max_candidates: Some(32),
                max_rounds: None,
                max_total_cost: Some(Decimal::from_str("5.00").unwrap()),
                max_total_output_tokens: Some(200_000),
                review_note: Some("approved for Q4 study".into()),
            },
        )
        .unwrap();
    assert_eq!(approved.status, LlmMiningProposalStatus::Approved);
    assert_eq!(approved.max_candidates, 32);
    assert_eq!(approved.reviewer_subject.as_deref(), Some("admin"));
    assert_eq!(
        approved.review_note.as_deref(),
        Some("approved for Q4 study")
    );
    let job_id = approved.job_id.expect("linked job_id");
    assert_eq!(
        approved.task_id.as_deref(),
        Some(job_id.to_string().as_str())
    );

    let job = manager.store().get_job(job_id).unwrap();
    assert_eq!(job.max_waves, Some(1));
    assert_eq!(job.mining_arena_id, arena_id);
    assert_eq!(
        job.cost_policy.max_total_cost,
        Some(Decimal::from_str("5.00").unwrap())
    );
    assert_eq!(job.cost_policy.max_total_output_tokens, Some(200_000));

    let cfg = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    assert_eq!(cfg.eval.start_date, "2018-01-01");
    assert_eq!(cfg.eval.end_date.as_deref(), Some("2023-12-31"));
    assert_eq!(cfg.eval.universe, "all-stock");
    assert_eq!(cfg.complexity_gate.max_ast_nodes, 28);
    assert_eq!(cfg.complexity_gate.max_ast_depth, 5);
    assert_eq!(cfg.quality_gate.max_two_sided_turnover, Some(0.55));
    assert_eq!(cfg.budget.max_candidates, Some(32));
    assert_eq!(cfg.llm.batch_size, 8);
    let extra = cfg.llm.extra_prompt.as_deref().unwrap();
    assert!(extra.contains("Targeted Research Brief"));
    assert!(extra.contains("低换手盈利成长与业绩超预期"));
    assert!(extra.contains("fundamental, event"));

    // Verify submitted_by persisted on tasks row
    let task_submitted_by: Option<String> = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT submitted_by FROM tasks WHERE task_id = ?1",
            [job_id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(task_submitted_by.as_deref(), Some("pid-research-a"));

    // 2. Run scheduler: max_waves = 1 must stop after exactly 1 wave without relaying wave 2
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let sched_mgr = manager.clone();
    let sched = tokio::spawn(async move { sched_mgr.run_scheduler(stop_rx).await });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let state = manager.store().get_job(job_id).unwrap();
        if state.status == JobStatus::Completed {
            assert_eq!(state.waves_completed, 1);
            assert_eq!(state.stop_reason.as_deref(), Some("max_waves_reached"));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for single-wave job completion; current status={:?}",
            state.status
        );
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let _ = stop_tx.send(true);
    sched.await.unwrap().unwrap();
    assert_eq!(
        wave_calls.load(Ordering::SeqCst),
        1,
        "max_waves = 1 must prevent automatic wave relay"
    );

    let detail = manager
        .get_llm_mining_proposal(&research_a, tight.id)
        .unwrap();
    let progress = detail.job_progress.expect("sanitized job_progress");
    assert_eq!(progress.job_status, JobStatus::Completed);
    assert_eq!(progress.stop_reason.as_deref(), Some("max_waves_reached"));

    // 3. Attempting to relax turnover / AST limits must clamp monotonically to site defaults
    let relaxed = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "尝试放宽阈值".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: Some(1.95),
                max_ast_nodes: Some(200),
                max_ast_depth: Some(20),
                max_candidates: 24,
                max_rounds: Some(3),
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        )
        .unwrap();
    let approved_relaxed = manager
        .approve_llm_mining_proposal(&TaskActor::Admin, "admin", relaxed.id, Default::default())
        .unwrap();
    let relaxed_job = manager
        .store()
        .get_job(approved_relaxed.job_id.unwrap())
        .unwrap();
    let relaxed_cfg =
        qsuite_mining::MineConfig::deserialize_toml(&relaxed_job.config_toml).unwrap();
    assert_eq!(relaxed_cfg.complexity_gate.max_ast_nodes, 64);
    assert_eq!(relaxed_cfg.complexity_gate.max_ast_depth, 10);
    assert_eq!(relaxed_cfg.quality_gate.max_two_sided_turnover, Some(1.20));
    assert_eq!(relaxed_cfg.budget.max_rounds, 3);
}

#[test]
fn proposal_state_machine_conflicts_ownership_and_cancel_cascade() {
    let tmp = tempdir().unwrap();
    let (manager, _arena_id) = make_manager_with_hook(tmp.path(), None);
    let research_a = research_actor("pid-a");
    let research_b = research_actor("pid-b");

    let mk = |actor: &TaskActor, subject: &str, topic: &str| {
        manager
            .create_llm_mining_proposal(
                actor,
                subject,
                "a_2023",
                CreateLlmMiningProposalInput {
                    title: None,
                    topic: topic.into(),
                    preferred_field_groups: vec!["intraday".into()],
                    guidance_notes: None,
                    max_two_sided_turnover: None,
                    max_ast_nodes: None,
                    max_ast_depth: None,
                    max_candidates: 20,
                    max_rounds: None,
                    max_total_cost: None,
                    max_total_output_tokens: None,
                    requested_model_id: None,
                },
            )
            .unwrap()
    };

    let p1 = mk(&research_a, "alice", "topic 1");
    let p2 = mk(&research_a, "alice", "topic 2");
    let p3 = mk(&research_b, "bob", "topic 3");
    let p4 = mk(&research_a, "alice", "topic 4");

    // Ownership isolation on list, get, cancel
    let a_list = manager
        .list_llm_mining_proposals(&research_a, ListLlmMiningProposalsQuery::default())
        .unwrap();
    assert_eq!(a_list.len(), 3);
    assert!(a_list.iter().all(|p| p.submitted_by_subject == "alice"));
    assert!(matches!(
        manager.get_llm_mining_proposal(&research_b, p1.id),
        Err(JobsError::NotFound(_))
    ));
    assert!(matches!(
        manager.cancel_llm_mining_proposal(&research_b, p1.id),
        Err(JobsError::NotFound(_))
    ));
    let admin_list = manager
        .list_llm_mining_proposals(&TaskActor::Admin, ListLlmMiningProposalsQuery::default())
        .unwrap();
    assert_eq!(admin_list.len(), 4);
    let ro_list = manager
        .list_llm_mining_proposals(&TaskActor::ReadOnly, ListLlmMiningProposalsQuery::default())
        .unwrap();
    assert_eq!(ro_list.len(), 4);

    // Approve p1 -> duplicate approve conflicts -> cancel cascades to queued job
    let p1_approved = manager
        .approve_llm_mining_proposal(&TaskActor::Admin, "admin", p1.id, Default::default())
        .unwrap();
    assert!(matches!(
        manager.approve_llm_mining_proposal(&TaskActor::Admin, "admin", p1.id, Default::default()),
        Err(JobsError::Conflict(_))
    ));
    let p1_cancelled = manager
        .cancel_llm_mining_proposal(&research_a, p1.id)
        .unwrap();
    assert_eq!(p1_cancelled.status, LlmMiningProposalStatus::Cancelled);
    let linked_job = manager
        .store()
        .get_job(p1_approved.job_id.unwrap())
        .unwrap();
    assert_eq!(linked_job.status, JobStatus::Cancelled);
    assert_eq!(linked_job.stop_reason.as_deref(), Some("user_stopped"));
    assert!(matches!(
        manager.cancel_llm_mining_proposal(&research_a, p1.id),
        Err(JobsError::Conflict(_))
    ));

    // Reject p2 -> approve after reject conflicts
    let p2_rejected = manager
        .reject_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            p2.id,
            RejectLlmMiningProposalInput {
                review_note: Some("duplicate direction".into()),
            },
        )
        .unwrap();
    assert_eq!(p2_rejected.status, LlmMiningProposalStatus::Rejected);
    assert!(matches!(
        manager.approve_llm_mining_proposal(&TaskActor::Admin, "admin", p2.id, Default::default()),
        Err(JobsError::Conflict(_))
    ));

    // Cancel pending p3 -> approve conflicts
    let p3_cancelled = manager
        .cancel_llm_mining_proposal(&research_b, p3.id)
        .unwrap();
    assert_eq!(p3_cancelled.status, LlmMiningProposalStatus::Cancelled);
    assert!(matches!(
        manager.approve_llm_mining_proposal(&TaskActor::Admin, "admin", p3.id, Default::default()),
        Err(JobsError::Conflict(_))
    ));

    // Archive arena -> approving p4 returns Conflict, creating new proposal returns Conflict
    manager
        .update_mining_arena(
            "a_2023",
            UpdateMiningArenaInput {
                status: Some(MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(
        manager.approve_llm_mining_proposal(&TaskActor::Admin, "admin", p4.id, Default::default()),
        Err(JobsError::Conflict(_))
    ));
    assert!(matches!(
        manager.create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            CreateLlmMiningProposalInput {
                title: None,
                topic: "archived arena test".into(),
                preferred_field_groups: vec![],
                guidance_notes: None,
                max_two_sided_turnover: None,
                max_ast_nodes: None,
                max_ast_depth: None,
                max_candidates: 16,
                max_rounds: None,
                max_total_cost: None,
                max_total_output_tokens: None,
                requested_model_id: None,
            },
        ),
        Err(JobsError::Conflict(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proposal_validation_filters_explicit_model_and_crash_recovery_max_waves() {
    let tmp = tempdir().unwrap();
    let wave_calls = Arc::new(AtomicUsize::new(0));
    let (manager, _arena_id) = make_manager_with_hook(tmp.path(), Some(wave_calls.clone()));
    let research = research_actor("pid-val");
    let models = manager.store().list_models().unwrap();
    let first_model_id = models[0].id;

    // Status enum Display + FromStr roundtrip and invalid variant
    for st in [
        LlmMiningProposalStatus::Pending,
        LlmMiningProposalStatus::Approved,
        LlmMiningProposalStatus::Rejected,
        LlmMiningProposalStatus::Cancelled,
    ] {
        assert_eq!(
            st.to_string().parse::<LlmMiningProposalStatus>().unwrap(),
            st
        );
    }
    assert!("invalid_status".parse::<LlmMiningProposalStatus>().is_err());

    let base_input = || CreateLlmMiningProposalInput {
        title: None,
        topic: "valid topic".into(),
        preferred_field_groups: vec![],
        guidance_notes: None,
        max_two_sided_turnover: None,
        max_ast_nodes: None,
        max_ast_depth: None,
        max_candidates: 48,
        max_rounds: None,
        max_total_cost: None,
        max_total_output_tokens: None,
        requested_model_id: None,
    };

    // Exercise all create validation branches
    let bad_inputs: Vec<CreateLlmMiningProposalInput> = vec![
        {
            let mut i = base_input();
            i.max_ast_nodes = Some(3);
            i
        },
        {
            let mut i = base_input();
            i.max_ast_depth = Some(1);
            i
        },
        {
            let mut i = base_input();
            i.max_candidates = 0;
            i
        },
        {
            let mut i = base_input();
            i.max_candidates = 1001;
            i
        },
        {
            let mut i = base_input();
            i.max_rounds = Some(0);
            i
        },
        {
            let mut i = base_input();
            i.max_total_cost = Some(Decimal::ZERO);
            i
        },
        {
            let mut i = base_input();
            i.max_total_output_tokens = Some(0);
            i
        },
        {
            let mut i = base_input();
            i.requested_model_id = Some(0);
            i
        },
    ];
    for bad in bad_inputs {
        assert!(matches!(
            manager.create_llm_mining_proposal(&research, "u", "a_2023", bad),
            Err(JobsError::Invalid(_))
        ));
    }

    // List limit validation & arena/status filters
    assert!(matches!(
        manager.list_llm_mining_proposals(
            &research,
            ListLlmMiningProposalsQuery {
                limit: 0,
                ..Default::default()
            }
        ),
        Err(JobsError::Invalid(_))
    ));
    assert!(matches!(
        manager.cancel_llm_mining_proposal(&TaskActor::ReadOnly, 1),
        Err(JobsError::Forbidden(_))
    ));

    // Create with explicit requested_model_id
    let mut with_model = base_input();
    with_model.requested_model_id = Some(first_model_id);
    let p = manager
        .create_llm_mining_proposal(&research, "u", "a_2023", with_model)
        .unwrap();
    let filtered = manager
        .list_llm_mining_proposals(
            &research,
            ListLlmMiningProposalsQuery {
                status: Some(LlmMiningProposalStatus::Pending),
                arena: Some("a_2023".into()),
                limit: 10,
                offset: 0,
            },
        )
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, p.id);

    // Exercise all approve validation branches
    let bad_approvals: Vec<ApproveLlmMiningProposalInput> = vec![
        ApproveLlmMiningProposalInput {
            model_id: Some(0),
            ..Default::default()
        },
        ApproveLlmMiningProposalInput {
            batch_size: Some(0),
            ..Default::default()
        },
        ApproveLlmMiningProposalInput {
            max_candidates: Some(0),
            ..Default::default()
        },
        ApproveLlmMiningProposalInput {
            max_rounds: Some(0),
            ..Default::default()
        },
        ApproveLlmMiningProposalInput {
            max_total_cost: Some(Decimal::ZERO),
            ..Default::default()
        },
        ApproveLlmMiningProposalInput {
            max_total_output_tokens: Some(0),
            ..Default::default()
        },
    ];
    for bad in bad_approvals {
        assert!(matches!(
            manager.approve_llm_mining_proposal(&TaskActor::Admin, "admin", p.id, bad),
            Err(JobsError::Invalid(_))
        ));
    }

    // Approve with explicit batch_size override
    let approved = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            p.id,
            ApproveLlmMiningProposalInput {
                model_id: Some(first_model_id),
                batch_size: Some(6),
                ..Default::default()
            },
        )
        .unwrap();
    let job_id = approved.job_id.unwrap();
    let cfg = qsuite_mining::MineConfig::deserialize_toml(
        &manager.store().get_job(job_id).unwrap().config_toml,
    )
    .unwrap();
    assert_eq!(cfg.llm.batch_size, 6);

    // Simulate crash right after waves_completed reached max_waves (1) before stop_job ran
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE jobs SET waves_completed = 1 WHERE task_id = ?1",
                [job_id],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let sched_mgr = manager.clone();
    let sched = tokio::spawn(async move { sched_mgr.run_scheduler(stop_rx).await });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let state = manager.store().get_job(job_id).unwrap();
        if state.status == JobStatus::Completed {
            assert_eq!(state.stop_reason.as_deref(), Some("max_waves_reached"));
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let _ = stop_tx.send(true);
    sched.await.unwrap().unwrap();
    assert_eq!(
        wave_calls.load(Ordering::SeqCst),
        0,
        "recovered job with waves_completed >= max_waves must complete immediately without launching another wave"
    );

    // Cancelling an already-completed approved proposal returns Conflict
    assert!(matches!(
        manager.cancel_llm_mining_proposal(&research, p.id),
        Err(JobsError::Conflict(_))
    ));
}
