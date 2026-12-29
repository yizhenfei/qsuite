use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, CostPolicy, CreateLlmMiningProposalInput, JOBS_MIGRATIONS,
    JobManager, JobStatus, JobsConfig, JobsError, ListLlmMiningProposalsQuery,
    LlmMiningProposalStatus, LlmModelInput, LlmProviderInput, Store, SubmitMiningJobRequest,
    TaskAction, TaskActor,
};
use qsuite_pricing::{ModelPriceSchedule, PriceRates};
use qsuite_storage::{
    PathSource, StorageLayout,
    tasks::{TaskKind, TaskStatus},
};
use rusqlite::Connection;
use rust_decimal::Decimal;
use serde_json::json;
use std::collections::BTreeMap;
use std::str::FromStr;
use tempfile::tempdir;

fn install_fake_codex(dir: &std::path::Path, manager: &JobManager) {
    let script = dir.join("fake-codex.sh");
    std::fs::write(&script, "#!/bin/sh\necho \"Logged in\"\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let mut codex = manager.store().get_provider("codex").unwrap().input;
    codex.endpoint = script.display().to_string();
    manager.update_provider("codex", &codex).unwrap();
}

fn make_manager(dir: &std::path::Path) -> (JobManager, i64) {
    let layout = StorageLayout::new(dir.join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    cfg.llm_api_keys
        .insert("cny-exempt".into(), "cny-test-key".into());
    let manager = JobManager::new(cfg).unwrap();
    install_fake_codex(dir, &manager);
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
            ..Default::default()
        })
        .unwrap();
    (manager, arena.id)
}

fn research_actor(id: &str) -> TaskActor {
    TaskActor::Research {
        principal_id: id.into(),
    }
}

fn proposal_input(topic: &str, requested_model_id: Option<i64>) -> CreateLlmMiningProposalInput {
    CreateLlmMiningProposalInput {
        title: Some(format!("Proposal: {topic}")),
        topic: topic.into(),
        preferred_field_groups: vec!["ohlcv".into()],
        guidance_notes: Some("low turnover momentum".into()),
        max_two_sided_turnover: Some(0.8),
        max_ast_nodes: Some(24),
        max_ast_depth: Some(5),
        max_candidates: 24,
        max_rounds: Some(3),
        max_total_cost: Some(Decimal::from_str("2.5").unwrap()),
        max_total_output_tokens: Some(50_000),
        requested_model_id,
        reasoning_effort: None,
        temperature: None,
        batch_size: None,
        excluded_field_groups: vec![],
        auto_flip_sign: None,
        min_corr_vol: None,
        min_corr_size: None,
        max_corr_vol: None,
        max_abs_corr_vol: None,
        max_corr_size: None,
        max_abs_corr_size: None,
    }
}

fn sample_cny_schedule(model: &str) -> ModelPriceSchedule {
    ModelPriceSchedule {
        model: model.into(),
        currency: "CNY".into(),
        timezone_offset_minutes: 480,
        default_tier_name: "standard".into(),
        default_tier: PriceRates {
            input_cache_hit_per_1m: Decimal::from_str("0.5").unwrap(),
            input_cache_miss_per_1m: Decimal::from_str("2.0").unwrap(),
            output_per_1m: Decimal::from_str("8.0").unwrap(),
        },
        override_rules: vec![],
    }
}

fn table_columns(conn: &Connection, table: &str) -> Vec<(String, String, i64, Option<String>)> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info('{table}')"))
        .unwrap();
    stmt.query_map([], |r| Ok((r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn migration_prev_to_latest_sets_codex_exempt_and_provider_crud_defaults_to_approval_required() {
    let tmp = tempdir().unwrap();
    let pre_v23_version = 22_i64;
    assert!(JOBS_MIGRATIONS.len() as i64 >= 24);
    let upgraded_layout = StorageLayout::new(tmp.path().join("upgraded_home"), PathSource::Cli);
    upgraded_layout.ensure_dirs().unwrap();
    let fresh_layout = StorageLayout::new(tmp.path().join("fresh_home"), PathSource::Cli);
    fresh_layout.ensure_dirs().unwrap();
    let upgraded_path = upgraded_layout.db_path();
    let fresh_path = fresh_layout.db_path();

    {
        let conn = Store::open_at_version(&upgraded_path, pre_v23_version).unwrap();
        let cols: Vec<String> = table_columns(&conn, "llm_providers")
            .into_iter()
            .map(|(name, _, _, _)| name)
            .collect();
        assert!(
            !cols.iter().any(|c| c == "requires_approval"),
            "previous version should not yet have requires_approval column"
        );
    }

    // Upgrade from prev_version -> latest
    let upgraded_mgr = JobManager::new(JobsConfig::new(upgraded_layout)).unwrap();
    let fresh_mgr = JobManager::new(JobsConfig::new(fresh_layout)).unwrap();
    let upgraded = upgraded_mgr.store();
    let fresh = fresh_mgr.store();

    // Schema equivalence between upgraded and fresh DB
    let conn_up = Connection::open(&upgraded_path).unwrap();
    let conn_fr = Connection::open(&fresh_path).unwrap();
    assert_eq!(
        table_columns(&conn_up, "llm_providers"),
        table_columns(&conn_fr, "llm_providers")
    );
    let integrity: String = conn_up
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");

    // Existing codex_cli provider migrated to requires_approval=false; others default to true
    assert_eq!(
        upgraded.get_provider("codex").unwrap().requires_approval,
        Some(false)
    );
    for id in ["deepseek", "kimi", "volcengine"] {
        assert_eq!(
            upgraded.get_provider(id).unwrap().requires_approval,
            Some(true),
            "provider {id} should default to requires_approval=true"
        );
    }
    assert_eq!(
        fresh.get_provider("codex").unwrap().requires_approval,
        Some(false)
    );

    // Newly created providers (including new codex_cli!) default to requires_approval=true when omitted
    let new_codex = upgraded
        .create_provider(&LlmProviderInput {
            max_concurrent_requests: None,
            requires_approval: None,
            sort_order: 10,
            id: "codex-secondary".into(),
            name: "Codex Secondary".into(),
            protocol: "codex_cli".into(),
            endpoint: "codex".into(),
        })
        .unwrap();
    assert_eq!(new_codex.requires_approval, Some(true));

    let new_http = upgraded
        .create_provider(&LlmProviderInput {
            max_concurrent_requests: Some(2),
            requires_approval: Some(false),
            sort_order: 11,
            id: "custom-open".into(),
            name: "Custom Exempt".into(),
            protocol: "openai_compat".into(),
            endpoint: "https://api.example.com/v1".into(),
        })
        .unwrap();
    assert_eq!(new_http.requires_approval, Some(false));

    // Omitting requires_approval on update preserves existing value
    let mut keep_existing = new_http.input.clone();
    keep_existing.requires_approval = None;
    keep_existing.name = "Custom Exempt Renamed".into();
    let updated = upgraded
        .update_provider("custom-open", &keep_existing)
        .unwrap();
    assert_eq!(updated.requires_approval, Some(false));
    assert_eq!(updated.name, "Custom Exempt Renamed");

    // Explicitly toggling requires_approval updates immediately
    let mut toggle_on = updated.input.clone();
    toggle_on.requires_approval = Some(true);
    let toggled = upgraded.update_provider("custom-open", &toggle_on).unwrap();
    assert_eq!(toggled.requires_approval, Some(true));
}

fn create_codex_model(manager: &JobManager) -> qsuite_jobs::LlmModelRecord {
    manager
        .store()
        .create_model(&LlmModelInput {
            sort_order: 5,
            default_reasoning_effort: Some("medium".into()),
            default_temperature: None,
            default_max_tokens: Some(4096),
            default_batch_size: Some(8),
            timeout_secs: Some(120),
            max_retries: Some(1),
            provider_id: "codex".into(),
            api_model: "gpt-5-codex".into(),
            display_name: "GPT-5 Codex".into(),
            supports_temperature: false,
            supports_json_object: true,
            reasoning_efforts: vec!["low".into(), "medium".into(), "high".into()],
            pricing_source_id: None,
            schedule: ModelPriceSchedule {
                model: "gpt-5-codex".into(),
                currency: "USD".into(),
                timezone_offset_minutes: 0,
                default_tier_name: "standard".into(),
                default_tier: PriceRates {
                    input_cache_hit_per_1m: Decimal::ZERO,
                    input_cache_miss_per_1m: Decimal::ZERO,
                    output_per_1m: Decimal::ZERO,
                },
                override_rules: vec![],
            },
        })
        .unwrap()
}

#[test]
fn auto_approval_is_purely_config_driven_and_rolls_back_atomically() {
    let tmp = tempdir().unwrap();
    let (manager, _arena_id) = make_manager(tmp.path());
    let research_a = research_actor("pid-a");

    let codex_model = create_codex_model(&manager);
    let models = manager.store().list_models().unwrap();
    let deepseek_model = models
        .iter()
        .find(|m| m.provider_id == "deepseek")
        .expect("seeded deepseek model")
        .clone();

    // 1. Seeded codex provider has requires_approval=false -> auto-approved & launched in one tx,
    //    and explicit reasoning_effort + batch_size persist into jobs.config_toml.
    let mut codex_req = proposal_input("codex auto launch", Some(codex_model.id));
    codex_req.reasoning_effort = Some("high".into());
    codex_req.batch_size = Some(4);
    let auto_p = manager
        .create_llm_mining_proposal(&research_a, "alice", "a_2023", codex_req)
        .unwrap();
    assert_eq!(auto_p.status, LlmMiningProposalStatus::Approved);
    assert_eq!(auto_p.approved_model_id, Some(codex_model.id));
    assert_eq!(auto_p.effective_reasoning_effort.as_deref(), Some("high"));
    assert_eq!(auto_p.effective_batch_size, 4);
    assert_eq!(auto_p.reviewer_subject.as_deref(), Some("auto"));
    assert!(auto_p.reviewed_at.is_some());
    assert_eq!(auto_p.review_note.as_deref(), Some("auto-approved"));
    for leak in ["codex", "provider", "requires_approval", "openai_compat"] {
        assert!(
            !auto_p
                .review_note
                .as_deref()
                .unwrap_or_default()
                .contains(leak),
            "auto-approved review_note must not leak internal provider metadata ({leak})"
        );
    }
    let auto_job_id = auto_p.job_id.expect("auto-approved proposal creates job");
    assert_eq!(
        auto_p.task_id.as_deref(),
        Some(auto_job_id.to_string()).as_deref()
    );
    let auto_job = manager.store().get_job(auto_job_id).unwrap();
    assert_eq!(auto_job.max_waves, Some(1));
    assert_eq!(auto_job.reasoning_effort.as_deref(), Some("high"));
    let parsed_cfg = qsuite_mining::MineConfig::deserialize_toml(&auto_job.config_toml).unwrap();
    assert_eq!(parsed_cfg.llm.batch_size, 4);
    assert_eq!(parsed_cfg.llm.reasoning_effort.as_deref(), Some("high"));
    assert_eq!(
        manager.task(auto_job_id).unwrap().submitted_by.as_deref(),
        Some("pid-a")
    );

    // 2. Flip codex requires_approval=true -> same codex model now waits in Pending (zero hardcode!)
    let mut codex_input = manager.store().get_provider("codex").unwrap().input;
    codex_input.requires_approval = Some(true);
    manager.update_provider("codex", &codex_input).unwrap();

    let gated_codex = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("codex now gated", Some(codex_model.id)),
        )
        .unwrap();
    assert_eq!(gated_codex.status, LlmMiningProposalStatus::Pending);
    assert_eq!(gated_codex.job_id, None);
    assert_eq!(gated_codex.reviewer_subject, None);

    // 3. Flip deepseek (openai_compat!) requires_approval=false -> non-codex provider auto-launches
    //    and persists explicit temperature + batch_size into jobs.config_toml.
    let mut ds_input = manager.store().get_provider("deepseek").unwrap().input;
    ds_input.requires_approval = Some(false);
    manager.update_provider("deepseek", &ds_input).unwrap();

    let mut ds_req = proposal_input("deepseek explicit exempt", Some(deepseek_model.id));
    if deepseek_model.supports_temperature {
        ds_req.temperature = Some(0.35);
    }
    ds_req.batch_size = Some(6);
    let auto_ds = manager
        .create_llm_mining_proposal(&research_a, "alice", "a_2023", ds_req)
        .unwrap();
    assert_eq!(auto_ds.status, LlmMiningProposalStatus::Approved);
    assert_eq!(auto_ds.approved_model_id, Some(deepseek_model.id));
    assert_eq!(auto_ds.reviewer_subject.as_deref(), Some("auto"));
    assert_eq!(auto_ds.effective_batch_size, 6);
    let auto_ds_job = manager.store().get_job(auto_ds.job_id.unwrap()).unwrap();
    let ds_cfg = qsuite_mining::MineConfig::deserialize_toml(&auto_ds_job.config_toml).unwrap();
    assert_eq!(ds_cfg.llm.batch_size, 6);
    if deepseek_model.supports_temperature {
        assert_eq!(ds_cfg.llm.temperature, Some(0.35));
    }

    // 4. Omitting requested_model_id is rejected (400) even when default provider is exempt
    let missing_model_err = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("missing model exempt", None),
        )
        .unwrap_err();
    assert!(matches!(missing_model_err, JobsError::Invalid(_)));

    // 5. Atomic rollback when launch_proposal_in fails (CNY currency conversion overflow)
    let cny_provider = manager
        .create_provider(&LlmProviderInput {
            max_concurrent_requests: Some(2),
            requires_approval: Some(false),
            sort_order: 20,
            id: "cny-exempt".into(),
            name: "CNY Exempt".into(),
            protocol: "openai_compat".into(),
            endpoint: "https://cny.example.com/v1".into(),
        })
        .unwrap();
    let cny_model = manager
        .store()
        .create_model(&LlmModelInput {
            sort_order: 20,
            default_reasoning_effort: None,
            default_temperature: Some(0.5),
            default_max_tokens: Some(4096),
            default_batch_size: Some(8),
            timeout_secs: Some(60),
            max_retries: Some(1),
            provider_id: cny_provider.id.clone(),
            api_model: "cny-overflow-model".into(),
            display_name: "CNY Overflow".into(),
            supports_temperature: true,
            supports_json_object: true,
            reasoning_efforts: vec![],
            pricing_source_id: None,
            schedule: sample_cny_schedule("cny-overflow-model"),
        })
        .unwrap();
    let before_count = manager
        .list_llm_mining_proposals(&TaskActor::Admin, ListLlmMiningProposalsQuery::default())
        .unwrap()
        .len();
    let mut bad_cost = proposal_input("should rollback", Some(cny_model.id));
    bad_cost.max_total_cost = Some(Decimal::MAX);
    let err = manager
        .create_llm_mining_proposal(&research_a, "alice", "a_2023", bad_cost)
        .unwrap_err();
    assert!(matches!(err, JobsError::Invalid(_)));
    let after_count = manager
        .list_llm_mining_proposals(&TaskActor::Admin, ListLlmMiningProposalsQuery::default())
        .unwrap()
        .len();
    assert_eq!(
        before_count, after_count,
        "failed auto-launch must roll back proposal row atomically"
    );
}

#[tokio::test]
async fn research_task_visibility_cancel_boundaries_and_inactive_proposal_cancel_safeguard() {
    let tmp = tempdir().unwrap();
    let (manager, arena_id) = make_manager(tmp.path());
    let research_a = research_actor("pid-a");
    let research_b = research_actor("pid-b");

    let codex_model = create_codex_model(&manager);
    let models = manager.store().list_models().unwrap();
    let deepseek_model = models
        .iter()
        .find(|m| m.provider_id == "deepseek")
        .unwrap()
        .clone();

    // (a) Research A auto-approved proposal (codex, requires_approval=false)
    let p_a_auto = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("alice auto", Some(codex_model.id)),
        )
        .unwrap();
    let job_a_auto = p_a_auto.job_id.unwrap();

    // (b) Research B auto-approved proposal (codex, requires_approval=false)
    let p_b_auto = manager
        .create_llm_mining_proposal(
            &research_b,
            "bob",
            "a_2023",
            proposal_input("bob auto", Some(codex_model.id)),
        )
        .unwrap();
    let job_b_auto = p_b_auto.job_id.unwrap();

    // (c) Research A manually admin-approved proposal (deepseek, requires_approval=true)
    let p_a_gated = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("alice gated", Some(deepseek_model.id)),
        )
        .unwrap();
    assert_eq!(p_a_gated.status, LlmMiningProposalStatus::Pending);
    let p_a_gated = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            p_a_gated.id,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap();
    let job_a_gated = p_a_gated.job_id.unwrap();

    // (d) Admin direct mining job on the exempt codex provider (submitted_by=None, no proposal)
    let admin_job = manager
        .submit_mining_job(SubmitMiningJobRequest {
            mining_arena_id: arena_id,
            model_id: codex_model.id,
            title: Some("admin direct codex job".into()),
            config_toml: Some("[llm]\n".into()),
            config_path: None,
            extra_prompt: None,
            cost_policy: CostPolicy {
                max_cost_per_factor: None,
                window_secs: 3600,
                max_total_cost: None,
                max_total_output_tokens: None,
            },
        })
        .unwrap();

    // Task list visibility for Research A: ONLY job_a_auto
    let page_a = manager
        .task_page_for(
            &research_a,
            &BTreeMap::from([("kind".into(), "mining".into())]),
        )
        .unwrap();
    assert_eq!(page_a.total, 1);
    assert_eq!(page_a.items.len(), 1);
    assert_eq!(page_a.items[0].task_id, job_a_auto);
    assert_eq!(page_a.items[0].kind, TaskKind::Mining);
    assert_eq!(page_a.items[0].allowed_actions, vec![TaskAction::Cancel]);
    assert!(page_a.items[0].llm_cost.is_none());
    assert!(page_a.items[0].llm_input_tokens.is_none());

    // ReadOnly sees NO mining tasks
    let page_ro = manager
        .task_page_for(
            &TaskActor::ReadOnly,
            &BTreeMap::from([("kind".into(), "mining".into())]),
        )
        .unwrap();
    assert_eq!(page_ro.total, 0);
    assert!(page_ro.items.is_empty());

    // Task detail, events, logs for Research A
    let view_a = manager.task_view_for(&research_a, job_a_auto).unwrap();
    assert_eq!(view_a.allowed_actions, vec![TaskAction::Cancel]);
    assert!(view_a.llm_cost_usd.is_none());
    let _events_a = manager
        .task_event_page_for(&research_a, job_a_auto, &BTreeMap::new())
        .unwrap();
    let _logs_a = manager
        .read_task_logs(&research_a, job_a_auto, 0, 4096)
        .await
        .unwrap();

    // Research A cannot view or read events of (b), (c), or (d)
    for forbidden_id in [job_b_auto, job_a_gated, admin_job.id] {
        assert!(matches!(
            manager.task_view_for(&research_a, forbidden_id),
            Err(JobsError::NotFound(_))
        ));
        assert!(matches!(
            manager.task_event_page_for(&research_a, forbidden_id, &BTreeMap::new()),
            Err(JobsError::NotFound(_))
        ));
        assert!(matches!(
            manager.task_command_for(
                &research_a,
                forbidden_id,
                "cancel",
                &json!({"expected_state_version": 1})
            ),
            Err(JobsError::NotFound(_))
        ));
    }

    // Research A cannot execute non-cancel actions on own auto-approved mining task
    assert!(matches!(
        manager.task_command_for(
            &research_a,
            job_a_auto,
            "pause",
            &json!({"expected_state_version": view_a.state_version})
        ),
        Err(JobsError::Forbidden(_))
    ));

    // Research A CAN cancel own auto-approved mining task via unified task command
    let cancelled_a = manager
        .task_command_for(
            &research_a,
            job_a_auto,
            "cancel",
            &json!({"expected_state_version": view_a.state_version}),
        )
        .unwrap();
    assert_eq!(cancelled_a.status, TaskStatus::Cancelled);
    assert_eq!(cancelled_a.stop_reason.as_deref(), Some("user_stopped"));

    // Research A CAN still stop own manually-approved proposal (c) via proposal cancel,
    // AND an inactive running task (not in active runner map) is finalized to Cancelled (not stuck in Cancelling).
    manager
        .db_pool()
        .write_tx(move |tx| {
            tx.execute(
                "UPDATE tasks SET status = 'running', started_at = updated_at WHERE task_id = ?1",
                [job_a_gated],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    assert!(matches!(
        manager.cancel_llm_mining_proposal(&research_b, p_a_gated.id),
        Err(JobsError::NotFound(_))
    ));
    let cancelled_p = manager
        .cancel_llm_mining_proposal(&research_a, p_a_gated.id)
        .unwrap();
    assert_eq!(cancelled_p.status, LlmMiningProposalStatus::Cancelled);
    assert_eq!(
        cancelled_p.job_progress.as_ref().map(|p| p.job_status),
        Some(JobStatus::Cancelled)
    );
    assert_eq!(
        manager.task(job_a_gated).unwrap().status,
        TaskStatus::Cancelled
    );
}

#[test]
fn write_lock_toctou_cleared_api_key_rejects_with_400_and_zero_side_effects() {
    let tmp = tempdir().unwrap();
    let config_path = tmp.path().join("qsuited.toml");
    std::fs::write(
        &config_path,
        "[llm.api_keys]\ndeepseek = \"initial-live-key\"\n",
    )
    .unwrap();
    let mut layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.config_path = Some(config_path.clone());
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "race_arena",
            description: "race test arena",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2018-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();

    // Mark deepseek as requires_approval=false so propose triggers immediate auto-launch.
    let mut ds = manager.store().get_provider("deepseek").unwrap().input;
    ds.requires_approval = Some(false);
    manager.update_provider("deepseek", &ds).unwrap();
    let deepseek_model_id = manager
        .store()
        .list_models()
        .unwrap()
        .into_iter()
        .find(|m| m.provider_id == "deepseek")
        .unwrap()
        .id;

    // Hold SQLite IMMEDIATE write lock on a separate connection while propose blocks waiting.
    let mut lock_conn = Connection::open(layout.db_path()).unwrap();
    let tx = lock_conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();

    let research_a = research_actor("pid-race");
    let mgr_bg = manager.clone();
    let handle = std::thread::spawn(move || {
        mgr_bg.create_llm_mining_proposal(
            &research_a,
            "alice",
            "race_arena",
            proposal_input("toctou cleared key", Some(deepseek_model_id)),
        )
    });

    // Wait briefly so propose is queued on the write lock, then clear the API key before releasing lock.
    std::thread::sleep(std::time::Duration::from_millis(80));
    std::fs::write(&config_path, "[llm.api_keys]\ndeepseek = \"\"\n").unwrap();
    tx.commit().unwrap();

    let err = handle.join().unwrap().unwrap_err();
    assert!(
        matches!(err, JobsError::Invalid(ref msg) if msg.contains("is unavailable") && !msg.contains("deepseek") && !msg.contains("[llm.api_keys]")),
        "expected sanitized Invalid (400) when API key is cleared under write lock, got: {err:?}"
    );
    assert!(
        manager
            .list_llm_mining_proposals(&TaskActor::Admin, ListLlmMiningProposalsQuery::default())
            .unwrap()
            .is_empty(),
        "failed auto-launch must leave zero proposal rows"
    );
    assert!(
        manager
            .store()
            .list_jobs_filtered(
                None,
                qsuite_jobs::JobSortField::Id,
                None,
                Decimal::from(7),
                50,
                0
            )
            .unwrap()
            .is_empty(),
        "failed auto-launch must leave zero job rows"
    );

    // Manual approval path: create pending proposal while key is configured, then clear key and
    // verify approve rejects in write_tx and keeps proposal pending.
    ds.requires_approval = Some(true);
    manager.update_provider("deepseek", &ds).unwrap();
    std::fs::write(
        &config_path,
        "[llm.api_keys]\ndeepseek = \"restored-live-key\"\n",
    )
    .unwrap();
    let pending = manager
        .create_llm_mining_proposal(
            &research_actor("pid-race"),
            "alice",
            "race_arena",
            proposal_input("manual approve missing key", Some(deepseek_model_id)),
        )
        .unwrap();
    assert_eq!(pending.status, LlmMiningProposalStatus::Pending);
    std::fs::write(&config_path, "[llm.api_keys]\ndeepseek = \"\"\n").unwrap();
    let approve_err = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            pending.id,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap_err();
    assert!(matches!(approve_err, JobsError::Invalid(_)));
    assert_eq!(
        manager
            .get_llm_mining_proposal(&TaskActor::Admin, pending.id)
            .unwrap()
            .status,
        LlmMiningProposalStatus::Pending
    );

    // Deleting a model before propose also returns Invalid (400) with zero side effects.
    let deleted_err = manager
        .create_llm_mining_proposal(
            &research_actor("pid-race"),
            "alice",
            "race_arena",
            proposal_input("missing model", Some(999_999)),
        )
        .unwrap_err();
    assert!(matches!(deleted_err, JobsError::Invalid(_)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_task_event_reads_do_not_deadlock_pool_and_live_daemon_finalizes_orphan_running_task()
 {
    let tmp = tempdir().unwrap();
    let (manager, _arena_id) = make_manager(tmp.path());
    let research_a = research_actor("pid-a");
    let codex_model = create_codex_model(&manager);

    let p1 = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("concurrent events target", Some(codex_model.id)),
        )
        .unwrap();
    let job_id_1 = p1.job_id.unwrap();

    // 1. 32 concurrent calls to task_event_page_for (> 4 read pool connections) must never deadlock,
    //    and a follow-up serial task_page_for must succeed immediately.
    let mut handles = Vec::new();
    for _ in 0..32 {
        let mgr = manager.clone();
        let actor = research_a.clone();
        handles.push(tokio::task::spawn_blocking(move || {
            mgr.task_event_page_for(&actor, job_id_1, &BTreeMap::new())
        }));
    }
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for h in handles {
            h.await.unwrap().unwrap();
        }
    })
    .await
    .expect("32 concurrent task_event_page_for calls must not deadlock read pool");

    let list_after = manager
        .task_page_for(
            &research_a,
            &BTreeMap::from([("kind".into(), "mining".into())]),
        )
        .unwrap();
    assert_eq!(list_after.total, 1);

    // 2. Start a LIVE daemon scheduler (which holds inner.scheduler lock for its entire lifetime!),
    //    inject true orphan `running` tasks (no entry in `active`), and verify cancelling them
    //    via BOTH unified /tasks/{id}/cancel and proposal cancel immediately converges to `cancelled`
    //    (never stuck in `cancelling`).
    let p2 = manager
        .create_llm_mining_proposal(
            &research_a,
            "alice",
            "a_2023",
            proposal_input("second orphan", Some(codex_model.id)),
        )
        .unwrap();
    let job_id_2 = p2.job_id.unwrap();
    // Mark job_id_1 as `cancelling` (and job_id_2 as `cancelled`) before starting the daemon:
    // `recover_running_jobs()` transitions `cancelling -> cancelled` without leaving it claimable,
    // giving us a deterministic barrier proving startup recovery has completed before we inject
    // orphan `running` tasks.
    manager
        .db_pool()
        .write_tx(move |tx| {
            tx.execute(
                "UPDATE tasks SET status = 'cancelling' WHERE task_id = ?1",
                [job_id_1],
            )?;
            tx.execute(
                "UPDATE tasks SET status = 'cancelled', finished_at = updated_at WHERE task_id = ?1",
                [job_id_2],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let sched_mgr = manager.clone();
    let sched_handle = tokio::spawn(async move { sched_mgr.run_scheduler(shutdown_rx).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !manager.is_scheduler_running()
            || manager.task(job_id_1).unwrap().status != TaskStatus::Cancelled
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("daemon scheduler should start and finish startup recovery");

    // Inject orphan `running` state for job_id_1 while daemon is live (not in active runner map).
    manager
        .db_pool()
        .write_tx(move |tx| {
            tx.execute(
                "UPDATE tasks SET status = 'running', started_at = updated_at, finished_at = NULL, state_version = state_version + 1 WHERE task_id = ?1",
                [job_id_1],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    let view_orphan = manager.task_view_for(&research_a, job_id_1).unwrap();
    assert_eq!(view_orphan.status, TaskStatus::Running);

    let cancelled_orphan = manager
        .task_command_for(
            &research_a,
            job_id_1,
            "cancel",
            &json!({"expected_state_version": view_orphan.state_version}),
        )
        .unwrap();
    assert_eq!(
        cancelled_orphan.status,
        TaskStatus::Cancelled,
        "orphan running task cancelled under live daemon must finalize to Cancelled, not stay Cancelling"
    );

    // Also verify cancel_llm_mining_proposal on orphan running job_id_2 under live daemon.
    manager
        .db_pool()
        .write_tx(move |tx| {
            tx.execute(
                "UPDATE tasks SET status = 'running', started_at = updated_at, finished_at = NULL, state_version = state_version + 1 WHERE task_id = ?1",
                [job_id_2],
            )?;
            Ok::<_, JobsError>(())
        })
        .unwrap();
    let cancelled_p2 = manager
        .cancel_llm_mining_proposal(&research_a, p2.id)
        .unwrap();
    assert_eq!(cancelled_p2.status, LlmMiningProposalStatus::Cancelled);
    assert_eq!(
        cancelled_p2.job_progress.as_ref().map(|p| p.job_status),
        Some(JobStatus::Cancelled)
    );
    assert_eq!(
        manager.task(job_id_2).unwrap().status,
        TaskStatus::Cancelled
    );

    let _ = shutdown_tx.send(true);
    let _ = tokio::time::timeout(std::time::Duration::from_secs(5), sched_handle).await;
}
