use qsuite_factor_service::{CreateMiningArenaInput, MiningArenaStatus, UpdateMiningArenaInput};
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, CreateLlmMiningProposalInput, JOBS_MIGRATIONS, JobManager,
    JobsConfig, LlmMiningProposalStatus, Store, TaskActor, store::initialize_shared_database,
};
use qsuite_storage::{PathSource, StorageLayout, sqlite};
use rusqlite::params;
use tempfile::tempdir;

fn guarded_input(topic: &str, model_id: i64) -> CreateLlmMiningProposalInput {
    CreateLlmMiningProposalInput {
        title: Some("Guarded Proposal".into()),
        topic: topic.into(),
        preferred_field_groups: vec!["ohlcv".into()],
        excluded_field_groups: vec!["fundamental".into(), "ownership".into()],
        guidance_notes: Some("strict guards".into()),
        max_two_sided_turnover: Some(0.5),
        max_ast_nodes: Some(24),
        max_ast_depth: Some(5),
        auto_flip_sign: Some(false),
        min_corr_vol: Some(-0.15),
        min_corr_size: Some(-0.25),
        max_corr_vol: None,
        max_abs_corr_vol: None,
        max_corr_size: None,
        max_abs_corr_size: None,
        max_candidates: 16,
        max_rounds: Some(2),
        max_total_cost: None,
        max_total_output_tokens: None,
        requested_model_id: Some(model_id),
        reasoning_effort: None,
        temperature: None,
        batch_size: None,
    }
}

#[test]
fn jobs_v24_to_v25_upgrade_and_check_constraints() {
    let dir = tempdir().unwrap();
    let home = dir.path().join("home");
    let layout = StorageLayout::new(home.clone(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let db_path = layout.db_path();

    // Verify incremental open_at_version 1..=latest succeeds cleanly.
    let latest = JOBS_MIGRATIONS.len() as i64;
    assert!(latest >= 25);
    let step_db = dir.path().join("step_upgrade.db");
    for v in 1..=latest {
        let conn = Store::open_at_version(&step_db, v).unwrap();
        drop(conn);
    }

    // Seed a v24 database with a pending proposal, then upgrade to v25.
    let mut conn = Store::open_at_version(&db_path, 24).unwrap();
    qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
         ) VALUES (
            1, 'cn_a', '1d', 0.0, 'v24_arena', '',
            'all-stock', '000300.SH', 60, 'industry', 'open',
            '2020-01-01', '2023-12-31', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
         )",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO llm_mining_proposals(
            id, mining_arena_id, status, submitted_by, submitted_by_subject,
            title, topic, max_candidates, requested_model_id, model_explicit, created_at, updated_at
         ) VALUES (
            9, 1, 'pending', 'pid-v24', 'v24-user',
            'Legacy v24', 'legacy topic', 24, 1, 1,
            '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'
         )",
        [],
    )
    .unwrap();
    let has_v25_before: bool = conn
        .prepare(
            "SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = 'min_corr_vol'",
        )
        .unwrap()
        .exists([])
        .unwrap();
    assert!(!has_v25_before, "v24 must not yet have v25 columns");
    drop(conn);

    // Upgrade via formal initializer.
    let mut upgraded = sqlite::open_foreign_keys_connection(&db_path).unwrap();
    initialize_shared_database(&mut upgraded, None, true).unwrap();

    let (ex_json, flip, vol, size): (Option<String>, Option<i64>, Option<f64>, Option<f64>) =
        upgraded
            .query_row(
                "SELECT excluded_field_groups_json, auto_flip_sign, min_corr_vol, min_corr_size
                 FROM llm_mining_proposals WHERE id = 9",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
    assert_eq!(ex_json, None);
    assert_eq!(flip, None);
    assert_eq!(vol, None);
    assert_eq!(size, None);

    // SQLite CHECK constraints reject invalid values on all 3 constrained columns.
    for sql in [
        "UPDATE llm_mining_proposals SET auto_flip_sign = 2 WHERE id = 9",
        "UPDATE llm_mining_proposals SET auto_flip_sign = -1 WHERE id = 9",
        "UPDATE llm_mining_proposals SET min_corr_vol = 1.01 WHERE id = 9",
        "UPDATE llm_mining_proposals SET min_corr_vol = -1.01 WHERE id = 9",
        "UPDATE llm_mining_proposals SET min_corr_size = 1.5 WHERE id = 9",
        "UPDATE llm_mining_proposals SET min_corr_size = -1.5 WHERE id = 9",
    ] {
        assert!(
            upgraded.execute(sql, params![]).is_err(),
            "expected CHECK constraint error for: {sql}"
        );
    }
    drop(upgraded);

    // Legacy v24 proposal loads cleanly through JobManager with defaults intact.
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();
    let rec = manager
        .get_llm_mining_proposal(&TaskActor::Admin, 9)
        .unwrap();
    assert!(rec.excluded_field_groups.is_empty());
    assert_eq!(rec.auto_flip_sign, None);
    assert!(rec.effective_auto_flip_sign);
    assert_eq!(rec.min_corr_vol, None);
    assert_eq!(rec.min_corr_size, None);
    assert_eq!(rec.effective_min_corr_vol, None);
    assert_eq!(rec.effective_min_corr_size, None);
}

#[test]
fn proposal_guards_validation_synthesis_monotonicity_and_cross_market_rules() {
    let dir = tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();

    // Create 3 arenas: CnA stock, CnA ETF, and Crypto (plus archive a second crypto arena).
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "stock_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "etf_arena",
            description: "",
            universe: "all-etf",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();
    let crypto_arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_arena",
            description: "",
            universe: "BTCUSDT.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2022-01-01",
            end_date: "2023-12-31",
            ..Default::default()
        })
        .unwrap();
    manager
        .factor_service()
        .update_mining_arena(
            &crypto_arena.id.to_string(),
            UpdateMiningArenaInput {
                status: Some(MiningArenaStatus::Archived),
                ..Default::default()
            },
        )
        .unwrap();

    let model_id = manager
        .list_available_llm_models()
        .unwrap()
        .into_iter()
        .find(|m| m.provider_id == "deepseek")
        .unwrap()
        .id;
    let research = TaskActor::Research {
        principal_id: "r1".into(),
    };

    // 1. Overlapping preferred & excluded groups rejected.
    let mut overlap = guarded_input("overlap", model_id);
    overlap.excluded_field_groups = vec!["ohlcv".into()];
    let err = manager
        .create_llm_mining_proposal(&research, "r1", "stock_arena", overlap)
        .unwrap_err()
        .to_string();
    assert!(err.contains("overlap"), "{err}");

    // 2. Out-of-range style floors rejected.
    let mut bad_vol = guarded_input("bad_vol", model_id);
    bad_vol.min_corr_vol = Some(1.5);
    assert!(
        manager
            .create_llm_mining_proposal(&research, "r1", "stock_arena", bad_vol)
            .is_err()
    );

    let mut bad_size = guarded_input("bad_size", model_id);
    bad_size.min_corr_size = Some(-1.5);
    assert!(
        manager
            .create_llm_mining_proposal(&research, "r1", "stock_arena", bad_size)
            .is_err()
    );

    // 3. Cross-market validation MUST fire BEFORE archived-arena Conflict!
    let crypto_err = manager
        .create_llm_mining_proposal(
            &research,
            "r1",
            "crypto_arena",
            guarded_input("c", model_id),
        )
        .unwrap_err();
    assert!(
        matches!(crypto_err, qsuite_jobs::JobsError::Invalid(_)),
        "expected Invalid before archived Conflict, got: {crypto_err:?}"
    );
    assert!(crypto_err.to_string().contains("min_corr_vol"));
    assert!(crypto_err.to_string().contains("min_corr_size"));

    // 4. all-etf rejects min_corr_size, accepts min_corr_vol.
    let etf_err = manager
        .create_llm_mining_proposal(&research, "r1", "etf_arena", guarded_input("e1", model_id))
        .unwrap_err();
    assert!(etf_err.to_string().contains("min_corr_size"), "{etf_err}");

    let mut etf_ok = guarded_input("e2", model_id);
    etf_ok.min_corr_size = None;
    let etf_rec = manager
        .create_llm_mining_proposal(&research, "r1", "etf_arena", etf_ok)
        .unwrap();
    assert_eq!(etf_rec.effective_min_corr_vol, Some(-0.15));
    assert_eq!(etf_rec.effective_min_corr_size, None);

    // 5. Full guarded proposal on CnA stock arena: create -> approve -> inspect jobs.config_toml + echo.
    let unguarded = CreateLlmMiningProposalInput {
        excluded_field_groups: vec![],
        auto_flip_sign: None,
        min_corr_vol: None,
        min_corr_size: None,
        ..guarded_input("compare", model_id)
    };
    let rec_plain = manager
        .create_llm_mining_proposal(&research, "r1", "stock_arena", unguarded)
        .unwrap();
    let rec_guarded = manager
        .create_llm_mining_proposal(
            &research,
            "r1",
            "stock_arena",
            guarded_input("compare", model_id),
        )
        .unwrap();
    assert_ne!(
        rec_plain.effective_config_hash, rec_guarded.effective_config_hash,
        "guard fields must participate in effective_config_hash"
    );
    assert_eq!(
        rec_guarded.excluded_field_groups,
        vec!["fundamental", "ownership"]
    );
    assert_eq!(rec_guarded.auto_flip_sign, Some(false));
    assert!(!rec_guarded.effective_auto_flip_sign);
    assert_eq!(rec_guarded.effective_min_corr_vol, Some(-0.15));
    assert_eq!(rec_guarded.effective_min_corr_size, Some(-0.25));

    let approved = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            rec_guarded.id,
            ApproveLlmMiningProposalInput {
                review_note: Some("approved with guards".into()),
                expected_config_hash: Some(rec_guarded.effective_config_hash.clone()),
            },
        )
        .unwrap();
    assert_eq!(approved.status, LlmMiningProposalStatus::Approved);
    assert!(!approved.effective_auto_flip_sign);
    assert_eq!(approved.effective_min_corr_vol, Some(-0.15));
    assert_eq!(approved.effective_min_corr_size, Some(-0.25));
    assert_eq!(
        approved.excluded_field_groups,
        vec!["fundamental", "ownership"]
    );

    let job = manager.store().get_job(approved.job_id.unwrap()).unwrap();
    let parsed = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    assert_eq!(
        parsed.llm.exclude_field_groups,
        vec!["fundamental", "ownership"]
    );
    assert!(!parsed.quality_gate.auto_flip_sign);
    assert_eq!(parsed.style_gate.min_corr_vol, Some(-0.15));
    assert_eq!(parsed.style_gate.min_corr_size, Some(-0.25));
    let extra = parsed.llm.extra_prompt.as_deref().unwrap();
    assert!(extra.contains("Excluded field groups"));
    assert!(extra.contains("auto_flip_sign = false"));
    assert!(extra.contains("corr_vol >= -0.15"));
    assert!(extra.contains("corr_size >= -0.25"));
}

#[test]
fn manual_proposal_validates_synthesized_site_default_style_gate_before_insert() {
    let dir = tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();

    for (name, market, universe, neut, bar_interval) in [
        ("stock_site", "cn_a", "all-stock", "industry", "1d"),
        ("etf_site", "cn_a", "all-etf", "none", "1d"),
        ("crypto_site", "crypto", "BTCUSDT.BINANCE", "none", "1h"),
    ] {
        let (benchmark, min_list_days) = if market == "crypto" {
            ("BTCUSDT.BINANCE", 0)
        } else {
            ("000300.SH", 60)
        };
        manager
            .factor_service()
            .create_mining_arena(CreateMiningArenaInput {
                market,
                bar_interval,
                fee_bps: 0.0,
                name,
                description: "",
                universe,
                benchmark,
                min_list_days,
                neutralize: neut,
                exec_price: "open",
                start_date: "2022-01-01",
                end_date: "2023-12-31",
                ..Default::default()
            })
            .unwrap();
    }

    // Configure site MiningDefaults with a style_gate containing min_corr_vol + min_corr_size.
    let mut defaults = manager.store().mining_defaults().unwrap();
    defaults
        .config_toml
        .push_str("\n[style_gate]\nmin_corr_vol = 0.1234\nmin_corr_size = -0.0567\n");
    manager.update_mining_defaults(defaults).unwrap();

    let model_id = manager
        .list_available_llm_models()
        .unwrap()
        .into_iter()
        .find(|m| m.provider_id == "deepseek" && m.requires_approval)
        .unwrap()
        .id;
    let research = TaskActor::Research {
        principal_id: "r-site".into(),
    };

    // Plain proposal (no proposal-level style fields) on all-etf and crypto MUST fail BEFORE
    // insert with Invalid (400) and leave ZERO persisted rows in llm_mining_proposals!
    for arena_name in ["etf_site", "crypto_site"] {
        let plain = CreateLlmMiningProposalInput {
            excluded_field_groups: vec![],
            auto_flip_sign: None,
            min_corr_vol: None,
            min_corr_size: None,
            ..guarded_input("inherit site style_gate", model_id)
        };
        let err = manager
            .create_llm_mining_proposal(&research, "r-site", arena_name, plain)
            .unwrap_err();
        assert!(
            matches!(err, qsuite_jobs::JobsError::Invalid(_)),
            "{arena_name} expected Invalid, got: {err:?}"
        );
    }
    let persisted = manager
        .list_llm_mining_proposals(&TaskActor::Admin, Default::default())
        .unwrap();
    assert!(
        persisted.is_empty(),
        "rejected manual proposals must persist zero rows: {persisted:?}"
    );

    // Same plain proposal on CnA all-stock succeeds, inherits site style_gate monotonically,
    // and formats exact 4-decimal thresholds in the synthesized prompt.
    let plain_stock = CreateLlmMiningProposalInput {
        excluded_field_groups: vec![],
        auto_flip_sign: None,
        min_corr_vol: None,
        min_corr_size: None,
        ..guarded_input("inherit site style_gate on stock", model_id)
    };
    let rec = manager
        .create_llm_mining_proposal(&research, "r-site", "stock_site", plain_stock)
        .unwrap();
    assert_eq!(rec.status, LlmMiningProposalStatus::Pending);
    assert_eq!(rec.effective_min_corr_vol, Some(0.1234));
    assert_eq!(rec.effective_min_corr_size, Some(-0.0567));
    let approved = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            rec.id,
            ApproveLlmMiningProposalInput {
                review_note: None,
                expected_config_hash: Some(rec.effective_config_hash.clone()),
            },
        )
        .unwrap();
    let job = manager.store().get_job(approved.job_id.unwrap()).unwrap();
    let parsed = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    let extra = parsed.llm.extra_prompt.as_deref().unwrap();
    assert!(extra.contains("corr_vol >= 0.1234"), "{extra}");
    assert!(extra.contains("corr_size >= -0.0567"), "{extra}");
}
