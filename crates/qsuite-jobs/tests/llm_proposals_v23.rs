use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_jobs::{
    ApproveLlmMiningProposalInput, JobManager, JobsConfig, LlmMiningProposalStatus, Store,
    TaskActor, store::initialize_shared_database,
};
use qsuite_storage::{PathSource, StorageLayout, sqlite};
use rusqlite::params;
use tempfile::tempdir;

#[test]
fn jobs_v22_to_v23_to_v24_migrates_codex_exempt_and_legacy_pending_proposal() {
    let dir = tempdir().unwrap();
    let home = dir.path().join("home");
    let layout = StorageLayout::new(home.clone(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let db_path = layout.db_path();

    // 1. Open at jobs v22 (before v23 requires_approval and v24 proposal model params).
    let mut conn = Store::open_at_version(&db_path, 22).unwrap();
    // Ensure factor tables exist for arena foreign key.
    qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap();
    conn.execute(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description,
            universe, benchmark, min_list_days, neutralize, exec_price,
            start_date, end_date, status, created_at, updated_at
         ) VALUES (
            1, 'cn_a', '1d', 0.0, 'legacy_arena', '',
            'all-stock', '000300.SH', 60, 'industry', 'open',
            '2020-01-01', '2023-12-31', 'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
         )",
        [],
    )
    .unwrap();
    // Seed a legacy v22 pending proposal with requested_model_id = NULL.
    conn.execute(
        "INSERT INTO llm_mining_proposals(
            id, mining_arena_id, status, submitted_by, submitted_by_subject,
            title, topic, max_candidates, requested_model_id, created_at, updated_at
         ) VALUES (
            7, 1, 'pending', 'pid-legacy', 'legacy-user',
            'Legacy v22 Proposal', 'legacy topic before v24', 24, NULL,
            '2026-01-02T00:00:00Z', '2026-01-02T00:00:00Z'
         )",
        [],
    )
    .unwrap();
    drop(conn);

    // 2. Step-upgrade v22 -> v23 first: verify codex_cli provider receives requires_approval=0
    //    while others default to 1, and v24 columns are not yet present.
    {
        let conn_v23 = Store::open_at_version(&db_path, 23).unwrap();
        let codex_req: i64 = conn_v23
            .query_row(
                "SELECT requires_approval FROM llm_providers WHERE id = 'codex'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let deepseek_req: i64 = conn_v23
            .query_row(
                "SELECT requires_approval FROM llm_providers WHERE id = 'deepseek'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            codex_req, 0,
            "v23 must set existing codex_cli to requires_approval=0"
        );
        assert_eq!(
            deepseek_req, 1,
            "v23 must default non-codex providers to requires_approval=1"
        );
        let has_batch_size: bool = conn_v23
            .prepare(
                "SELECT 1 FROM pragma_table_info('llm_mining_proposals') WHERE name = 'batch_size'",
            )
            .unwrap()
            .exists([])
            .unwrap();
        assert!(
            !has_batch_size,
            "v23 must not yet contain v24 proposal param columns"
        );
    }

    // 3. Step-upgrade v23 -> v24 (latest) via formal shared initializer and check new columns,
    //    constraints, and preserved v23 requires_approval values.
    let mut upgraded = sqlite::open_foreign_keys_connection(&db_path).unwrap();
    initialize_shared_database(&mut upgraded, None, true).unwrap();
    let codex_req_after: i64 = upgraded
        .query_row(
            "SELECT requires_approval FROM llm_providers WHERE id = 'codex'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        codex_req_after, 0,
        "v24 upgrade must preserve codex requires_approval=0"
    );
    let (effort, temp, bs, explicit): (Option<String>, Option<f64>, Option<i64>, i64) = upgraded
        .query_row(
            "SELECT reasoning_effort, temperature, batch_size, model_explicit
             FROM llm_mining_proposals WHERE id = 7",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(effort, None);
    assert_eq!(temp, None);
    assert_eq!(bs, None);
    assert_eq!(explicit, 0, "legacy v22 rows must default model_explicit=0");

    // Verify SQLite CHECK constraints on v24 columns reject out-of-range writes.
    assert!(
        upgraded
            .execute(
                "UPDATE llm_mining_proposals SET temperature = 2.5 WHERE id = 7",
                params![],
            )
            .is_err()
    );
    assert!(
        upgraded
            .execute(
                "UPDATE llm_mining_proposals SET batch_size = 0 WHERE id = 7",
                params![],
            )
            .is_err()
    );
    assert!(
        upgraded
            .execute(
                "UPDATE llm_mining_proposals SET batch_size = 129 WHERE id = 7",
                params![],
            )
            .is_err()
    );
    drop(upgraded);

    // 4. Open JobManager with deepseek key configured; legacy pending proposal smoothly displays
    //    default model info and approves with zero overrides.
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();

    let fetched = manager
        .get_llm_mining_proposal(
            &TaskActor::Research {
                principal_id: "pid-legacy".into(),
            },
            7,
        )
        .unwrap();
    assert_eq!(fetched.status, LlmMiningProposalStatus::Pending);
    assert_eq!(fetched.requested_model_id, None);
    assert!(
        fetched.requested_model_display_name.is_some(),
        "legacy pending proposal should echo default model display name"
    );
    assert!(fetched.requested_provider_name.is_some());
    assert!(fetched.effective_batch_size >= 1);

    let approved = manager
        .approve_llm_mining_proposal(
            &TaskActor::Admin,
            "admin",
            7,
            ApproveLlmMiningProposalInput::default(),
        )
        .unwrap();
    assert_eq!(approved.status, LlmMiningProposalStatus::Approved);
    assert!(approved.approved_model_id.is_some());
    assert!(approved.approved_model_display_name.is_some());
    assert!(approved.job_id.is_some());

    // Sanity: creating a fresh arena on upgraded DB works as usual.
    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "post_v23_arena",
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
    assert_eq!(arena.name, "post_v23_arena");
}
