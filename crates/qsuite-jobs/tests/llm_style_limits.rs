use qsuite_factor_service::CreateMiningArenaInput;
use qsuite_jobs::{JOBS_MIGRATIONS, JobManager, JobsConfig, JobsError, Store};
use qsuite_mining::MineConfig;
use qsuite_storage::{PathSource, StorageLayout};
use serde_json::json;
use tempfile::tempdir;

#[test]
fn proposal_migration_preserves_existing_floors_and_checks_new_caps() {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("jobs.db");
    let mut db = Store::open_at_version(&path, 27).unwrap();
    qsuite_factor_service::migrate_factor_schema(&mut db).unwrap();
    db.execute_batch(
        "INSERT INTO mining_arenas(
            id, market, bar_interval, fee_bps, name, description, universe, benchmark,
            min_list_days, neutralize, exec_price, start_date, end_date, status, created_at, updated_at
        ) VALUES (1, 'cn_a', '1d', 0, 'legacy', '', 'all-stock', '000300.SH', 60, 'industry',
            'open', '2020-01-01', '2023-12-31', 'active', '2024-01-01', '2024-01-01');
        INSERT INTO llm_mining_proposals(
            id, mining_arena_id, status, submitted_by_subject, topic, max_candidates,
            min_corr_vol, min_corr_size, created_at, updated_at
        ) VALUES (5, 1, 'pending', 'analyst', 'style', 24, -0.15, -0.2, '2024-01-01', '2024-01-01');"
    ).unwrap();
    drop(db);
    let db = Store::open_at_version(&path, JOBS_MIGRATIONS.len() as i64).unwrap();
    let values: Vec<Option<f64>> = db
        .query_row(
            "SELECT min_corr_vol, min_corr_size, max_corr_vol, max_corr_size, max_abs_corr_vol,
         max_abs_corr_size FROM llm_mining_proposals WHERE id = 5",
            [],
            |row| (0..6).map(|i| row.get(i)).collect(),
        )
        .unwrap();
    assert_eq!(values, [Some(-0.15), Some(-0.2), None, None, None, None]);
    for change in [
        "max_corr_vol = 1.1",
        "max_corr_size = -0.3",
        "max_abs_corr_vol = -0.1",
        "max_abs_corr_size = 1.1",
        "max_corr_vol = -0.1, max_abs_corr_vol = 0.04",
    ] {
        assert!(
            db.execute(
                &format!("UPDATE llm_mining_proposals SET {change} WHERE id = 5"),
                []
            )
            .is_err(),
            "{change}"
        );
    }
    assert_eq!(db.execute("UPDATE llm_mining_proposals SET max_corr_vol = -0.15, max_abs_corr_vol = 0.15 WHERE id = 5", []).unwrap(), 1);
}

#[test]
fn ordinary_submission_intersects_explicit_toml_with_site_and_arena() {
    let dir = tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys.insert("deepseek".into(), "mock".into());
    let manager = JobManager::new(cfg).unwrap();
    let arena = manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            name: "ordinary",
            market: "cn_a",
            bar_interval: "1d",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2022-01-01",
            end_date: "2023-12-31",
            max_corr_vol: Some(0.12),
            max_abs_corr_size: Some(0.25),
            ..Default::default()
        })
        .unwrap();
    let mut defaults = manager.store().mining_defaults().unwrap();
    defaults
        .config_toml
        .push_str("\n[style_gate]\nmax_corr_size = 0.2\nmin_corr_vol = -0.1\n");
    manager.update_mining_defaults(defaults).unwrap();
    let submit = |style: &str| {
        manager.submit_mining_job(
            serde_json::from_value(json!({
                "mining_arena_id": arena.id, "model_id": 1,
                "config_toml": format!("[llm]\n[style_gate]\n{style}"),
            }))
            .unwrap(),
        )
    };
    for invalid in [
        "max_corr_vol = -0.2",
        "max_abs_corr_size = 1.01",
        "max_corr_size = nan",
        "max_corr_size = 1.1",
    ] {
        assert!(
            matches!(submit(invalid), Err(JobsError::Invalid(_))),
            "{invalid}"
        );
    }
    let job = submit(
        "min_corr_vol = -0.3\nmax_corr_vol = 0.5\nmax_corr_size = 0.6\nmax_abs_corr_size = 0.15",
    )
    .unwrap();
    let style = MineConfig::deserialize_toml(&job.config_toml)
        .unwrap()
        .style_gate;
    assert_eq!(style.min_corr_vol, Some(-0.1));
    assert_eq!(style.max_corr_vol, Some(0.12));
    assert_eq!(style.max_corr_size, Some(0.2));
    assert_eq!(style.max_abs_corr_size, Some(0.15));
}
