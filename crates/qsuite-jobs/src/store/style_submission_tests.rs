use super::*;
use qsuite_factor_service::{CreateMiningArenaInput, FactorService, UpdateMiningArenaInput};
use qsuite_storage::PathSource;

#[test]
fn ordinary_submission_rejects_a_stale_style_snapshot_before_creating_tasks() {
    let temp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(temp.path().to_owned(), PathSource::Cli);
    let store = Store::open(&layout, &StorageSettings::default(), true).unwrap();
    let service = FactorService::from_pool(store.pool().clone());
    let arena = service
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "style",
            universe: "all-stock",
            benchmark: "000300.SH",
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-05",
            end_date: "2024-01-24",
            ..Default::default()
        })
        .unwrap();
    let request = serde_json::from_value(serde_json::json!({
        "mining_arena_id": arena.id, "model_id": 1
    }))
    .unwrap();
    let defaults = store.mining_defaults().unwrap();
    let current = service
        .update_mining_arena(
            "style",
            UpdateMiningArenaInput {
                max_abs_corr_size: Some(Some(0.15)),
                ..Default::default()
            },
        )
        .unwrap()
        .arena;
    assert!(matches!(
        store.submit(&request, "", None, &defaults, &arena),
        Err(JobsError::Conflict(_))
    ));
    let mut tightened = defaults.clone();
    tightened
        .config_toml
        .push_str("\n[style_gate]\nmax_corr_vol = 0.1\n");
    store.set_mining_defaults(tightened).unwrap();
    assert!(matches!(
        store.submit(&request, "", None, &defaults, &current),
        Err(JobsError::Conflict(_))
    ));
    let count: i64 = store
        .pool()
        .read()
        .query_row(
            "SELECT COUNT(*) FROM tasks WHERE kind='mining'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 0);
}
