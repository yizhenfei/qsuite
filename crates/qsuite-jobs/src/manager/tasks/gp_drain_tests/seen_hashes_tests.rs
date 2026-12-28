use super::*;
use qsuite_research::gp::GpCheckpointState;

#[tokio::test]
async fn inconsistent_initial_hashes_fail_before_dispatch_or_accounting() {
    let (_dir, manager, arena) = fixture();
    workbench::market_fixture(manager.layout(), 72, true);
    for seq in [0, 1] {
        for damage in ["population", "rank", "canonical"] {
            let cp = drain_after_claim(&manager, arena).await;
            let mut state: GpCheckpointState = serde_json::from_str(&cp.cursor_json).unwrap();
            assert_eq!(state.seen_rank_equiv_hashes.len(), 12);
            match damage {
                "population" => state.pending_population[1] = state.pending_population[0].clone(),
                "rank" => state.seen_rank_equiv_hashes.clear(),
                _ => state.seen_canonical_hashes.clear(),
            }
            let cursor = serde_json::to_string(&state).unwrap();
            manager
                .db_pool()
                .write_tx(|tx| {
                    tx.execute(
                        "UPDATE task_checkpoints SET commit_seq=?1, cursor_json=?2 WHERE task_id=?3",
                        params![seq, cursor, cp.task_id],
                    )
                })
                .unwrap();
            tokio::time::timeout(Duration::from_secs(30), manager.wake_tasks().unwrap())
                .await
                .unwrap()
                .unwrap();
            let task = manager.task_view(cp.task_id).unwrap();
            assert_eq!((task.status, task.run_epoch), (Failed, 2), "{seq} {damage}");
            assert!(
                task.error_message
                    .as_deref()
                    .unwrap()
                    .contains("corrupt GP checkpoint")
            );
            assert_eq!(task.total_core_secs.to_bits(), 0);
            assert!(task.biz_counters.get("compute").is_none());
            let detail = manager
                .factor_service()
                .get_gp_mining_run_detail(cp.task_id, None)
                .unwrap();
            assert_eq!(detail.run.total_evaluated, 0);
            assert!(detail.generations.is_empty());
            let saved = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT * FROM task_checkpoints WHERE task_id=?",
                    [cp.task_id],
                    TaskCheckpoint::from_row,
                )
                .unwrap();
            assert_eq!((saved.commit_seq, saved.cursor_json), (seq, cursor));
            assert!(saved.snapshot_ref.is_none());
        }
    }
}
