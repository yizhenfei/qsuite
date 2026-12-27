use super::*;

#[tokio::test]
async fn sampled_static_dispatch_persists_elapsed_on_publication() {
    if std::env::var_os("QSUITE_TEST_STATIC_CHILD").is_some() {
        let (server, _market) = rolling_server().await;
        let cluster = Cluster::start(&server, 1).await;
        let manager = &cluster.manager;
        let store = manager.factor_service();
        add_expressions(&store, 6);
        seed_study(&store, "screened");
        let synced = manager
            .start_study_seed(
                "screened".into(),
                qsuite_factor_service::StudySeedOptions { auto_curate: false },
                true,
            )
            .await
            .unwrap();
        assert_eq!(
            synced.status,
            qsuite_factor_service::StudySeedRunStatus::Completed
        );
        // Read the stats inside the status transaction, before the outer finish.
        store.write_tx(|tx| {
            tx.execute_batch("CREATE TABLE publication_stats (task_id INTEGER PRIMARY KEY, epoch INTEGER, wall INTEGER, cores REAL);
                CREATE TRIGGER snapshot_publication AFTER UPDATE OF status ON tasks
                WHEN NEW.kind='factor_set' AND NEW.status='completed' BEGIN
                    INSERT INTO publication_stats SELECT NEW.task_id,NEW.run_epoch,total_wall_ms,total_core_secs
                    FROM task_stats WHERE task_id=NEW.task_id;
                END;")?;
            Ok(())
        }).unwrap();
        let input = serde_json::from_value(serde_json::json!({
            "name":"sampled-static",
            "spec":{"eval_end":"2024-01-23","max_abs_rank_corr":0.95}
        }))
        .unwrap();
        let created = manager
            .create_study_factor_set("screened".into(), input)
            .await
            .unwrap();
        let id = created.set.build_task_id.unwrap();
        let done = wait_background(manager, id, |t| t.status == TaskStatus::Completed).await;
        assert!(done.total_core_secs > 0.);
        cluster.finish().await;
        let db = rusqlite::Connection::open(store.path()).unwrap();
        let (epoch, wall, settled, core_matches, members): (i64, i64, i64, bool, i64) = db
            .query_row(
                "SELECT p.epoch,p.wall,s.total_wall_ms,s.total_core_secs=p.cores,
              (SELECT count(*) FROM study_factor_set_items WHERE set_id=b.set_id)
             FROM publication_stats p JOIN task_stats s USING(task_id)
             JOIN study_factor_set_tasks b USING(task_id)
             WHERE p.task_id=? AND p.epoch=s.last_run_epoch AND s.is_finalized=1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert!(wall > 0 && settled >= wall && core_matches && members > 0);
        qsuite_worker_proto::observe::event("test_publication", || {
            serde_json::json!({
                "id":id,"epoch":epoch,"at_commit":wall,"settled":settled
            })
        });
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "long_tail::study::sampled_static_dispatch_persists_elapsed_on_publication",
            "--nocapture",
        ])
        .env("QSUITE_TEST_STATIC_CHILD", "1")
        .env("QSUITE_TAIL_SECS", "300")
        .env("QSUITE_TAIL_EVERY", "1")
        .env("QSUITE_TAIL_RANK", "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{stderr}");
    let rows: Vec<Value> = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|r| r["qsuite_tail"] == 1)
        .collect();
    let records = |event: &str| {
        rows.iter()
            .filter(|r| r["data"]["event"] == event)
            .map(|r| &r["data"]["fields"])
            .collect::<Vec<_>>()
    };
    let wire = records("wire");
    let inserted: Vec<_> = records("attempt")
        .into_iter()
        .filter(|a| a["disposition"] == "inserted")
        .collect();
    assert!(!inserted.is_empty());
    for a in &inserted {
        verify_handoffs(a, &wire);
    }
    let publications = records("test_publication");
    assert_eq!(publications.len(), 1);
    let p = publications[0];
    let finishes = records("finish");
    let finish = finishes
        .iter()
        .find(|f| f["scope"]["task_id"] == p["id"] && f["scope"]["run_epoch"] == p["epoch"])
        .unwrap();
    assert_eq!(finish["elapsed_ms"], p["settled"]);
    assert_eq!(finish["committed"], true);
}
