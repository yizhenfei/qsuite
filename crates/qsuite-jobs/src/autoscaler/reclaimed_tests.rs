use super::*;
use qsuite_storage::{PathSource, StorageLayout, sqlite::SqlitePool};
use std::sync::Arc;

fn make_test_state_and_cluster(
    check_interval_secs: u64,
) -> (tempfile::TempDir, JobsConfig, Arc<WorkerCluster>, State) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    cfg.worker.local_enabled = false;
    cfg.autoscaler.enabled = true;
    cfg.autoscaler.max_instances = 4;
    cfg.autoscaler.boot_timeout_secs = 420;
    cfg.autoscaler.reconcile_interval_secs = check_interval_secs;
    let pool = SqlitePool::open_with_init(
        dir.path().join("autoscaler_reclaimed_unit.db"),
        &Default::default(),
        1,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    let cluster = WorkerCluster::new(&cfg, pool, Arc::default()).unwrap();
    let settings = AutoscalerRuntimeSettings::resolve(&cfg.autoscaler, &Default::default());
    let state = State {
        snapshot: AutoscalerSnapshot {
            state_version: 1,
            release_pending: false,
            configured: true,
            settings: settings.clone(),
            defaults: settings,
            provider: None,
            desired_instances: 0,
            demand_cores: 0,
            decision: Default::default(),
            release_summary: None,
            instances: vec![],
            last_action: None,
            last_error: None,
        },
        release_all: false,
        reconnect_until: None,
        managed_workers: vec![],
        draining_ids: Default::default(),
        first_seen: Default::default(),
        seen_connected: Default::default(),
        unconnected_since: Default::default(),
        known_instance_names: Default::default(),
        recently_vanished_names: Default::default(),
        policy: Default::default(),
        pending: Default::default(),
        backoff: Default::default(),
        last_audited_decision: None,
    };
    (dir, cfg, cluster, state)
}

fn young_spot_instance(id: &str, host: &str, age_secs: i64, status: &str) -> CloudInstance {
    CloudInstance {
        instance_id: id.into(),
        host_name: host.into(),
        instance_name: host.into(),
        instance_type: "ecs.g8a.16xlarge".into(),
        private_ip: Some("10.0.0.2".into()),
        status: status.into(),
        cpu: 64,
        memory: 262_144,
        instance_charge_type: "PostPaid".into(),
        spot_strategy: "SpotAsPriceGo".into(),
        created_at: Some(Utc::now() - chrono::Duration::seconds(age_secs)),
        ..Default::default()
    }
}

#[test]
fn seen_connected_short_lived_disconnected_instance_deletes_after_reconnect_grace_without_phantom_capacity()
 {
    let (_dir, cfg, cluster, mut state) = make_test_state_and_cluster(20);
    // Instance is only 120s old (< boot_timeout_secs = 420s), previously connected,
    // and now disconnected after heartbeat timeout.
    let hung = young_spot_instance("i-hung", "qsuite-worker-hung", 120, "Running");
    // Brand new instance (never connected) is also 120s old (< 420s): must keep boot protection.
    let booting = young_spot_instance("i-boot", "qsuite-worker-boot", 120, "Running");

    state.seen_connected.insert("i-hung".into());

    // 1. Within reconnect_grace (80s): i-hung stays protected while waiting for reconnect.
    let plan_grace = state.plan(&cfg, &cluster, &[], vec![hung.clone(), booting.clone()]);
    assert!(plan_grace.delete.is_empty());
    assert!(!state.draining_ids.contains("i-hung"));
    assert!(!state.draining_ids.contains("i-boot"));
    let capacity_with_both = state.snapshot.decision.existing_capacity_core_secs;
    assert!(capacity_with_both > 0.0);

    // 2. Once reconnect_grace (80s) expires, even though age = 120s < boot_timeout_secs = 420s,
    //    i-hung must immediately enter draining_ids + plan.delete and stop inflating capacity.
    //    Meanwhile i-boot (never connected) must still remain protected by boot_timeout_secs.
    let expired = Instant::now().checked_sub(Duration::from_secs(90)).unwrap();
    state.unconnected_since.insert("i-hung".into(), expired);

    let plan_expired = state.plan(&cfg, &cluster, &[], vec![hung, booting]);
    assert_eq!(
        plan_expired
            .delete
            .iter()
            .map(|i| i.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-hung"]
    );
    assert!(state.draining_ids.contains("i-hung"));
    assert!(!state.draining_ids.contains("i-boot"));
    // Only i-boot contributes capacity now (half of the two identical 64-core nodes).
    let capacity_without_hung = state.snapshot.decision.existing_capacity_core_secs;
    assert!(
        capacity_without_hung < capacity_with_both * 0.6,
        "hung instance must not inflate available capacity: before={capacity_with_both}, after={capacity_without_hung}"
    );
}

#[test]
fn starting_and_missing_status_preserve_reconnect_grace_until_expiry() {
    // check_interval_secs = 5 => reconnect_grace = 20s
    let (_dir, cfg, cluster, mut state) = make_test_state_and_cluster(5);
    let starting = young_spot_instance("i-starting", "qsuite-worker-s", 120, "Starting");
    let missing = young_spot_instance("i-missing", "qsuite-worker-m", 120, "");
    let unknown = young_spot_instance("i-unknown", "qsuite-worker-u", 120, "Migrating");
    let stopped = young_spot_instance("i-stopped", "qsuite-worker-x", 120, "Stopped");

    for id in ["i-starting", "i-missing", "i-unknown", "i-stopped"] {
        state.seen_connected.insert(id.into());
    }

    // Immediately after disconnect, Starting / missing / unknown Status MUST NOT skip 20s grace;
    // only Stopped drains immediately.
    let plan1 = state.plan(
        &cfg,
        &cluster,
        &[],
        vec![
            starting.clone(),
            missing.clone(),
            unknown.clone(),
            stopped.clone(),
        ],
    );
    assert_eq!(
        plan1
            .delete
            .iter()
            .map(|i| i.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-stopped"]
    );
    for id in ["i-starting", "i-missing", "i-unknown"] {
        assert!(!state.draining_ids.contains(id));
        assert!(state.unconnected_since.contains_key(id));
    }

    // Still at 19s (< 20s): still protected by reconnect_grace.
    let almost = Instant::now().checked_sub(Duration::from_secs(19)).unwrap();
    for id in ["i-starting", "i-missing", "i-unknown"] {
        state.unconnected_since.insert(id.into(), almost);
    }
    let plan2 = state.plan(
        &cfg,
        &cluster,
        &[],
        vec![starting.clone(), missing.clone(), unknown.clone()],
    );
    assert!(plan2.delete.is_empty());

    // After 21s (>= 20s): all three expire grace and drain/delete cleanly.
    let expired = Instant::now().checked_sub(Duration::from_secs(21)).unwrap();
    for id in ["i-starting", "i-missing", "i-unknown"] {
        state.unconnected_since.insert(id.into(), expired);
    }
    let plan3 = state.plan(&cfg, &cluster, &[], vec![starting, missing, unknown]);
    let mut deleted: Vec<&str> = plan3
        .delete
        .iter()
        .map(|i| i.instance_id.as_str())
        .collect();
    deleted.sort_unstable();
    assert_eq!(deleted, vec!["i-missing", "i-starting", "i-unknown"]);
}

#[test]
fn online_worker_never_arms_unconnected_since_and_preserves_full_20s_grace() {
    let (_dir, cfg, cluster, mut state) = make_test_state_and_cluster(5);
    assert_eq!(
        reconnect_grace_secs(cfg.autoscaler.reconcile_interval_secs),
        20
    );
    let inst = young_spot_instance("i-online", "qsuite-worker-online", 600, "Running");

    // Register a live remote worker matching i-online.
    let worker_id = cluster
        .register_test_remote_worker("qsuite-worker-online", "10.0.0.2:9000".parse().unwrap());

    // Online plan must mark seen_connected WITHOUT inserting unconnected_since.
    let plan_online = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_online.delete.is_empty());
    assert!(state.seen_connected.contains("i-online"));
    assert!(
        !state.unconnected_since.contains_key("i-online"),
        "online worker must never arm unconnected_since"
    );

    // Disconnect the worker (simulating disconnect right after 4 failed cloud queries).
    cluster.unregister_test_worker(worker_id);
    let plan_disc = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_disc.delete.is_empty());
    assert!(!state.draining_ids.contains("i-online"));
    assert!(state.unconnected_since.contains_key("i-online"));

    // At 19s after disconnect (< 20s grace): still protected.
    state.unconnected_since.insert(
        "i-online".into(),
        Instant::now().checked_sub(Duration::from_secs(19)).unwrap(),
    );
    let plan_19s = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_19s.delete.is_empty());

    // At 20s after disconnect (>= 20s grace): now drains and deletes.
    state.unconnected_since.insert(
        "i-online".into(),
        Instant::now().checked_sub(Duration::from_secs(20)).unwrap(),
    );
    let plan_20s = state.plan(&cfg, &cluster, &[], vec![inst]);
    assert_eq!(plan_20s.delete.len(), 1);
    assert_eq!(plan_20s.delete[0].instance_id, "i-online");
}

#[test]
fn disconnect_during_startup_reconnect_until_drains_promptly_at_20s_without_double_grace() {
    let (_dir, cfg, cluster, mut state) = make_test_state_and_cluster(5);
    assert_eq!(
        reconnect_grace_secs(cfg.autoscaler.reconcile_interval_secs),
        20
    );
    // Active startup protection window (reconnect_until in the future).
    state.reconnect_until = Some(Instant::now() + Duration::from_secs(20));
    let inst = young_spot_instance("i-startup", "qsuite-worker-startup", 600, "Running");

    // Worker connects during startup protection.
    let worker_id = cluster
        .register_test_remote_worker("qsuite-worker-startup", "10.0.0.2:9001".parse().unwrap());
    let plan_online = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_online.delete.is_empty());
    assert!(state.seen_connected.contains("i-startup"));
    assert!(!state.unconnected_since.contains_key("i-startup"));

    // Worker disconnects while reconnect_until is STILL active: must record unconnected_since
    // immediately instead of deferring until reconnect_until expires.
    cluster.unregister_test_worker(worker_id);
    let plan_disc = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_disc.delete.is_empty());
    assert!(state.unconnected_since.contains_key("i-startup"));

    // At 19s after disconnect: still protected.
    state.unconnected_since.insert(
        "i-startup".into(),
        Instant::now().checked_sub(Duration::from_secs(19)).unwrap(),
    );
    let plan_19s = state.plan(&cfg, &cluster, &[], vec![inst.clone()]);
    assert!(plan_19s.delete.is_empty());
    assert!(state.snapshot.decision.existing_capacity_core_secs > 0.0);

    // At 20s after disconnect: MUST drain immediately and clear capacity even if reconnect_until
    // has not expired (or just expired), never stacking a second 20s grace to 40s.
    state.unconnected_since.insert(
        "i-startup".into(),
        Instant::now().checked_sub(Duration::from_secs(20)).unwrap(),
    );
    let plan_20s = state.plan(&cfg, &cluster, &[], vec![inst]);
    assert_eq!(
        plan_20s
            .delete
            .iter()
            .map(|i| i.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-startup"]
    );
    assert!(state.draining_ids.contains("i-startup"));
    assert_eq!(state.snapshot.decision.existing_capacity_core_secs, 0.0);
}

#[test]
fn seen_connected_pending_status_preserves_full_reconnect_grace() {
    let (_dir, cfg, cluster, mut state) = make_test_state_and_cluster(5);
    state.reconnect_until = Some(Instant::now() + Duration::from_secs(20));
    let seen_pending = young_spot_instance("i-seen-pending", "qsuite-worker-sp", 600, "Pending");
    let unseen_stuck = young_spot_instance("i-unseen-pending", "qsuite-worker-up", 600, "Pending");
    state.seen_connected.insert("i-seen-pending".into());

    // Immediately after disconnect: seen_connected Pending must enjoy full 20s grace,
    // while unseen ancient Pending (never connected, past boot_timeout_secs) still GCs promptly.
    let plan0 = state.plan(
        &cfg,
        &cluster,
        &[],
        vec![seen_pending.clone(), unseen_stuck],
    );
    assert_eq!(
        plan0
            .delete
            .iter()
            .map(|i| i.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-unseen-pending"]
    );
    assert!(!state.draining_ids.contains("i-seen-pending"));
    assert!(state.unconnected_since.contains_key("i-seen-pending"));

    // At 19s (< 20s): still protected.
    state.unconnected_since.insert(
        "i-seen-pending".into(),
        Instant::now().checked_sub(Duration::from_secs(19)).unwrap(),
    );
    let plan19 = state.plan(&cfg, &cluster, &[], vec![seen_pending.clone()]);
    assert!(plan19.delete.is_empty());

    // At 20s (>= 20s): drains and deletes cleanly.
    state.unconnected_since.insert(
        "i-seen-pending".into(),
        Instant::now().checked_sub(Duration::from_secs(20)).unwrap(),
    );
    let plan20 = state.plan(&cfg, &cluster, &[], vec![seen_pending]);
    assert_eq!(
        plan20
            .delete
            .iter()
            .map(|i| i.instance_id.as_str())
            .collect::<Vec<_>>(),
        vec!["i-seen-pending"]
    );
}

#[test]
fn record_reclaimed_skips_already_closed_instance_and_avoids_overwriting_foreign_op_id() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePool::open_with_init(
        dir.path().join("journal_collision.db"),
        &Default::default(),
        1,
        qsuite_storage::tasks::migrate_task_schema,
    )
    .unwrap();
    let old = (Utc::now() - chrono::Duration::seconds(120)).to_rfc3339();
    pool.write_tx(|tx| {
        tx.execute(
            "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
             VALUES('create-a',1,'create','aliyun','spot','ecs.g8a.16xlarge','i-A','confirmed',NULL,?1,?1)",
            [&old],
        )?;
        tx.execute(
            "INSERT INTO cloud_instance_ops(op_id,config_version,op_kind,provider,billing_kind,instance_type,cloud_instance_id,status,error_message,created_at,updated_at)
             VALUES('reclaim:i-A',1,'delete','aliyun','spot','ecs.g8a.16xlarge','i-B','confirmed',NULL,?1,?1)",
            [&old],
        )
    })
    .unwrap();

    let journal = Journal {
        pool: pool.clone(),
        version: 2,
    };
    let decision = AutoscalerDecisionSnapshot::default();
    let ops = journal.detect_reclaimed(&[]).unwrap();
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].cloud_instance_id.as_deref(), Some("i-A"));

    // First call inserts with a non-colliding op_id and leaves i-B's delete row intact.
    journal.record_reclaimed(&ops, &decision).unwrap();
    // Second direct call with the same stale `ops` slice hits `already_closed` and is a no-op.
    journal.record_reclaimed(&ops, &decision).unwrap();

    let (orig_kind, orig_inst): (String, Option<String>) = pool
        .read()
        .query_row(
            "SELECT op_kind, cloud_instance_id FROM cloud_instance_ops WHERE op_id='reclaim:i-A'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(orig_kind, "delete");
    assert_eq!(orig_inst.as_deref(), Some("i-B"));

    let a_reclaimed: Vec<String> = pool
        .read()
        .prepare("SELECT op_id FROM cloud_instance_ops WHERE cloud_instance_id='i-A' AND op_kind='reclaimed'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(a_reclaimed.len(), 1);
    assert!(a_reclaimed[0].starts_with("reclaim:i-A:"));

    let events: i64 = pool
        .read()
        .query_row(
            "SELECT count(*) FROM autoscaler_events WHERE action='reclaimed' AND reason='external_reclaim'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(events, 1);
}
