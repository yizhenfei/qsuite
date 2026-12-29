use super::*;

#[test]
fn gru_training_separates_snapshots_even_with_identical_wire_slices() {
    let f = Fixture::new();
    let store = &f.store;
    let selected = expression(store, "open / close", FactorSource::Manual);
    let unselected = expression(store, "low / close", FactorSource::Manual);
    let study = store.resolve_study(None).unwrap();
    let channels = store.write_tx(|tx| {
        tx.execute_batch(
            "UPDATE study_factors SET status='evaluated';
             UPDATE factors SET discovery_end_date='2024-01-01';
             INSERT INTO study_factor_sets(id,study_id,name,source_kind,created_at,updated_at,factor_count)
             SELECT 10,id,'parent','manual','now','now',2 FROM studies;
             INSERT INTO study_factor_set_arena_versions(set_id,version,segment_seq,options_json,created_at)
             VALUES(10,1,1,'{\"source_arena_ids\":[6]}','now'),(10,2,1,'{\"source_arena_ids\":[6]}','now');"
        )?;
        tx.execute(
            "INSERT INTO study_factor_set_arena_members(set_id,version,factor_id,discovery_end_date,expr_hash)
             SELECT 10,v.version,f.id,'2024-01-01',f.expr_hash FROM study_factor_set_arena_versions v
             CROSS JOIN factors f WHERE f.id=?1 OR (f.id=?2 AND v.version=2)",
            [selected, unselected],
        )?;
        for version in [1, 2] {
            let spec = serde_json::json!({
                "parent_set_id":10, "parent_snapshot_version":version,
                "rolling":{"step_bars":5,"window_bars":10,"eval_horizon":1,"auto_import_global":false}
            });
            let id = 10 + version;
            tx.execute(
                "INSERT INTO study_factor_sets(id,study_id,name,source_kind,parent_set_id,spec_json,created_at,updated_at,factor_count,eval_config_hash)
                 VALUES(?1,?2,'rolling-'||?1,'derived',10,?3,'now','now',1,'eval')",
                rusqlite::params![id, study.id, spec.to_string()],
            )?;
            tx.execute(
                "INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(?1,?2)",
                [id, selected],
            )?;
            tx.execute(
                "INSERT INTO study_factor_set_slices(set_id,segment_seq,slice_seq,window_start,window_end,
                   effective_date,eval_config_hash,factor_ids_json,created_at)
                 VALUES(?1,1,0,'2024-01-01','2024-01-10','2024-01-12','eval',json_array(?2),'now')",
                [id, selected],
            )?;
        }
        FactorService::gru_inputs_in(tx, &study, 11)
    }).unwrap();
    let mut data = curation_market(&f);
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |kernel| {
        let mut train = |set, name: &str| {
            let mut cfg = config();
            cfg.factor_set_id = Some(set);
            cfg.name = Some(name.into());
            cfg.extra_factors = channels.clone();
            let run = store
                .create_gru_mining_run(CreateGruMiningRunInput {
                    mining_arena_id: None,
                    study_id: Some(study.id),
                    segment_seq: Some(1),
                    trials_total: 1,
                    config_hash: name,
                    config_toml: &toml::to_string(&cfg).unwrap(),
                })
                .unwrap();
            let finished = execute(
                store,
                run.id,
                kernel,
                &f.dir.join("blobs"),
                &AtomicBool::new(false),
            )
            .unwrap();
            assert_eq!(finished.status, GruMiningRunStatus::Completed);
            store.list_gru_mining_attempts(run.id).unwrap().remove(0)
        };
        let a = train(11, "old_pool");
        let b = train(12, "new_pool");
        assert_ne!(a.spec_hash, b.spec_hash);
        for (name, set, attempt) in [("old_pool", 11, &a), ("new_pool", 12, &b)] {
            assert_eq!(attempt.outcome, GruMiningOutcome::Accepted);
            let detail = store.get_global_factor_detail(name).unwrap();
            assert_eq!(detail.factor.expr_hash, attempt.spec_hash);
            assert_eq!(detail.gru_spec.unwrap().factor_set_id, Some(set));
        }
        let repeated = train(11, "same_pool");
        assert_eq!(repeated.outcome, GruMiningOutcome::HashDup);
        assert_eq!(repeated.spec_hash, a.spec_hash);
    });
}
