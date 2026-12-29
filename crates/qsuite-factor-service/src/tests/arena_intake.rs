mod rolling;

use super::*;
use rusqlite::params;
use serde_json::json;

fn accepted(store: &FactorService, arena: i64, expr: &str) -> i64 {
    mining_factor_in_range(store, arena, expr, FactorStatus::Accepted).id
}

fn request(name: &str, sources: &[i64]) -> ArenaSnapshotRequest {
    ArenaSnapshotRequest {
        name: Some(name.to_owned()),
        source_arena_ids: sources.to_vec(),
        ..Default::default()
    }
}

fn refresh(id: i64) -> ArenaSnapshotRequest {
    ArenaSnapshotRequest {
        set_id: Some(id),
        dry_run: true,
        ..Default::default()
    }
}

fn apply(input: &ArenaSnapshotRequest, preview: &ArenaSnapshotReport) -> ArenaSnapshotRequest {
    ArenaSnapshotRequest {
        dry_run: false,
        preview_token: Some(preview.preview_token.clone()),
        ..input.clone()
    }
}

#[test]
fn v42_arena_snapshot_migration_preserves_ordinary_sets_and_protects_members() {
    let mut db = FactorService::open_at_version(":memory:", 42).unwrap();
    db.execute_batch("INSERT INTO studies(id,market,name,description,universe,benchmark,min_list_days,neutralize,exec_price,current_segment_seq,status,created_at,updated_at)
        VALUES(91,'cn_a','existing','','all-stock','000300.SH',60,'sector','open',1,'active','old','old');
        INSERT INTO factors(id,market,kind,source,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,created_at,updated_at)
        VALUES(91,'cn_a','expr','manual','[steps]\noutput=''close''','hash','ch','och','old','old');
        INSERT INTO study_factor_sets(id,study_id,name,source_kind,factor_count,created_at,updated_at)
        VALUES(91,91,'existing','manual',1,'old','old');
        INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(91,91);").unwrap();
    migrate_factor_schema(&mut db).unwrap();
    assert!(
        db.prepare(
            "SELECT 1 FROM study_factor_sets s JOIN study_factor_set_items i ON i.set_id=s.id
        WHERE s.id=91 AND i.factor_id=91 AND s.factor_count=1 AND NOT EXISTS
        (SELECT 1 FROM study_factor_set_arena_versions v WHERE v.set_id=s.id)"
        )
        .unwrap()
        .exists([])
        .unwrap()
    );
    db.execute_batch("INSERT INTO study_factor_sets(id,study_id,name,source_kind,factor_count,created_at,updated_at)
        VALUES(92,91,'snapshot','manual',1,'new','new');
        INSERT INTO study_factor_set_arena_versions VALUES(92,1,1,'{}','new');
        INSERT INTO study_factor_set_arena_members VALUES(92,1,91,'2025-12-31','hash');").unwrap();
    assert!(
        db.execute(
            "INSERT INTO study_factor_set_arena_members VALUES(92,2,91,'2025-12-31','hash')",
            []
        )
        .is_err()
    );
    assert!(db.execute("DELETE FROM factors WHERE id=91", []).is_err());
    assert_eq!(
        db.execute("DELETE FROM study_factor_sets WHERE id=92", [])
            .unwrap(),
        1
    );
    assert!(
        !db.prepare("SELECT 1 FROM study_factor_set_arena_members")
            .unwrap()
            .exists([])
            .unwrap()
    );
    assert_fk(&db);
}

#[test]
fn complete_refresh_preserves_old_version_and_requires_fresh_preview() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "intake").id;
    let add = |n| accepted(s, a, &format!("ts_mean(close, {n})"));
    let original: Vec<_> = (3..103).map(add).collect();
    let other = test_range(s, "not-selected").id;
    accepted(s, other, "low");
    let mut input = request("fixed", &[a, a]);
    input.dry_run = true;
    let before = s.import_arena_snapshot("test", &input).unwrap();
    assert_eq!((before.set_id, before.version), (None, 0));
    assert_eq!(before.added_ids, original);
    let sid = s.resolve_study(Some("test")).unwrap().id;
    assert!(s.list_study_factor_sets(sid).unwrap().is_empty());
    let created = s
        .import_arena_snapshot("test", &apply(&input, &before))
        .unwrap();
    assert_eq!(created.source_arena_ids, [a]);
    assert_eq!(created.version, 1);
    let id = created.set_id.unwrap();
    let input = refresh(id);
    let no_diff = s.import_arena_snapshot("test", &input).unwrap();
    let current = s
        .import_arena_snapshot("test", &apply(&input, &no_diff))
        .unwrap();
    assert!(!current.changed);
    assert_eq!(current.version, 1);
    let added: Vec<_> = (103..113).map(add).collect();
    for fid in &original[..3] {
        s.update_mining_arena_factor_status(
            "intake",
            &fid.to_string(),
            MiningArenaFactorStatus::Rejected,
            None,
        )
        .unwrap();
    }
    assert!(matches!(
        s.import_arena_snapshot("test", &apply(&input, &no_diff)),
        Err(FactorServiceError::Conflict(_))
    ));
    let preview = s.import_arena_snapshot("test", &input).unwrap();
    assert_eq!(preview.added_ids, added);
    assert_eq!(preview.removed_ids, original[..3]);
    assert_eq!(preview.unchanged_ids, original[3..]);
    assert_eq!(preview.factor_count, 107);
    let detail = s.get_study_factor_set(Some("test"), id).unwrap();
    assert_eq!(
        (detail.set.factor_count, detail.set.snapshot_version),
        (100, Some(1))
    );
    assert_eq!(detail.items.len(), 100);
    assert!(
        detail
            .items
            .iter()
            .all(|item| item.ir.is_none() && item.fitness.is_none())
    );
    let commit = apply(&input, &preview);
    let after = s.import_arena_snapshot("test", &commit).unwrap();
    assert_eq!(
        (after.set_id, after.version, after.factor_count),
        (Some(id), 2, 107)
    );
    assert!(matches!(
        s.import_arena_snapshot("test", &commit),
        Err(FactorServiceError::Conflict(_))
    ));
    assert_eq!(s.list_study_factor_sets(sid).unwrap()[0].factor_count, 107);
    let db = Connection::open(s.path()).unwrap();
    let sizes = db
        .prepare(
            "SELECT version,count(*) FROM study_factor_set_arena_members WHERE set_id=?
                           GROUP BY version ORDER BY version",
        )
        .unwrap()
        .query_map([id], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(sizes, [(1, 100), (2, 107)]);
    for table in [
        "study_factors",
        "study_segment_evals",
        "study_factor_set_items",
        "tasks",
    ] {
        assert!(
            !db.prepare(&format!("SELECT 1 FROM {table}"))
                .unwrap()
                .exists([])
                .unwrap(),
            "{table}"
        );
    }
    db.execute(
        "UPDATE mining_arena_factors SET status='rejected' WHERE arena_id=?",
        [a],
    )
    .unwrap();
    let empty = s.import_arena_snapshot("test", &input).unwrap();
    assert_eq!(empty.removed_ids.len(), 107);
    assert!(matches!(
        s.import_arena_snapshot("test", &apply(&input, &empty)),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert_eq!(
        s.get_study_factor_set(Some("test"), id)
            .unwrap()
            .set
            .factor_count,
        107
    );
}

#[test]
fn intake_deduplicates_sources_and_respects_study_state_curation_and_watermarks() {
    let f = Fixture::empty();
    let s = &f.store;
    let study = seed_test_study(s, "strict", true);
    let a = test_range(s, "alpha").id;
    let b = test_range(s, "beta").id;
    let eligible = accepted(s, a, "close");
    let skipped = accepted(s, b, "open");
    let missing = accepted(s, b, "low");
    let future = accepted(s, b, "high");
    let draft = accepted(s, a, "ts_mean(close, 8)");
    let rejected = accepted(s, a, "ts_mean(close, 9)");
    mining_factor_in_range(s, b, "ts_mean(close, 10)", FactorStatus::Rejected);
    for id in [draft, rejected] {
        s.attach_factor_to_study(study.id, id, StudyFactorOrigin::Manual)
            .unwrap();
    }
    s.set_curation_override(&skipped.to_string(), Some(CurationOverride::ForceSkip))
        .unwrap();
    s.write_tx(|tx| {
        tx.execute("INSERT INTO mining_arena_factors(arena_id,factor_id,eval_id,status,origin,added_at,updated_at)
            SELECT ?1,factor_id,eval_id,status,'import',added_at,updated_at FROM mining_arena_factors WHERE factor_id=?2",
            params![b,eligible])?;
        tx.execute("UPDATE study_factors SET status='rejected' WHERE factor_id=?", [rejected])?;
        tx.execute("UPDATE factors SET discovery_end_date=NULL WHERE id=?", [missing])?;
        tx.execute("UPDATE factors SET discovery_end_date='2026-01-01' WHERE id=?", [future])?;
        tx.execute("UPDATE studies SET ignore_discovery_watermark=1 WHERE id=?", [study.id])?;
        Ok(())
    }).unwrap();
    let snapshot = s
        .import_arena_snapshot("strict", &request("scope", &[b, a, a]))
        .unwrap();
    assert_eq!(snapshot.added_ids, [eligible]);
    assert_eq!(snapshot.total_candidates, 6);
    assert_eq!(snapshot.skipped["curation"].ids, [skipped]);
    assert_eq!(snapshot.skipped["draft"].ids, [draft]);
    assert_eq!(snapshot.skipped["rejected"].ids, [rejected]);
    let mut input = ArenaAttachRequest {
        source_arena_ids: vec![a, b, b],
        dry_run: true,
        ..Default::default()
    };
    let preview = s.attach_from_arenas("strict", &input).unwrap();
    assert_eq!(preview.total_candidates, 6);
    assert_eq!(preview.would_attach_ids, [eligible, skipped]);
    assert!(preview.attached_ids.is_empty());
    assert_eq!(preview.watermark_cutoff.as_deref(), Some("2025-12-31"));
    assert_eq!(preview.skipped["already_attached"].ids, [draft, rejected]);
    assert_eq!(preview.skipped["missing_watermark"].ids, [missing]);
    assert_eq!(preview.skipped["after_cutoff"].ids, [future]);
    input.max_discovery_end_date = Some("2026-01-01".parse().unwrap());
    assert!(s.attach_from_arenas("strict", &input).is_err());
    input.max_discovery_end_date = Some("2025-12-30".parse().unwrap());
    assert_eq!(
        s.attach_from_arenas("strict", &input).unwrap().skipped["after_cutoff"].count,
        3
    );
    input.max_discovery_end_date = None;
    input.exclude_field_groups = vec![FieldGroup::Ohlcv];
    assert_eq!(
        s.attach_from_arenas("strict", &input).unwrap().skipped["excluded"].count,
        4
    );
    input.exclude_field_groups.clear();
    input.exclude_sources = vec![FactorSource::Llm];
    assert_eq!(
        s.attach_from_arenas("strict", &input).unwrap().skipped["excluded"].count,
        4
    );
    input.exclude_sources.clear();
    input.dry_run = false;
    let attached = s.attach_from_arenas("strict", &input).unwrap();
    assert_eq!(attached.attached_ids, preview.would_attach_ids);
    assert!(attached.would_attach_ids.is_empty());
    let again = s.attach_from_arenas("strict", &input).unwrap();
    assert!(again.attached_ids.is_empty());
    assert_eq!(again.skipped["already_attached"].count, 4);
    let db = Connection::open(s.path()).unwrap();
    assert!(
        db.prepare(
            "SELECT 1 FROM study_factors WHERE factor_id=? AND origin='manual' AND status='draft'"
        )
        .unwrap()
        .exists([eligible])
        .unwrap()
    );
    assert!(
        db.prepare("SELECT 1 FROM study_factors WHERE factor_id=? AND status='rejected'")
            .unwrap()
            .exists([rejected])
            .unwrap()
    );
    assert!(
        !db.prepare("SELECT 1 FROM study_segment_evals")
            .unwrap()
            .exists([])
            .unwrap()
    );
}

#[test]
fn independent_gru_is_attachable_but_not_a_rolling_expression() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "mixed").id;
    let expr = mining_factor_in_range(s, a, "low", FactorStatus::Accepted);
    let mut eval = report(&expr, "000300.SH");
    eval.expr_hash = "gru-intake".into();
    let (gru, _) = s
        .create_gru_factor(CreateGruFactorInput {
            name: Some("gru"),
            description: None,
            status: FactorStatus::Accepted,
            source: FactorSource::Gru,
            mining_arena_id: Some(a),
            job_id: None,
            study_id: None,
            segment_seq: None,
            model_blob_sha256: &"a".repeat(64),
            factor_set_id: None,
            gru_config: &Default::default(),
            extra_factors: &[],
            folds: &[],
            oos_predicted_cells: 3,
            report: &eval,
            fingerprint: None,
        })
        .unwrap();
    let snapshot = s
        .import_arena_snapshot("test", &request("expressions", &[a]))
        .unwrap();
    assert_eq!(snapshot.added_ids, [expr.id]);
    let batch = s
        .attach_from_arenas(
            "test",
            &ArenaAttachRequest {
                source_arena_ids: vec![a],
                exclude_field_groups: vec![FieldGroup::Ohlcv],
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(batch.attached_ids, [gru.id]);
    assert_eq!(batch.skipped["excluded"].ids, [expr.id]);
    assert!(batch.watermark_cutoff.is_none());
}

#[test]
fn invalid_sources_and_utc_boundaries_are_checked_before_phase_locks() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "cn").id;
    let crypto = s
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let segments = [StudySegmentInput {
        name: "s".into(),
        start_date: "2024-01-01".into(),
        end_date: Some("2025-01-01T03:30:00+08:00".into()),
    }];
    let phases = [binding(PhaseKind::FactorScreening, 1)];
    s.create_study(CreateStudyInput {
        market: "crypto",
        bar_interval: "1h",
        fee_bps: 5.0,
        universe: "BTCUSDT-PERP.BINANCE",
        benchmark: "BTCUSDT.BINANCE",
        min_list_days: 0,
        neutralize: "none",
        ..study_input("utc", &segments, &phases)
    })
    .unwrap();
    let inputs = ArenaAttachRequest {
        source_arena_ids: vec![crypto.id],
        dry_run: true,
        ..Default::default()
    };
    let preview = s.attach_from_arenas("utc", &inputs).unwrap();
    assert_eq!(preview.watermark_cutoff.as_deref(), Some("2024-12-31"));
    assert_eq!(preview.total_candidates, 0);
    let member = accepted(s, a, "close");
    s.write_tx(|tx| {
        tx.execute(
            "UPDATE factors SET market='crypto', discovery_end_date='2024-12-31' WHERE id=?",
            [member],
        )?;
        tx.execute(
            "UPDATE mining_arena_factors SET arena_id=? WHERE factor_id=?",
            params![crypto.id, member],
        )?;
        Ok(())
    })
    .unwrap();
    let imported = s
        .import_arena_snapshot("utc", &request("fixed", &[crypto.id]))
        .unwrap();
    assert_eq!(imported.added_ids, [member]);
    let fixed = imported.set_id.unwrap();
    let error = s
        .create_study_factor_set(Some("utc"), &rolling::child(fixed))
        .unwrap_err();
    assert!(error.to_string().contains("requires cn_a"), "{error}");
    let study = s.resolve_study(Some("utc")).unwrap();
    assert_eq!(s.list_study_factor_sets(study.id).unwrap().len(), 1);
    for ids in [
        vec![],
        vec![0],
        vec![-1],
        vec![a, 100000],
        vec![a, crypto.id],
    ] {
        let result = s.attach_from_arenas(
            "test",
            &ArenaAttachRequest {
                source_arena_ids: ids,
                ..Default::default()
            },
        );
        assert!(matches!(result, Err(FactorServiceError::InvalidInput(_))));
    }
    s.write_tx(|tx| {
        tx.execute("UPDATE studies SET status='completed' WHERE name='test'",[])?;
        tx.execute("UPDATE study_phases SET phase_kind='factor_combine' WHERE study_id=(SELECT id FROM studies WHERE name='utc')",[])?;
        Ok(())
    }).unwrap();
    assert!(matches!(
        s.attach_from_arenas("test", &inputs),
        Err(FactorServiceError::InvalidInput(_))
    ));
    assert!(matches!(
        s.attach_from_arenas("utc", &inputs),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
    assert!(matches!(
        s.import_arena_snapshot("test", &request("closed", &[a])),
        Err(FactorServiceError::StudyBoundaryViolation(_))
    ));
}

#[test]
fn snapshot_rejects_ambiguous_reimports_and_other_studies() {
    let f = Fixture::new();
    let s = &f.store;
    let arena = test_range(s, "validation").id;
    accepted(s, arena, "open");
    let create = request("fixed", &[arena]);
    let saved = s.import_arena_snapshot("test", &create).unwrap();
    let id = saved.set_id.unwrap();
    let refresh = refresh(id);
    seed_test_study(s, "other", false);
    assert!(s.import_arena_snapshot("other", &refresh).is_err());
    for bad in [
        ArenaSnapshotRequest::default(),
        request("no-source", &[]),
        ArenaSnapshotRequest {
            set_id: Some(id),
            ..create.clone()
        },
        ArenaSnapshotRequest {
            dry_run: false,
            ..refresh.clone()
        },
        ArenaSnapshotRequest {
            preview_token: Some("unneeded".into()),
            ..refresh.clone()
        },
        ArenaSnapshotRequest {
            rebuild_set_ids: vec![id],
            ..create
        },
        ArenaSnapshotRequest {
            exclude_sources: vec![FactorSource::Gp],
            ..refresh.clone()
        },
        ArenaSnapshotRequest {
            rebuild_set_ids: vec![id],
            ..refresh.clone()
        },
    ] {
        assert!(
            matches!(
                s.import_arena_snapshot("test", &bad),
                Err(FactorServiceError::InvalidInput(_))
            ),
            "{bad:?}"
        );
    }
    for raw in [
        json!({"source_arena_ids":[]}),
        json!({"source_arena_ids":[1], "exclude_field_groups":["typo"]}),
        json!({"extra":0}),
    ] {
        assert!(serde_json::from_value::<ArenaSnapshotRequest>(raw).is_err());
    }
    let source: ArenaSnapshotRequest =
        serde_json::from_value(json!({"name":"valid","source_arena_ids":[arena]})).unwrap();
    assert_eq!(source.source_arena_ids, [arena]);
    let saved_input: ArenaSnapshotRequest =
        serde_json::from_value(json!({"set_id":id,"dry_run":true})).unwrap();
    assert!(
        !s.import_arena_snapshot("test", &saved_input)
            .unwrap()
            .changed
    );
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "INSERT INTO study_factor_sets(study_id,name,source_kind,created_at,updated_at)
                SELECT study_id,'ordinary','manual','old','old' FROM study_factor_sets WHERE id=?",
        [id],
    )
    .unwrap();
    let wrong_id = db.last_insert_rowid();
    assert!(
        s.import_arena_snapshot(
            "test",
            &ArenaSnapshotRequest {
                set_id: Some(wrong_id),
                ..refresh.clone()
            }
        )
        .unwrap_err()
        .to_string()
        .contains("not an arena snapshot")
    );
    db.execute(
        "UPDATE study_factor_sets SET archived_at='archived' WHERE id=?",
        [id],
    )
    .unwrap();
    assert!(
        s.import_arena_snapshot("test", &refresh)
            .unwrap_err()
            .to_string()
            .contains("archived")
    );
}

#[test]
fn refresh_rolls_back_on_child_failure_and_pins_rebuild_to_the_new_version() {
    let f = Fixture::new();
    let s = &f.store;
    let a = test_range(s, "source").id;
    let fid = accepted(s, a, "high");
    let fixed = s
        .import_arena_snapshot("test", &request("fixed", &[a]))
        .unwrap()
        .set_id
        .unwrap();
    let child = s
        .create_study_factor_set(
            Some("test"),
            &serde_json::from_value(json!({
                "name":"child", "spec":{"parent_set_id":fixed, "rolling":{
                    "step_bars":10, "window_bars":20,"eval_horizon":5,"auto_import_global":false}}
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(child.set.spec.parent_snapshot_version, Some(1));
    assert!(matches!(
        s.delete_study_factor_set(Some("test"), fixed),
        Err(FactorServiceError::Conflict(_))
    ));
    let db = Connection::open(s.path()).unwrap();
    db.execute(
        "UPDATE factors SET discovery_end_date='2024-06-01' WHERE id=?",
        [fid],
    )
    .unwrap();
    let input = ArenaSnapshotRequest {
        rebuild_set_ids: vec![child.set.id],
        ..refresh(fixed)
    };
    let preview = s.import_arena_snapshot("test", &input).unwrap();
    assert_eq!(preview.updated_ids, [fid]);
    assert_eq!(preview.rolling_set_ids, [child.set.id]);
    assert!(preview.rebuilds.is_empty());
    db.execute(
        "UPDATE study_factor_sets SET archived_at='archived' WHERE id=?",
        [child.set.id],
    )
    .unwrap();
    let commit = apply(&input, &preview);
    assert!(s.import_arena_snapshot("test", &commit).is_err());
    assert_eq!(
        s.get_study_factor_set(Some("test"), fixed)
            .unwrap()
            .set
            .snapshot_version,
        Some(1)
    );
    db.execute(
        "UPDATE study_factor_sets SET archived_at=NULL WHERE id=?",
        [child.set.id],
    )
    .unwrap();
    let updated = s
        .import_arena_snapshot_with_submitter("test", &commit, Some("researcher"))
        .unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.rebuilds.len(), 1);
    let rebuilt = &updated.rebuilds[0];
    assert_eq!(rebuilt.set.spec.parent_snapshot_version, Some(2));
    assert_ne!(rebuilt.set.id, child.set.id);
    assert_eq!(
        s.get_study_factor_set(Some("test"), child.set.id)
            .unwrap()
            .set
            .spec
            .parent_snapshot_version,
        Some(1)
    );
    assert!(
        db.prepare("SELECT 1 FROM tasks WHERE task_id=? AND submitted_by='researcher'")
            .unwrap()
            .exists([rebuilt.task_id.unwrap()])
            .unwrap()
    );
    assert_fk(&db);
}
