mod gru_holdout;
use super::*;
use qsuite_core::*;
use qsuite_factor_types::FactorSourceSpec;
use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams, PredictScope};
use serde_json::json;

const INDICES: [&str; 2] = ["000852.SH", "000906.SH"];

fn market(f: &Fixture, dates: &[TradeDate]) -> qsuite_data_engine::DataEngine {
    let engine = build_style_market(&f.dir, 128, dates);
    let mut listings = Vec::new();
    let mut bars = Vec::new();
    let mut members = Vec::new();
    let months = dates
        .windows(2)
        .enumerate()
        .filter_map(|(i, d)| (d[0].month() != d[1].month()).then_some(i))
        .collect::<Vec<_>>();
    let switch = months[6] + 1;
    let stock = |col: usize| format!("600{col:03}.SH").parse::<SecurityId>().unwrap();
    for name in ["000300.SH", "000852.SH", "000905.SH", "000906.SH"] {
        let id = name.parse().unwrap();
        listings.push(SecurityInfo::index(id, name, dates[0], None).unwrap());
        for &date in dates {
            let p = Decimal::from(1200);
            bars.push(IndexDailyBar::new(id, date, p, p, p, p, p, 100, p).unwrap());
        }
        // 800 is the union of 300 and 500. Exchange stocks 0 and 64 at month end.
        if name == "000300.SH" {
            members.push(IndexConstituent::new(id, stock(0), dates[switch], None).unwrap());
            members
                .push(IndexConstituent::new(id, stock(64), dates[0], Some(dates[switch])).unwrap());
        }
        let cols = match name {
            "000300.SH" => 65..96,
            "000905.SH" => 96..128,
            _ => continue,
        };
        for col in cols {
            members.push(IndexConstituent::new(id, stock(col), dates[0], None).unwrap());
        }
    }
    engine
        .store()
        .publish_index_snapshot(None, &listings[1..], &bars, &members)
        .unwrap();
    let mut weights = Vec::new();
    for (start, &t) in [months[0], months[6]].iter().enumerate() {
        for col in start..start + 64 {
            weights.push(IndexWeight {
                index_id: INDICES[0].parse().unwrap(),
                security_id: stock(col),
                trade_date: dates[t],
                weight: Decimal::new(15625, 6),
            });
        }
    }
    engine.store().publish_index_weight(&weights).unwrap();
    qsuite_data_engine::DataEngine::new(qsuite_store::DataStore::new(f.dir.join("market")))
}

fn setup() -> (
    Fixture,
    StudyRecord,
    qsuite_data_engine::DataEngine,
    Vec<TradeDate>,
) {
    setup_with_policy(HoldoutCombinePolicy::RollingContinuation)
}

fn setup_with_policy(
    policy: HoldoutCombinePolicy,
) -> (
    Fixture,
    StudyRecord,
    qsuite_data_engine::DataEngine,
    Vec<TradeDate>,
) {
    let f = Fixture::empty();
    let epoch = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let dates = (0..300)
        .map(|i| TradeDate::from_days_since_epoch(epoch + i + i / 5 * 2).unwrap())
        .collect::<Vec<_>>();
    let engine = market(&f, &dates);
    let segments = [(100, 219), (220, 299)].map(|(start, end)| StudySegmentInput {
        name: format!("s{start}"),
        start_date: dates[start].to_string(),
        end_date: Some(dates[end].to_string()),
    });
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let mut input = study_input("multi-pool", &segments, &phases);
    input.min_list_days = 0;
    input.neutralize = "none";
    input.ignore_discovery_watermark = true;
    input.holdout_policy = policy;
    let study = f.store.create_study(input).unwrap();
    let db = Connection::open(f.store.path()).unwrap();
    for (name, expr) in [
        ("r1", "close / open - 1"),
        ("r2", "volume / ts_sma(volume, 5, 2) - 1"),
        ("r3", "ts_std(close, 5) / close"),
    ] {
        let factor = create_manual_in_study(
            &f.store,
            study.id,
            Some(name),
            &format!("[steps]\noutput = '{expr}'"),
        );
        db.execute(
            "UPDATE study_factors SET status='evaluated' WHERE study_id=? AND factor_id=?",
            [study.id, factor.id],
        )
        .unwrap();
    }
    (f, study, engine, dates)
}

fn build(
    f: &Fixture,
    target: &str,
    engine: &mut qsuite_data_engine::DataEngine,
    scope: &str,
) -> StudyFactorSetDetail {
    let input: CreateStudyFactorSetInput = serde_json::from_value(json!({
        "source_kind":"derived", "name":format!("rolling-{scope}"),
        "spec":{"scope_universe":scope,"rolling":{"step_bars":40,"window_bars":60,
        "eval_horizon":1,"head_quantile":0.25,"auto_import_global":false},"max_factors":3,
        "max_abs_rank_corr":1.0, "exact_orthogonal":true}
    }))
    .unwrap();
    let created = f
        .store
        .create_study_factor_set(Some(target), &input)
        .unwrap();
    let id = created.set.build_task_id.unwrap();
    let db = Connection::open(f.store.path()).unwrap();
    db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [id])
        .unwrap();
    let built = f
        .store
        .execute_study_factor_set_build(id, engine, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute("UPDATE tasks SET status='completed' WHERE task_id=?", [id])
        .unwrap();
    assert_eq!(built.set.spec.scope_universe.as_deref(), Some(scope));
    assert!(built.slices.len() >= 2);
    built
}

fn model(set_id: Option<i64>, name: &str) -> CreateStudyCombineRunInput {
    CreateStudyCombineRunInput {
        target_name: Some(name.into()),
        description: None,
        base_factor_id: None,
        factor_set_id: set_id,
        input_factor_ids: None,
        combine_config: CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                ..Default::default()
            }),
            label_horizon: 1,
            retrain_every: 20,
            train_window: 40,
            valid_window: 10,
            ..Default::default()
        },
        tags: vec![],
    }
}

#[test]
fn inherited_and_explicit_scopes_freeze_distinct_models_under_one_holdout_lock() {
    let (f, study, mut data, _) = setup();
    let target = study.id.to_string();
    let db = Connection::open(f.store.path()).unwrap();
    let blobs = f.dir.join("blobs");
    let sets = INDICES.map(|index| build(&f, &target, &mut data, index));
    assert_ne!(
        sets[0].slices[0].eval_config_hash,
        sets[1].slices[0].eval_config_hash
    );
    let mut models: Vec<(i64, String)> = Vec::new();
    for (idx, set) in sets.iter().enumerate() {
        let mut input = model(Some(set.set.id), &format!("scope_{idx}"));
        if idx == 0 {
            input.combine_config.linear = None;
            input.combine_config.lgbm.num_boost_round = 4;
            input.combine_config.lgbm.early_stopping_rounds = 2;
            input.combine_config.lgbm.num_leaves = 4;
        } else {
            input.base_factor_id = Some(models[0].0);
            input.combine_config.predict_scope = Some(PredictScope::All);
        }
        let preview = f
            .store
            .dry_run_study_combine(Some(&target), &input)
            .unwrap();
        assert_eq!(preview["selection_universe"], INDICES[idx]);
        assert_eq!(preview["train_universe"], INDICES[idx]);
        assert_eq!(
            preview["predict_universe"],
            if idx == 0 { INDICES[0] } else { "all-stock" }
        );
        input.combine_config.scope_universe = Some(INDICES[1 - idx].to_owned());
        for err in [
            f.store
                .dry_run_study_combine(Some(&target), &input)
                .unwrap_err(),
            f.store
                .create_study_combine_run(Some(&target), &input)
                .unwrap_err(),
        ] {
            assert!(err.to_string().contains("scope_universe"), "{err}");
        }
        input.combine_config.scope_universe = Some(INDICES[idx].into());
        assert_eq!(
            preview,
            f.store
                .dry_run_study_combine(Some(&target), &input)
                .unwrap()
        );
        input.combine_config.scope_universe = None;
        let run = f
            .store
            .create_study_combine_run(Some(&target), &input)
            .unwrap();
        assert_eq!(
            run.combine_config.scope_universe.as_deref(),
            Some(INDICES[idx])
        );
        let done = f
            .store
            .execute_study_combine_run(run.id, &mut data, &blobs, None, Some(2), None)
            .unwrap();
        let id = done.result_factor_id.unwrap();
        let spec = f
            .store
            .get_factor_detail_in_study(Some(study.id), &id.to_string())
            .unwrap()
            .lgbm_spec
            .unwrap();
        assert_eq!(spec.train_universe, INDICES[idx]);
        assert_eq!(spec.selection_universe.as_deref(), Some(INDICES[idx]));
        if idx == 1 {
            let diff = spec.combine_diff.as_ref().unwrap();
            assert_eq!(diff.base_factor_id, models[0].0);
            let change = |field: &str| {
                let item = diff
                    .param_changes
                    .iter()
                    .find(|c| c.field == field)
                    .unwrap();
                (item.before.as_str(), item.after.as_str())
            };
            assert_eq!(change("scope_universe"), (INDICES[0], INDICES[1]));
            assert_eq!(change("predict_scope"), ("训练池内合格股票", "课题股票池"));
        }
        let raw: String = db
            .query_row(
                "SELECT training_plan_json FROM factor_combine_specs WHERE factor_id=?",
                [id],
                |r| r.get(0),
            )
            .unwrap();
        let frozen: serde_json::Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(frozen["scope"]["scope_universe"], INDICES[idx]);
        assert_eq!(
            frozen["source"]["Rolling"]["spec"]["scope_universe"],
            INDICES[idx]
        );
        assert_eq!(
            frozen["scope"]["predict_scope"],
            if idx == 0 { "filtered" } else { "all" }
        );
        assert!(spec.oos_predicted_cells > 0);
        db.execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=? AND factor_id=?",
            [study.id, id],
        )
        .unwrap();
        models.push((id, spec.model_blob_sha256));
    }
    assert_ne!(models[0].0, models[1].0);
    for set in sets {
        assert!(
            f.store
                .delete_study_factor_set(Some(&target), set.set.id)
                .unwrap()
        );
    }
    f.store.advance_study(&target).unwrap();
    assert_eq!(
        f.store
            .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs, None, None)
            .unwrap(),
        2
    );
    for (idx, (id, old_blob)) in models.into_iter().enumerate() {
        let segment = f
            .store
            .get_segment_combine_model(id, study.id, 2)
            .unwrap()
            .unwrap();
        assert_ne!(segment.model_blob_sha256, old_blob);
        let spec = f
            .store
            .get_factor_detail_in_study(Some(study.id), &id.to_string())
            .unwrap()
            .lgbm_spec
            .unwrap();
        assert_eq!(spec.model_blob_sha256, old_blob);
        assert_eq!(spec.train_universe, INDICES[idx]);
        assert_eq!(spec.selection_universe.as_deref(), Some(INDICES[idx]));
        let source = f
            .store
            .get_factor_source_spec_for_study_segment(id, study.id, 2)
            .unwrap();
        let FactorSourceSpec::Combine {
            sampling: Some(s),
            train_universe,
            ..
        } = source
        else {
            panic!("missing scoped projection")
        };
        assert_eq!(s.scope_universe.as_deref(), Some(INDICES[idx]));
        assert_eq!(train_universe.to_string(), INDICES[idx]);
    }
    assert_fk(&db);
}

#[test]
fn pit_selection_and_training_scope_remain_distinct_after_deletion_and_replay_checks_the_plan() {
    let (f, study, mut data, dates) = setup();
    let target = study.id.to_string();
    let db = Connection::open(f.store.path()).unwrap();
    let blobs = f.dir.join("blobs");
    let input: CreateStudyFactorSetInput = serde_json::from_value(json!({
        "source_kind":"derived","name":"scoped_pit",
        "spec":{"scope_universe":INDICES[1],"eval_end":dates[192],"max_factors":3}
    }))
    .unwrap();
    let set = f
        .store
        .create_study_factor_set(Some(&target), &input)
        .unwrap();
    let task = set.set.build_task_id.unwrap();
    db.execute("UPDATE tasks SET status='running' WHERE task_id=?", [task])
        .unwrap();
    let built = f
        .store
        .execute_study_factor_set_build(task, &mut data, Some(&ComputePool::new(2)), None)
        .unwrap()
        .unwrap();
    db.execute(
        "UPDATE tasks SET status='completed' WHERE task_id=?",
        [task],
    )
    .unwrap();
    assert!(built.factor_ids.len() >= 2);

    let scoped = model(Some(set.set.id), "pit_model");
    let mut explicit = model(None, "direct_model");
    explicit.input_factor_ids = Some(built.factor_ids);
    explicit.combine_config.scope_universe = Some(INDICES[1].into());
    let mut models = Vec::new();
    for (input, selection) in [(scoped, INDICES[1]), (explicit, "all-stock")] {
        let run = f
            .store
            .create_study_combine_run(Some(&target), &input)
            .unwrap();
        assert_eq!(run.selection_universe.as_deref(), Some(selection));
        let done = f
            .store
            .execute_study_combine_run(run.id, &mut data, &blobs, None, Some(2), None)
            .unwrap();
        models.push((done.result_factor_id.unwrap(), selection));
    }
    assert_ne!(models[0].0, models[1].0);
    assert!(
        f.store
            .delete_study_factor_set(Some(&target), set.set.id)
            .unwrap()
    );
    for (id, selection) in models {
        let spec = f
            .store
            .get_factor_detail_in_study(Some(study.id), &id.to_string())
            .unwrap()
            .lgbm_spec
            .unwrap();
        assert_eq!(spec.train_universe, INDICES[1]);
        assert_eq!(spec.selection_universe.as_deref(), Some(selection));
        assert!(f.store.get_factor_source_spec(id).is_ok());
        db.execute("UPDATE factor_combine_specs SET training_plan_json=json_set(training_plan_json,'$.scope.predict_scope','all') WHERE factor_id=?",[id]).unwrap();
        let err = f.store.get_factor_source_spec(id).unwrap_err();
        assert!(err.to_string().contains("scope_universe"), "{err}");
        db.execute(
            "UPDATE factor_combine_specs SET training_plan_json=NULL WHERE factor_id=?",
            [id],
        )
        .unwrap();
        assert!(f.store.get_factor_source_spec(id).is_err());
    }
    assert_fk(&db);
}

#[test]
fn scoped_ema_replay_starts_on_first_constituent_date_of_zero_parameter_model() {
    let (f, study, engine, dates) = setup_with_policy(HoldoutCombinePolicy::FrozenLastFold);
    let target = study.id.to_string();
    let blobs = f.dir.join("blobs");
    let db = Connection::open(f.store.path()).unwrap();
    // Seg1 starts at dates[100]. Its first observed signal is dates[99].
    // Expressions can warm up on the parent before the index exists.
    let first = dates[99];
    let name = "000016.SH";
    let index = name.parse().unwrap();
    let members = (0..64)
        .map(|col| {
            let stock = format!("600{col:03}.SH").parse().unwrap();
            IndexConstituent::new(index, stock, first, None).unwrap()
        })
        .collect::<Vec<_>>();
    engine
        .store()
        .publish_index_snapshot(
            None,
            &[SecurityInfo::index(index, name, first, None).unwrap()],
            &[],
            &members,
        )
        .unwrap();
    let mut data = qsuite_data_engine::DataEngine::new(engine.store().clone());
    let ids = db
        .prepare("SELECT factor_id FROM study_factors WHERE study_id=? ORDER BY factor_id")
        .unwrap()
        .query_map([study.id], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let mut input = model(None, "first_ema");
    input.input_factor_ids = Some(ids);
    input.combine_config.scope_universe = Some(name.into());
    input.combine_config.signal_ema_halflife = Some(3.0);
    assert_eq!(input.combine_config.required_history_days(), 0);
    let run = f
        .store
        .create_study_combine_run(Some(&target), &input)
        .unwrap();
    let done = f
        .store
        .execute_study_combine_run(run.id, &mut data, &blobs, None, Some(2), None)
        .unwrap();
    let id = done.result_factor_id.unwrap();
    let spec = f
        .store
        .get_factor_detail_in_study(Some(study.id), &id.to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    assert_eq!(spec.folds.len(), 1);
    assert_eq!(spec.folds[0].pred_start, first);
    assert!(spec.oos_predicted_cells > 0);
    db.execute(
        "UPDATE study_factors SET status='accepted' WHERE study_id=? AND factor_id=?",
        [study.id, id],
    )
    .unwrap();
    f.store.advance_study(&target).unwrap();
    assert_eq!(
        f.store
            .evaluate_accepted_lgbm_on_segment(study.id, 2, &mut data, &blobs, None, None)
            .unwrap(),
        1
    );
    let detail = f
        .store
        .get_factor_full_detail_in_study(Some(study.id), &id.to_string())
        .unwrap();
    let holdout = detail
        .evals
        .iter()
        .find(|e| e.summary.start_date == dates[220].to_string())
        .unwrap();
    let daily = &holdout.detail.scope_coverage.as_ref().unwrap().daily;
    assert_eq!(daily.first().unwrap().date, dates[219]);
    assert_eq!(daily.last().unwrap().date, dates[297]);
    assert!(daily.iter().all(|day| day.signal_count == 64));
}

#[test]
fn frozen_last_fold_keeps_parent_eligibility_and_coverage_when_mounted_on_a_native_index() {
    let (f, study, mut data, dates) = setup();
    let target = study.id.to_string();
    let blobs = f.dir.join("blobs");
    let set = build(&f, &target, &mut data, INDICES[1]);
    let run = f
        .store
        .create_study_combine_run(Some(&target), &model(Some(set.set.id), "mounted"))
        .unwrap();
    let done = f
        .store
        .execute_study_combine_run(run.id, &mut data, &blobs, None, Some(2), None)
        .unwrap();
    let id = done.result_factor_id.unwrap();
    let segments = [(100, 219), (220, 299)].map(|(first, last)| StudySegmentInput {
        name: format!("test_{first}"),
        start_date: dates[first].to_string(),
        end_date: Some(dates[last].to_string()),
    });
    let phases = [
        binding(PhaseKind::FactorScreening, 1),
        binding(PhaseKind::FactorCombine, 1),
        binding(PhaseKind::HoldoutAudit, 2),
    ];
    let host = f
        .store
        .create_study(CreateStudyInput {
            universe: "000905.SH",
            benchmark: "000905.SH",
            min_list_days: 600,
            neutralize: "none",
            holdout_policy: HoldoutCombinePolicy::FrozenLastFold,
            ..study_input("native_index", &segments, &phases)
        })
        .unwrap();
    let db = Connection::open(f.store.path()).unwrap();
    db.execute(
        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
        VALUES(?,?,'accepted','seeded','2021-01-01','2021-01-01')",
        [host.id, id],
    )
    .unwrap();
    f.store.advance_study(&host.id.to_string()).unwrap();
    assert_eq!(
        f.store
            .evaluate_accepted_lgbm_on_segment(host.id, 2, &mut data, &blobs, None, None)
            .unwrap(),
        1
    );
    assert!(
        f.store
            .get_segment_combine_model(id, host.id, 2)
            .unwrap()
            .is_none()
    );
    let details = f
        .store
        .get_factor_full_detail_in_study(Some(host.id), &id.to_string())
        .unwrap();
    let report = details
        .evals
        .iter()
        .find(|e| e.summary.universe == "000905.SH")
        .unwrap();
    assert_eq!(report.summary.benchmark, "000905.SH");
    assert_eq!(report.summary.min_list_days, 600);
    let coverage = report.detail.scope_coverage.as_ref().unwrap();
    assert!(!coverage.daily.is_empty());
    assert!(coverage.daily.iter().all(|day| (
        day.universe_count,
        day.prediction_count,
        day.signal_count
    ) == (128, 64, 64)));
    assert_eq!(details.lgbm_spec.unwrap().train_universe, INDICES[1]);
}
