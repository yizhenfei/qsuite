use super::*;
use qsuite_core::TradeDate;
use qsuite_factor_types::{
    combine::FEATURE_NEUTRALIZE_VERSION,
    eval::EvalConfig,
    gru::{GruMineCandidate, GruTrainConfig},
};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Debug, Default)]
struct Calendar(Mutex<Vec<(String, Vec<TradeDate>)>>);

fn calendar() -> Vec<TradeDate> {
    let start: TradeDate = "2020-01-01".parse().unwrap();
    (-60..15)
        .map(|i| TradeDate::from_days_since_epoch(start.days_since_epoch() + i).unwrap())
        .collect()
}

impl CombineCalendarSource for Calendar {
    fn current_snapshot(&self) -> Option<String> {
        Some("visible".into())
    }
    fn trading_dates(&self, _: Option<&str>) -> Option<Vec<TradeDate>> {
        Some(calendar())
    }
    fn cne5_observation_digest(
        &self,
        snapshot: &str,
        dates: &[TradeDate],
    ) -> Result<String, String> {
        self.0
            .lock()
            .unwrap()
            .push((snapshot.to_owned(), dates.to_vec()));
        if snapshot == "broken" {
            return Err("missing partition 2020".into());
        }
        Ok("observation-revision".into())
    }
}

#[test]
fn feature_neutralize_plan_previews_and_rechecks_bound_snapshot() {
    let fixture = Fixture::new();
    let source = Arc::new(Calendar::default());
    let store = fixture.store.clone().with_combine_calendar(source.clone());
    create_accepted(&store, "price", "open");
    create_accepted(&store, "high", "high");
    let request = |feature: serde_json::Value| {
        serde_json::from_value::<CreateStudyCombineRunInput>(json!({
            "combine_config":{"linear":{"method":"equal_rank"},"feature_neutralize":feature}
        }))
        .unwrap()
    };
    for f in [serde_json::Value::Null, json!({"mode":"sector_size"})] {
        let input = request(f);
        let result = store.dry_run_study_combine(None, &input).unwrap();
        assert_eq!(
            result["resolved_config"]["feature_neutralize"].is_object(),
            input.combine_config.feature_neutralize.is_some()
        );
    }
    assert!(source.0.lock().unwrap().is_empty());
    let cne = request(json!({"mode":"cne5","cne5_styles":["bp","size"]}));
    let preview = store.dry_run_study_combine(None, &cne).unwrap();
    assert_eq!(
        preview["feature_requirements"]["cne5_observation_digest"],
        "observation-revision"
    );
    let dates = calendar();
    assert_eq!(
        source.0.lock().unwrap()[0],
        ("visible".into(), dates[59..73].to_vec())
    );
    let run = store.create_study_combine_run(None, &cne).unwrap();
    let equivalent =
        request(json!({"mode":"cne5","controls":"sector","cne5_styles":["size","bp"]}));
    assert!(matches!(
        store.create_study_combine_run(None, &equivalent),
        Err(FactorServiceError::Conflict(_))
    ));
    let db = Connection::open(store.path()).unwrap();
    let raw: String = db
        .query_row(
            "SELECT training_plan_json FROM study_combine_runs WHERE task_id=?",
            [run.id],
            |r| r.get(0),
        )
        .unwrap();
    let plan: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(
        plan["feature_neutralize_version"],
        FEATURE_NEUTRALIZE_VERSION
    );
    assert_eq!(
        plan["feature_neutralize"]["cne5_styles"],
        json!(["size", "bp"])
    );
    let run = store.mark_study_combine_run_running(run.id).unwrap();
    db.execute("INSERT INTO task_checkpoints(task_id,snapshot_ref,updated_at,schema_version,commit_seq,cursor_json) VALUES(?,'broken','now',1,1,'{}') ON CONFLICT(task_id) DO UPDATE SET snapshot_ref='broken'", [run.id]).unwrap();
    assert!(
        matches!(store.combine_execution(&run),Err(FactorServiceError::Conflict(message)) if message.contains("broken") && message.contains("partition"))
    );
    db.execute(
        "UPDATE task_checkpoints SET snapshot_ref='pinned' WHERE task_id=?",
        [run.id],
    )
    .unwrap();
    store.combine_execution(&run).unwrap();
    let digest:String=db.query_row("SELECT json_extract(training_plan_json,'$.cne5_observation_digest') FROM study_combine_runs WHERE task_id=?",[run.id],|row|row.get(0)).unwrap();
    assert_eq!(digest, "observation-revision");
    assert_eq!(source.0.lock().unwrap().last().unwrap().0, "pinned");
    store.combine_execution(&run).unwrap();
    db.execute("UPDATE study_combine_runs SET training_plan_json=json_set(training_plan_json,'$.cne5_observation_digest','stale') WHERE task_id=?", [run.id]).unwrap();
    assert!(
        matches!(store.combine_execution(&run),Err(FactorServiceError::Conflict(message)) if message.contains("observations changed"))
    );
}

#[test]
fn feature_neutralize_gru_dates_include_sequence_steps_and_exclude_embargo() {
    let dates = calendar();
    let eval = EvalConfig::new(dates[60]);
    let candidates = [2, 3]
        .into_iter()
        .map(|seq_len| GruMineCandidate {
            trial_index: seq_len,
            train_config: GruTrainConfig {
                seq_len,
                train_window: 20,
                valid_window: 5,
                retrain_every: 20,
                embargo_days: Some(5),
                label_horizon: 1,
                feature_neutralize: Some(serde_json::from_value(json!({"mode":"cne5"})).unwrap()),
                ..Default::default()
            },
        })
        .collect::<Vec<_>>();
    let required = FactorService::gru_feature_dates(&eval, &candidates, &[], &dates).unwrap();
    let expected: Vec<_> = dates[22..44]
        .iter()
        .chain(&dates[47..54])
        .chain(&dates[57..73])
        .copied()
        .collect();
    assert_eq!(required, expected);
}
