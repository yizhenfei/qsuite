use qsuite_lgbm::{Booster, Dataset, LgbmError, LgbmLibrary, Objective, TrainParams};
use std::sync::{Arc, Barrier};
use std::thread;

struct Task {
    library: LgbmLibrary,
    params: TrainParams,
    train: Arc<Dataset>,
    valid: Option<Arc<Dataset>>,
    x: Vec<f32>,
}

impl Task {
    fn new(objective: Objective, level: Option<i32>, seed: i32, validate: bool) -> Self {
        let library = LgbmLibrary::load_default().unwrap();
        let params = TrainParams {
            objective,
            lambdarank_truncation_level: level,
            seed,
            num_threads: 1,
            min_data_in_leaf: 2,
            num_boost_round: 4,
            ..Default::default()
        };
        let native = params.to_param_string();
        assert!(native.contains("metric=ndcg") && native.contains("eval_at=30"));
        assert!(!native.contains("label_gain"));
        let y: Vec<_> = (0..96).map(|i| ((i + i / 8) % 5) as f32).collect();
        let x: Vec<_> = y
            .iter()
            .enumerate()
            .flat_map(|(i, &v)| [v, (i % 11) as f32])
            .collect();
        let build = |reference| {
            Dataset::build_with_library(
                &library,
                &x,
                &y,
                None,
                Some(&[8; 12]),
                2,
                &params,
                reference,
            )
            .unwrap()
        };
        let train = build(None);
        let valid = validate.then(|| build(Some(&train)));
        Self {
            library,
            params,
            train,
            valid,
            x,
        }
    }

    fn run(&self) -> (String, usize, usize, Option<u64>, Vec<u64>) {
        let (model, summary) = Booster::train_on_datasets(
            Arc::clone(&self.train),
            self.valid.clone(),
            &self.params,
            || false,
        )
        .unwrap();
        assert_eq!(summary.best_valid_loss.is_some(), self.valid.is_some());
        let predict = |model: &Booster| {
            model
                .predict_row_major_f32_with_threads(
                    &self.x,
                    self.x.len() / 2,
                    2,
                    summary.best_iteration,
                    Some(1),
                )
                .unwrap()
                .into_iter()
                .map(f64::to_bits)
                .collect::<Vec<_>>()
        };
        let values = predict(&model);
        assert!(values.windows(2).any(|w| w[0] != w[1]));
        let text = model.save_model_to_string(summary.best_iteration).unwrap();
        let (loaded, iterations) = Booster::load_from_string(&self.library, &text).unwrap();
        assert_eq!(iterations, summary.best_iteration);
        assert_eq!(predict(&loaded), values);
        (
            text,
            summary.iterations_run,
            iterations,
            summary.best_valid_loss.map(f64::to_bits),
            values,
        )
    }
}

#[test]
fn independent_rankers_keep_their_serial_models_metrics_and_predictions() {
    let tasks = [
        Task::new(Objective::LambdaRank, Some(3), 42, true),
        Task::new(Objective::LambdaRank, Some(30), 1024, false),
        Task::new(Objective::RankXendcg, None, 17, true),
        Task::new(Objective::RankXendcg, None, 99, false),
    ];
    let serial = tasks.each_ref().map(Task::run);
    let start = Barrier::new(tasks.len());
    thread::scope(|scope| {
        for (task, expected) in tasks.iter().zip(serial) {
            let start = &start;
            scope.spawn(move || {
                start.wait();
                assert_eq!(task.run(), expected);
            });
        }
    });
}

#[test]
fn cancelled_ranking_does_not_need_a_valid_native_query() {
    let library = LgbmLibrary::load_default().unwrap();
    let params = TrainParams {
        objective: Objective::LambdaRank,
        min_data_in_leaf: 2,
        num_threads: 1,
        ..Default::default()
    };
    // This entry point has no query groups. Cancellation must precede BoosterCreate.
    let x: Vec<_> = (0..64).map(|i| (i % 8) as f32).collect();
    let result = Booster::train_with_cancellation(&library, &x, &x, None, 1, &params, || true);
    assert!(matches!(result, Err(LgbmError::Cancelled)));
}
