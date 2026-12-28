mod common;

use qsuite_combine::{
    CombineInputFactor, Objective, combine_fields, decode_fold_models_blob,
    encode_fold_models_blob, predict_on_view_with_runtime, run_combine_with_runtime,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::EvalContext;
use qsuite_factor::{FactorSpec, check_factor};
use sha2::{Digest, Sha256};

// Keep the original slices, including whitespace, tree text, line endings and
// the final newline. Only the single parameter belonging to this run may vary.
fn sides(raw: &str, width: usize) -> Option<(&str, &str)> {
    let marker = format!("\n[num_threads: {width}]\n");
    let (before, after) = raw.split_once(&marker)?;
    (raw.matches("[num_threads:").count() == 1
        && before.contains("\nparameters:\n")
        && !before.contains("\nend of parameters")
        && after.contains("\nend of parameters\n"))
    .then_some((before, after))
}

#[test]
fn only_one_exact_thread_parameter_is_exempt_across_widths() {
    let one = "tree\nparameters:\n[A: 1]\n[num_threads: 1]\n[B: 2]\nend of parameters\n";
    let four = "tree\nparameters:\n[A: 1]\n[num_threads: 4]\n[B: 2]\nend of parameters\n";
    assert_eq!(sides(one, 1), sides(four, 4));
    assert!(sides(four, 1).is_none());
    assert!(sides(&format!("{one}[num_threads: 1]\n"), 1).is_none());
    assert!(
        sides(
            "tree\n[num_threads: 4]\nparameters:\nend of parameters\n",
            4
        )
        .is_none()
    );
    assert_ne!(sides(one, 1), sides(&format!("x{four}"), 4));
    assert_ne!(sides(one, 1), sides(&format!("{four}\n"), 4));
}

#[test]
fn mixed_lambdarank_preserves_natural_early_stop_archive_and_predictions() {
    // Fixed market and seed. The second and third validation scores tie
    // naturally. No callback alters scores, stopping or scheduling.
    let (_dir, store, dates) = common::market(false, 64, 232);
    let (mut eval, mut config) = common::configs(&dates);
    eval.start = dates[200];
    eval.end = dates.last().copied();
    config.train_window = 128;
    config.valid_window = 32;
    config.retrain_every = 40;
    config.lgbm.objective = Objective::LambdaRank;
    config.lgbm.seed = 42;
    config.lgbm.min_data_in_leaf = 20;
    config.lgbm.num_boost_round = 4;
    config.lgbm.early_stopping_rounds = 1;
    let inputs: Vec<_> = [
        "close",
        "ts_ret(close, 3)",
        "ts_ret(close, 9)",
        "ts_ret(close, 1)",
    ]
    .into_iter()
    .enumerate()
    .map(|(i, expr)| CombineInputFactor {
        id: Some(i as i64 + 1),
        name: format!("X{i}"),
        spec: FactorSpec::parse_toml(&format!("[steps]\noutput='{expr}'")).unwrap(),
    })
    .collect();
    let checked: Vec<_> = inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect();
    let run = |width: usize| {
        let mut data = DataEngine::new(store.clone());
        let mut config = config.clone();
        config.lgbm.num_threads = width as i32;
        let report = run_combine_with_runtime(
            &mut data,
            &inputs,
            &eval,
            &config,
            None,
            Some(width),
            || false,
            None,
        )
        .unwrap();
        assert_eq!(report.folds.len(), 1);
        let fold = &report.folds[0];
        assert_eq!((fold.iterations_run, fold.best_iteration), (3, 2));
        assert_eq!(fold.best_valid_loss.unwrap().to_bits(), 0x3fefffe8ca2ab090);
        let blob = encode_fold_models_blob(&report.fold_models).unwrap();
        let models = decode_fold_models_blob(&blob).unwrap();
        assert_eq!(models, report.fold_models);
        assert_eq!(models[0].best_iteration, 2);
        let raw = models[0].model_str.clone();
        let sha = format!("{:x}", Sha256::digest(raw.as_bytes()));
        // Raw SHA-256 from the original, isolated #325 run for each width.
        let expected = match width {
            1 => "36021eeba1a6ced0958d09d3667f588eb93925b3f379ecade3d11db40fcce385",
            4 => "5684ce366c8be78b4579228aa2a757c27df7c1d8752bc0eb383e8e2db08c7375",
            _ => unreachable!(),
        };
        assert_eq!(sha, expected);
        let ctx = EvalContext::prepare(&mut data, &eval, 9, combine_fields(&checked)).unwrap();
        let signals = predict_on_view_with_runtime(
            ctx.0,
            config.preprocess,
            &checked,
            &models,
            None,
            Some(width),
            || false,
        )
        .unwrap();
        let bits: Vec<_> = signals
            .into_iter()
            .flat_map(|(date, values)| {
                values
                    .into_iter()
                    .map(move |(id, v)| (date, id, v.to_bits()))
            })
            .collect();
        assert_eq!(bits.len(), report.oos_predicted_cells);
        assert!(!bits.is_empty());
        (raw, sha, blob, bits)
    };
    let one = run(1);
    let four = run(4);
    let mixed = std::thread::scope(|s| {
        let a = s.spawn(|| run(1));
        let b = s.spawn(|| run(4));
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_eq!(one, mixed.0);
    assert_eq!(four, mixed.1);
    assert_eq!(sides(&one.0, 1).unwrap(), sides(&four.0, 4).unwrap());
    assert_eq!(one.3, four.3);
}

#[test]
fn cancelled_requests_do_not_turn_into_library_failures() {
    use qsuite_combine::CombineError;
    use qsuite_lgbm::LgbmError;
    assert!(matches!(
        CombineError::from(LgbmError::Cancelled),
        CombineError::Cancelled
    ));
    let (_dir, store, dates) = common::fixture(false);
    let (eval, config) = common::configs(&dates);
    let bad = run_combine_with_runtime(
        &mut DataEngine::new(store),
        &common::inputs(),
        &eval,
        &config,
        Some(std::path::Path::new("/nonexistent/lib_lightgbm.so")),
        Some(1),
        || false,
        None,
    );
    assert!(matches!(
        bad,
        Err(CombineError::Lgbm(LgbmError::LibraryLoad(_)))
    ));
}
