mod common;

use common::{configs, fixture, inputs};
use qsuite_combine::{CombineInputFactor, FeaturePreprocess};
use qsuite_eval::EvalContext;
use qsuite_factor::FactorSpec;

#[test]
fn parallel_features_match_serial_reports_models_and_predictions_bit_for_bit() {
    use qsuite_combine::{predict_on_view_with_runtime, run_combine_with_runtime};
    use qsuite_factor::check_factor;
    let (_dir, store, dates) = fixture(false);
    let (eval, mut config) = configs(&dates);
    let mut inputs = inputs().to_vec();
    for expr in ["open", "high", "low", "ts_ret(open, 2)", "ts_ret(close, 4)"] {
        inputs.push(CombineInputFactor {
            id: None,
            name: expr.into(),
            spec: FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap(),
        });
    }
    let checked = inputs
        .iter()
        .map(|f| check_factor(&f.spec).unwrap())
        .collect::<Vec<_>>();
    for mode in [
        FeaturePreprocess::None,
        FeaturePreprocess::CsZscore,
        FeaturePreprocess::CsRank,
    ] {
        config.preprocess = mode;
        let run = |threads| {
            let mut data = qsuite_data_engine::DataEngine::new(store.clone());
            let report = run_combine_with_runtime(
                &mut data,
                &inputs,
                &eval,
                &config,
                None,
                Some(threads),
                || false,
                None,
            )
            .unwrap();
            let ctx = EvalContext::prepare(
                &mut data,
                &eval,
                4,
                qsuite_combine::combine_fields(&checked),
            )
            .unwrap();
            let signals = predict_on_view_with_runtime(
                ctx.0,
                mode,
                &checked,
                &report.fold_models,
                None,
                Some(threads),
                || false,
            )
            .unwrap();
            let bits = signals
                .into_iter()
                .map(|(date, values)| {
                    (
                        date,
                        values
                            .into_iter()
                            .map(|(id, v)| (id, v.to_bits()))
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<Vec<_>>();
            (
                serde_json::to_vec(&report).unwrap(),
                serde_json::to_vec(&report.fold_models).unwrap(),
                bits,
            )
        };
        let serial = run(1);
        let parallel = run(4);
        assert!(serial.0 == parallel.0, "report differs for {mode:?}");
        assert!(serial.1 == parallel.1, "fold models differ for {mode:?}");
        assert_eq!(serial.2, parallel.2);
    }
}
