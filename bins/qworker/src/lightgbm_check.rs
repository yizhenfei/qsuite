//! Offline release probe. Exercise the same loader and FFI as a compute request
//! without opening a worker configuration, connecting or reading market data.
use qsuite_lgbm::{Booster, LgbmLibrary, TrainParams};
use std::path::Path;

pub(super) fn run(path: Option<&Path>) -> Result<(), Box<dyn std::error::Error>> {
    let library = LgbmLibrary::load(path)?;
    let params = TrainParams {
        num_threads: 2,
        num_boost_round: 2,
        min_data_in_leaf: 2,
        ..Default::default()
    };
    let x: Vec<_> = (0..64).map(|i| (i % 8) as f32).collect();
    let (model, summary) =
        Booster::train_with_library(&library, &x, &x, Some((&x, &x)), 1, &params)?;
    let best = summary.best_iteration;
    let raw = model.save_model_to_string(best)?;
    let (reload, rounds) = Booster::load_cancellable(&library, &raw, Some(1), &|| false)?;
    let before = model.predict_row_major_f32_with_threads(&x, x.len(), 1, best, Some(2))?;
    let after = reload.predict_row_major_f32_with_threads(&x, x.len(), 1, rounds, Some(1))?;
    if rounds == 0
        || rounds != best
        || before.len() != x.len()
        || !before.iter().all(|v| v.is_finite())
        || !before
            .into_iter()
            .map(f64::to_bits)
            .eq(after.into_iter().map(f64::to_bits))
    {
        return Err("LightGBM reload or prediction check failed".into());
    }
    let (lightgbm, libgomp) = library.runtime_sha256();
    println!(
        "{}",
        serde_json::json!({
            "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
            "lightgbm_sha256": lightgbm,
            "libgomp_sha256": libgomp,
            "predictions_verified": x.len(),
        })
    );
    Ok(())
}
