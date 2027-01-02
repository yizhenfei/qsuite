//! Offline walk-forward tests. Compare the engine's actual OOS matrix with a
//! fresh prediction from the archived model, including every missing cell.
mod common;

use qsuite_combine::*;
use qsuite_core::{
    IndexConstituent, SecurityId, SecurityIndustry, TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SECTOR_CODES, SPEC_VERSION},
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext};
use qsuite_factor::FactorSpec;
use qsuite_risk_cne5::signal_hash::day_digest;
use qsuite_store::{Cne5Source, DataStore, PartitionedTableManifest};
use serde_json::json;
use std::collections::BTreeMap;

const N: usize = 100;

fn stock(i: usize) -> SecurityId {
    format!("6000{i:02}.SH").parse().unwrap()
}

fn market() -> (tempfile::TempDir, DataStore, Vec<TradeDate>) {
    let (dir, store, dates) = common::market(false, N as u32, 125);
    // The last two stocks have, respectively, an industry outside the
    // sub-universe and no panel industry. CNE5 has its own group assignment.
    let industries = (0..N - 1)
        .map(|i| SecurityIndustry {
            security_id: stock(i),
            sector: format!("S{}", if i == 98 { 5 } else { i % 5 }),
            industry: format!("I{i}"),
            subindustry: format!("U{i}"),
            in_date: dates[0],
            out_date: None,
        })
        .collect::<Vec<_>>();
    store.publish_security_industry(&industries).unwrap();
    (dir, store, dates)
}

fn ic_config(dates: &[TradeDate]) -> (EvalConfig, CombineConfig) {
    let (mut eval, mut cfg) = common::configs(dates);
    eval.end = Some(dates[91]);
    cfg.valid_window = 0;
    cfg.linear = Some(LinearTrainParams {
        method: LinearMethod::IcIrLinear,
        non_negative: Some(false),
        shrinkage: Some(0.0),
        ..Default::default()
    });
    cfg.feature_neutralize = Some(serde_json::from_value(json!({"mode":"sector_size"})).unwrap());
    (eval, cfg)
}

fn factor(id: i64, expr: &str) -> CombineInputFactor {
    CombineInputFactor {
        id: Some(id),
        name: format!("f{id}"),
        spec: FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap(),
    }
}

fn assert_same(a: &[f64], b: &[f64]) {
    assert_eq!(a.len(), b.len());
    assert!(a.iter().any(|x| x.is_finite()));
    for (i, (x, y)) in a.iter().zip(b).enumerate() {
        assert_eq!(
            x.to_bits(),
            y.to_bits(),
            "signal matrix cell {i}: {x} vs {y}"
        );
    }
}

fn train(
    store: &DataStore,
    eval: &EvalConfig,
    cfg: &CombineConfig,
    inputs: &[CombineInputFactor],
) -> (CombineReport, Vec<f64>) {
    let (_, report, values) = run_combine_with_signals(
        &mut DataEngine::new(store.clone()),
        inputs,
        &[],
        &[],
        0,
        eval,
        cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        Default::default(),
    )
    .unwrap();
    replay(store, eval, &report, inputs, &values);
    (report, values)
}

fn replay(
    store: &DataStore,
    eval: &EvalConfig,
    report: &CombineReport,
    inputs: &[CombineInputFactor],
    values: &[f64],
) {
    let cfg = &report.combine_config;
    let mut projection = cfg.projection();
    let ids = inputs.iter().map(|i| i.id).collect::<Vec<_>>();
    projection.ts_zscore_col_indices =
        resolve_ts_zscore_col_indices(&ids, cfg.ts_zscore_factor_ids.as_deref()).unwrap();
    let models =
        decode_fold_models_blob(&encode_fold_models_blob(&report.fold_models).unwrap()).unwrap();
    let checked = inputs
        .iter()
        .map(|f| qsuite_factor::check_factor(&f.spec).unwrap())
        .collect::<Vec<_>>();
    let mut engine = DataEngine::new(store.clone());
    let fields = combine_fields_for_projection(
        &checked,
        projection.post_neutralize.as_ref(),
        projection.feature_neutralize.as_ref(),
    );
    let warmup = combine_inference_warmup_for_projection(
        &checked,
        &projection.ts_zscore_col_indices,
        projection.ts_norm_window,
        projection.post_neutralize.as_ref(),
    );
    let ctx = EvalContext::prepare(&mut engine, eval, warmup, fields).unwrap();
    let signals =
        predict_on_view_with_runtime(ctx.0, projection, &checked, &models, None, Some(2), || {
            false
        })
        .unwrap();
    assert_same(values, &signal_matrix(&ctx, signals));
    assert_eq!(
        report.oos_predicted_cells,
        values.iter().filter(|x| x.is_finite()).count()
    );
}

#[test]
fn legacy_ic_ir_null_and_omission_preserve_models_hash_and_signals_without_cne5() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut cfg) = ic_config(&dates);
    cfg.feature_neutralize = None;
    cfg.preprocess = FeaturePreprocess::CsRank;
    let mut legacy = serde_json::to_value(&cfg).unwrap();
    assert!(legacy.get("feature_neutralize").is_none());
    let omitted: CombineConfig = serde_json::from_value(legacy.clone()).unwrap();
    legacy["feature_neutralize"] = serde_json::Value::Null;
    let null: CombineConfig = serde_json::from_value(legacy).unwrap();
    assert_eq!(
        serde_json::to_vec(&omitted).unwrap(),
        serde_json::to_vec(&null).unwrap()
    );
    assert_eq!(
        omitted.canonical_dedup_key().unwrap(),
        null.canonical_dedup_key().unwrap()
    );
    let (a, x) = train(&store, &eval, &omitted, &common::inputs());
    let (b, y) = train(&store, &eval, &null, &common::inputs());
    // In the first window both raw factors and the forward returns increase
    // with stock ID every day. Constant ICs trigger the legacy equal weights.
    assert_eq!(
        a.fold_models[0].linear.as_ref().unwrap().weights,
        [0.5, 0.5]
    );
    for (i, score) in x[..10].iter().enumerate() {
        let rank = (i as f64 / 9.0 - 0.5) as f32;
        assert_eq!(score.to_bits(), f64::from(rank).to_bits());
    }
    assert!(a.folds.iter().all(|f| {
        serde_json::to_value(f)
            .unwrap()
            .get("feature_neutralize")
            .is_none()
    }));
    assert_eq!(a.combo_hash, b.combo_hash);
    assert_eq!(
        encode_fold_models_blob(&a.fold_models).unwrap(),
        encode_fold_models_blob(&b.fold_models).unwrap()
    );
    assert_same(&x, &y);
}

#[test]
fn sector_size_ic_ir_projects_before_fitting_and_excludes_only_uncovered_stocks() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    let inputs = common::inputs();
    let (projected, scores) = train(&store, &eval, &cfg, &inputs);
    for f in &projected.folds {
        let q = f.feature_neutralize.as_ref().unwrap();
        assert_eq!(f.train_samples, cfg.train_window * 99);
        assert_eq!(q.reference_cells, q.column_days * 100);
        assert_eq!(q.uncovered_exposures, q.column_days);
        assert_eq!(q.valid_cells, q.column_days * 99);
        assert_eq!(q.column_days * 99, 2 * f.pred_samples as u64);
        assert!(q.observation_digest.is_none());
    }
    for row in scores.as_chunks::<N>().0 {
        assert!(row[..99].iter().all(|s| s.is_finite()));
        assert!(row[99].is_nan());
        assert_eq!(row[98].abs().to_bits(), 0); // singleton sector
        for g in 0..5 {
            let sum = row[g..98].iter().step_by(5).sum::<f64>();
            assert!(sum.abs() < 1e-5, "sector {g} sum {sum}");
        }
    }
    cfg.feature_neutralize = None;
    let (raw, _) = train(&store, &eval, &cfg, &inputs);
    assert_ne!(raw.combo_hash, projected.combo_hash);
    assert!(
        raw.fold_models
            .iter()
            .zip(&projected.fold_models)
            .any(|(a, b)| a.linear.as_ref().unwrap().weights != b.linear.as_ref().unwrap().weights)
    );
}

#[test]
fn sector_size_expands_with_subpool_coefficients_and_respects_reference_switch() {
    let (_dir, store, dates) = market();
    let members = (0..80)
        .map(|i| {
            IndexConstituent::new("000300.SH".parse().unwrap(), stock(i), dates[0], None).unwrap()
        })
        .collect::<Vec<_>>();
    store.publish_index_constituent(&members).unwrap();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.scope_universe = Some("000300.SH".into());
    cfg.sample_filter = Some(serde_json::from_value(json!({"min_circ_cap_yi":20})).unwrap());
    let inputs = common::inputs();
    for method in [LinearMethod::EqualRank, LinearMethod::WinsorZscore] {
        cfg.linear = Some(LinearTrainParams {
            method,
            ..Default::default()
        });
        let mut prior = None;
        for (within, reference) in [(true, 50), (false, 80)] {
            cfg.rank_within_filtered = Some(within);
            cfg.predict_scope = Some(PredictScope::Filtered);
            let (filtered, x) = train(&store, &eval, &cfg, &inputs);
            cfg.predict_scope = Some(PredictScope::All);
            let (all, y) = train(&store, &eval, &cfg, &inputs);
            assert_eq!(filtered.fold_models, all.fold_models);
            let q = all.folds[0].feature_neutralize.as_ref().unwrap();
            assert_eq!(q.reference_cells, q.column_days * reference);
            for (inner, outer) in x.as_chunks::<N>().0.iter().zip(y.as_chunks::<N>().0) {
                assert_same(&inner[..50], &outer[..50]);
                assert!(inner[50..].iter().all(|x| x.is_nan()));
                assert!(outer[..98].iter().all(|x| x.is_finite()));
                assert!(outer[98..].iter().all(|x| x.is_nan()));
            }
            let first = y[0].to_bits();
            assert_ne!(prior, Some(first));
            prior = Some(first);
        }
    }
}

#[test]
fn lgbm_compacts_train_validation_and_rank_groups_and_masks_missing_ensemble_rows() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.linear = None;
    cfg.valid_window = 10;
    cfg.ensemble_seeds = Some(vec![42, 1024]);
    cfg.signal_ema_halflife = Some(2.);
    cfg.lgbm.num_boost_round = 4;
    cfg.lgbm.early_stopping_rounds = 2;
    for objective in [
        Objective::Regression,
        Objective::LambdaRank,
        Objective::RankXendcg,
    ] {
        cfg.lgbm.objective = objective;
        cfg.sample_weight_mode = if objective.is_ranking() {
            SampleWeightMode::Uniform
        } else {
            SampleWeightMode::TopHeavy
        };
        cfg.lgbm.lambdarank_truncation_level = (objective == Objective::LambdaRank).then_some(30);
        let (report, values) = train(&store, &eval, &cfg, &common::inputs());
        assert!(report.fold_models.iter().all(|m| m.members.len() == 2));
        for f in &report.folds {
            assert_eq!((f.train_samples, f.valid_samples), (30 * 99, 10 * 99));
            assert_eq!(
                f.feature_neutralize.as_ref().unwrap().valid_cells,
                2 * f.pred_samples as u64
            );
        }
        for day in values.as_chunks::<N>().0 {
            assert!(day[..99].iter().all(|v| v.is_finite()));
            assert!(day[99].is_nan());
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Snapshot {
    Original,
    RevisedReturns,
    Future(TradeDate),
    Sparse,
}

// Keep the published pair internally consistent even when only settlement
// columns change. Use the same digest and Parquet readers as a worker.
#[expect(
    clippy::float_arithmetic,
    reason = "synthetic CNE5 exposures and specific returns"
)]
fn publish_risk(store: &DataStore, dates: &[TradeDate], scenario: Snapshot) {
    store.publish_financial_report(&[]).unwrap();
    let mut m = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut session = store.begin_publish().unwrap();
    let mut years = BTreeMap::<_, Vec<_>>::new();
    let mut returns = Vec::new();
    let sparse = scenario == Snapshot::Sparse;
    let shock = if scenario == Snapshot::RevisedReturns {
        -0.035
    } else {
        0.01
    };
    for (t, &date) in dates.iter().enumerate() {
        let future = matches!(scenario, Snapshot::Future(cut) if date > cut);
        let settled = |lag: usize| !sparse && t + lag < dates.len();
        let rows = (0..N)
            .filter(|&i| !sparse || i != 97)
            .map(|i| {
                // Rank of close is affine in size until the future revision.
                let mut styles = std::array::from_fn(|k| {
                    ((i * i + 13 * k * i + 7 * t * (k + 1)) % 61) as f32 / 16.
                });
                if !future {
                    styles[0] = i as f32 / 32.;
                }
                Cne5ExposureRow {
                    security_id: stock(i),
                    trade_date: date,
                    styles,
                    sector_code: if sparse && i == 98 {
                        0
                    } else {
                        SECTOR_CODES[i % 4]
                    },
                    in_est_universe: !sparse,
                    est_weight: if sparse { 0. } else { 0.01 },
                    specific_ret_c2c: settled(1).then_some(shock),
                    specific_ret_o2o: settled(2).then_some(-shock),
                }
            })
            .collect::<Vec<_>>();
        let begin = returns.len();
        for (lag, ret_kind) in [(1, Cne5ReturnKind::C2c), (2, Cne5ReturnKind::O2o)] {
            if settled(lag) {
                returns.push(Cne5FactorReturnRow {
                    trade_date: date,
                    ret_kind,
                    country: shock,
                    styles: [shock; 10],
                    industries: [0.; 31],
                    r2: 0.2,
                    adj_r2: 0.1,
                    sample_count: N as i32,
                });
            }
        }
        let digests = day_digest(&rows, &returns[begin..]);
        m.tables
            .cne5_input_digests
            .insert(date, [digests[0].clone(), digests[1].clone()]);
        m.tables.cne5_digests.insert(date, digests);
        years.entry(date.year()).or_default().extend(rows);
    }
    let mut partitions = Vec::new();
    for (year, rows) in &mut years {
        rows.sort_by_key(|r| (r.security_id, r.trade_date));
        partitions.push(session.stage_cne5_year(*year, rows).unwrap());
    }
    m.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: partitions.iter().map(|p| p.row_count).sum(),
        partitions,
        latest_trade_date: Some(dates.last().unwrap().to_string()),
    });
    m.tables.cne5_factor_return = Some(session.stage_cne5_returns(&returns).unwrap());
    m.tables.cne5_input_source = Some(m.cne5_input_source());
    m.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: m.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    session.commit(m).unwrap();
    store.verify_cne5().unwrap();
}

#[test]
fn cne5_ic_ir_learns_from_residuals_and_ignores_settlements_and_future_revisions() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.preprocess = FeaturePreprocess::CsRank;
    cfg.feature_neutralize =
        Some(serde_json::from_value(json!({"mode":"cne5","cne5_styles":["bp","size"]})).unwrap());
    let inputs = [factor(1, "close"), factor(2, "close - open")];
    let error = run_combine(&mut DataEngine::new(store.clone()), &inputs, &eval, &cfg).unwrap_err();
    assert!(error.to_string().contains("cne5_exposure"), "{error}");
    publish_risk(&store, &dates, Snapshot::Original);
    let (first, x) = train(&store, &eval, &cfg, &inputs);
    let manifest = store.read_manifest().unwrap();
    for (f, m) in first.folds.iter().zip(&first.fold_models) {
        let q = f.feature_neutralize.as_ref().unwrap();
        let days = &dates[dates.binary_search(&f.pred_start).unwrap()
            ..=dates.binary_search(&f.pred_end).unwrap()];
        assert_eq!(
            q.observation_digest,
            Some(manifest.cne5_observation_digest(days).unwrap())
        );
        assert_eq!(q.zero_columns, days.len() as u64);
        assert_eq!(q.valid_cells, 2 * days.len() as u64 * N as u64);
        let weights = &m.linear.as_ref().unwrap().weights;
        assert_eq!(weights[0].to_bits(), 0);
        assert_eq!(weights[1].abs().to_bits(), 1_f64.to_bits());
    }
    publish_risk(&store, &dates, Snapshot::RevisedReturns);
    let (revised, y) = train(&store, &eval, &cfg, &inputs);
    assert_ne!(
        manifest.tables.cne5_digests[&dates[70]][1],
        store.read_manifest().unwrap().tables.cne5_digests[&dates[70]][1]
    );
    assert_eq!(first.folds, revised.folds);
    assert_eq!(first.fold_models, revised.fold_models);
    assert_same(&x, &y);

    let cut = first.folds[0].pred_end;
    let year = cut.year();
    let mut bars = store.read_daily_bar_year(year).unwrap();
    for bar in bars
        .iter_mut()
        .filter(|b| b.trade_date > cut && b.security_id == stock(8))
    {
        bar.open = 10.into();
        bar.low = bar.open;
    }
    store
        .publish_market_tables(&[], &BTreeMap::from([(year, bars)]), false)
        .unwrap();
    publish_risk(&store, &dates, Snapshot::Future(cut));
    let (future, z) = train(&store, &eval, &cfg, &inputs);
    let prefix = first.folds[0].pred_samples;
    assert_eq!(first.folds[0], future.folds[0]);
    assert_eq!(first.fold_models[0], future.fold_models[0]);
    assert_same(&x[..prefix], &z[..prefix]);
    assert_ne!(
        first.folds[1]
            .feature_neutralize
            .as_ref()
            .unwrap()
            .observation_digest,
        future.folds[1]
            .feature_neutralize
            .as_ref()
            .unwrap()
            .observation_digest
    );
    assert!(
        x[prefix..]
            .iter()
            .zip(&z[prefix..])
            .any(|(a, b)| a.to_bits() != b.to_bits())
    );
}

#[test]
fn cne5_controls_follow_risk_groups_not_panel_groups_or_estimation_universe() {
    let (_dir, store, dates) = market();
    publish_risk(&store, &dates, Snapshot::Sparse);
    let (eval, mut cfg) = ic_config(&dates);
    for (controls, width) in [("sector", 98), ("none", 99)] {
        cfg.feature_neutralize = Some(
            serde_json::from_value(json!({"mode":"cne5","controls":controls,"cne5_styles":["bp"]}))
                .unwrap(),
        );
        let (report, values) = train(&store, &eval, &cfg, &common::inputs());
        for f in &report.folds {
            let q = f.feature_neutralize.as_ref().unwrap();
            assert_eq!(f.train_samples, cfg.train_window * width);
            assert_eq!(q.uncovered_exposures, q.column_days * (N - width) as u64);
            assert_eq!(q.valid_cells, q.column_days * width as u64);
        }
        for row in values.as_chunks::<N>().0 {
            assert!(row[97].is_nan());
            assert_eq!(row[98].is_finite(), controls == "none");
            assert!(row[99].is_finite());
            if controls == "sector" {
                for g in 0..4 {
                    let sum = row[g..]
                        .iter()
                        .step_by(4)
                        .filter(|v| v.is_finite())
                        .sum::<f64>();
                    assert!(sum.abs() < 1e-5, "risk group {g} sum {sum}");
                }
            }
        }
    }
}

fn shard_input(s: CombineShardResult) -> CombineShardFinalInput {
    CombineShardFinalInput {
        fold_start: s.fold_start,
        fold_end: s.fold_end,
        oos_row_start: s.oos_row_start,
        oos_row_end: s.oos_row_end,
        securities_count: s.securities_count,
        folds: s.folds,
        fold_models: s.fold_models,
        per_fold_gain: s.per_fold_gain,
        per_fold_split: s.per_fold_split,
        oos_raw_signals: s.oos_raw_signals,
    }
}

#[test]
fn rolling_ic_ir_projects_only_consumed_columns_and_replays_mixed_ts_across_shards() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.extra_factor_ids = Some(vec![2, 4]);
    cfg.ts_zscore_factor_ids = Some(vec![3]);
    cfg.ts_norm_window = Some(12);
    cfg.signal_ema_halflife = Some(2.);
    cfg.post_neutralize = Some(PostNeutralizeConfig {
        style: PostNeutralizeStyle::Size,
        controls: PostNeutralizeControls::None,
        strength: 0.5,
        lookback_days: 20,
    });
    let [a, b] = common::inputs();
    let inputs = [a, b, factor(3, "ts_ret(close, 5)")];
    // ID 2 occurs in both the slice and extras. Amount is broadcast daily.
    let extras = [inputs[1].clone(), factor(4, "amount")];
    let slices = [
        CombineSlice {
            slice_seq: 0,
            effective_date: dates[0],
            factor_ids: vec![1, 2],
        },
        CombineSlice {
            slice_seq: 1,
            effective_date: dates[73],
            factor_ids: vec![2, 3],
        },
    ];
    let mut log = String::new();
    let (_, full, x) = run_combine_with_signals(
        &mut DataEngine::new(store.clone()),
        &inputs,
        &extras,
        &slices,
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        Some(&mut |e| log.push_str(&e.line)),
        None,
        Default::default(),
    )
    .unwrap();
    let mut unified = inputs.to_vec();
    unified.push(extras[1].clone());
    replay(&store, &eval, &full, &unified, &x);
    assert!(full.folds.len() >= 3);
    let mut work = std::collections::BTreeSet::new();
    for (i, (fold, model)) in full.folds.iter().zip(&full.fold_models).enumerate() {
        let cols = if i == 0 { [0, 1, 3] } else { [1, 2, 3] };
        assert_eq!(model.active_input_indices.as_deref(), Some(cols.as_slice()));
        let q = fold.feature_neutralize.as_ref().unwrap();
        let mut pred_days = 0;
        for &date in &dates {
            let predicting = (fold.pred_start..=fold.pred_end).contains(&date);
            pred_days += u64::from(predicting);
            if predicting || (fold.train_start..=fold.train_end).contains(&date) {
                for col in cols {
                    work.insert((date, col));
                }
            }
        }
        assert_eq!(q.column_days, 3 * pred_days);
        assert_eq!(q.zero_columns, pred_days);
        assert_eq!(q.valid_cells, 99 * q.column_days);
    }
    // The worker progress counter includes training and counts shared
    // history once, whereas summaries count OOS columns of the owner only.
    assert!(log.contains(&format!(" {} 列日", work.len())), "{log}");
    let shards = [1..full.folds.len(), 0..1]
        .into_iter()
        .map(|range| {
            // Exercise the same rolling history with a disk-backed training
            // window, including overlapping days and a change of active columns.
            let mut spilled = false;
            let s = run_combine_shard_with_extra_options(
                &mut DataEngine::new(store.clone()),
                &inputs,
                &extras,
                &slices,
                0,
                &eval,
                &cfg,
                None,
                range,
                || Ok((Some(2), ())),
                || false,
                Some(&mut |e| spilled |= e.line.contains("planned_bytes=")),
                None,
                CombineRuntimeOptions {
                    max_in_memory_bytes: 1,
                    ..Default::default()
                },
            )
            .unwrap();
            assert!(spilled);
            shard_input(s)
        })
        .collect();
    let (_, merged, y) = finalize_combine_with_signals(
        &mut DataEngine::new(store),
        &inputs,
        &extras,
        &slices,
        &eval,
        &cfg,
        full.factors.clone(),
        full.extra_factors.clone(),
        shards,
        || false,
    )
    .unwrap();
    assert_eq!(full.folds, merged.folds);
    assert_eq!(full.fold_models, merged.fold_models);
    assert_eq!(full.combo_hash, merged.combo_hash);
    assert_same(&x, &y);
}

#[test]
fn fixed_weights_applies_missing_policy_and_ratio_after_projecting_each_leg() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.preprocess = FeaturePreprocess::CsRank;
    let mut engine = DataEngine::new(store);
    let fields = combine_fields_for_projection(&[], None, cfg.feature_neutralize.as_ref());
    let ctx = EvalContext::prepare(&mut engine, &eval, 0, fields).unwrap();
    let mut a = BTreeMap::new();
    let mut b = BTreeMap::new();
    // A is identical on both days except for the market's changing cap.
    // B alternates between 29 and 30 usable stocks. Both omit stock 3.
    for (day, &date) in ctx.obs_dates().iter().enumerate() {
        a.insert(
            date,
            (0..N)
                .rev()
                .filter(|&i| i != 3)
                .map(|i| (stock(i), i as f64))
                .collect::<Vec<_>>(),
        );
        b.insert(
            date,
            (0..30 + day % 2)
                .filter(|&i| i != 3)
                .map(|i| (stock(i), ((i * 7) % 31) as f64))
                .collect::<Vec<_>>(),
        );
    }
    let legs = [&a, &b];
    let mut score = |policy, ratio| {
        cfg.linear = Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(1, 1.), (2, 3.)])),
            missing_policy: policy,
            min_valid_feature_ratio: ratio,
            ..Default::default()
        });
        let factors = (1..=2)
            .map(|id| CombineFactorMeta {
                id: Some(id),
                name: format!("leg{id}"),
                expr_hash: id.to_string().repeat(64),
                warmup_days: 0,
            })
            .collect();
        let (_, report, x) =
            run_fixed_weights_with_signals(&ctx, &eval, &cfg, factors, &legs, 0, || false).unwrap();
        let signals = predict_precomputed_legs_on_view(
            ctx.0,
            cfg.projection(),
            &legs,
            &report.fold_models,
            || false,
        )
        .unwrap();
        assert_same(&x, &signal_matrix(&ctx, signals));
        let q = report.folds[0].feature_neutralize.as_ref().unwrap();
        let days = ctx.obs_dates().len() as u64;
        assert_eq!(q.column_days, 2 * days);
        assert_eq!(q.insufficient_columns, days.div_ceil(2));
        assert_eq!(q.uncovered_exposures, days);
        assert_eq!(q.missing_features, days * 71 + days.div_ceil(2));
        assert_eq!(q.valid_cells, 98 * days + 30 * (days / 2));
        x
    };
    let zero = score(MissingLegPolicy::ZeroFill, 0.5);
    let renorm = score(MissingLegPolicy::Renormalize, 0.5);
    let strict = score(MissingLegPolicy::ZeroFill, 1.);
    assert!(renorm[0].abs() > 1e-4);
    for (idx, &value) in zero.iter().enumerate() {
        let i = idx % N;
        let has_b = (idx / N) % 2 == 1 && i <= 30;
        if i == 3 || i == 99 {
            assert!(value.is_nan() && renorm[idx].is_nan() && strict[idx].is_nan());
        } else if has_b {
            assert!(value.is_finite());
            assert_eq!(value.to_bits(), renorm[idx].to_bits());
            assert_eq!(value.to_bits(), strict[idx].to_bits());
        } else {
            assert!(strict[idx].is_nan() && value.is_finite());
            assert_eq!(value.to_bits(), (renorm[idx] * 0.25).to_bits());
        }
    }
}

#[test]
fn regularized_training_moments_use_daily_projection_before_next_day_entry_exclusion() {
    let (_dir, store, dates) = market();
    let (mut eval, mut cfg) = ic_config(&dates);
    eval.start = dates[110];
    eval.end = Some(dates[121]);
    cfg.sample_filter = Some(Box::new(SampleFilter {
        exclude_entry_limit_up: true,
        ..Default::default()
    }));
    cfg.label_neutralize = LabelNeutralize::SectorSize;
    let inputs = common::inputs();
    let specs = inputs.clone().map(|f| f.spec);
    for (loss, l1_ratio) in [
        (LinearLoss::Squared, 0.),
        (LinearLoss::Huber, 0.),
        (LinearLoss::Squared, 0.3),
    ] {
        cfg.linear = Some(LinearTrainParams {
            loss,
            l1_ratio,
            alpha: 0.001,
            ..Default::default()
        });
        let (report, _) = train(&store, &eval, &cfg, &inputs);
        let f = &report.folds[0];
        // Stock 0 is limit-up at entry on day 100. It must still participate
        // in fitting day 99's cross-section even though its label is dropped.
        assert_eq!(f.train_samples, 99 * cfg.train_window - 1);
        let model = report.fold_models[0].linear.as_ref().unwrap();
        for j in 0..2 {
            // Use a unit coefficient to read one projected column via the
            // independent inference path, without using any training labels.
            let mut probe = report.fold_models[0].clone();
            let lin = probe.linear.as_mut().unwrap();
            lin.feature_means.fill(0.);
            lin.feature_scales.fill(1.);
            lin.weights.fill(0.);
            lin.weights[j] = 1.;
            lin.intercept = 0.;
            let history = predict_combo_signals(
                &mut DataEngine::new(store.clone()),
                f.train_start,
                f.train_end,
                &eval.universe,
                eval.benchmark,
                0,
                cfg.projection(),
                &specs,
                &[probe],
                None,
            )
            .unwrap();
            let locked = stock(0);
            assert!(
                history[&dates[99]]
                    .iter()
                    .any(|&(id, x)| id == locked && x.abs() > 0.01)
            );
            let mut observations = Vec::new();
            for (&day, row) in history.range(f.train_start..=f.train_end) {
                for &(id, x) in row {
                    if day != dates[99] || id != locked {
                        observations.push(x);
                    }
                }
            }
            assert_eq!(observations.len(), f.train_samples);
            let mean = observations.iter().sum::<f64>() / observations.len() as f64;
            let sigma = (observations.iter().map(|x| (x - mean).powi(2)).sum::<f64>()
                / observations.len() as f64)
                .sqrt();
            assert!((model.feature_means[j] - mean).abs() < 1e-12);
            assert!((model.feature_scales[j] - sigma).abs() < 1e-12);
        }
    }
}

#[test]
fn inactive_future_feature_cannot_rescue_all_missing_rows_in_the_current_fold() {
    let (_dir, store, dates) = market();
    let (eval, mut cfg) = ic_config(&dates);
    cfg.linear = None;
    cfg.lgbm.num_boost_round = 3;
    cfg.lgbm.early_stopping_rounds = 0;
    // The first two expressions are missing on every third stock. The
    // complete third expression is already needed by the next training fold.
    let inputs = [
        factor(1, "open / (close - open)"),
        factor(2, "ts_delay(open, 1) / (close - open)"),
        factor(3, "close"),
    ];
    let slices = [
        CombineSlice {
            slice_seq: 0,
            effective_date: dates[0],
            factor_ids: vec![1, 2],
        },
        CombineSlice {
            slice_seq: 1,
            effective_date: dates[73],
            factor_ids: vec![2, 3],
        },
    ];
    let (_, report, values) = run_combine_with_signals(
        &mut DataEngine::new(store.clone()),
        &inputs,
        &[],
        &slices,
        0,
        &eval,
        &cfg,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        Default::default(),
    )
    .unwrap();
    replay(&store, &eval, &report, &inputs, &values);
    let first = &report.folds[0];
    let q = first.feature_neutralize.as_ref().unwrap();
    assert_eq!(q.missing_features, 34 * q.column_days);
    assert_eq!(q.uncovered_exposures, 0);
    assert_eq!(first.train_samples, 66 * cfg.train_window);
    assert_eq!(report.folds[1].train_samples, 99 * cfg.train_window);
    for (day, row) in values.as_chunks::<N>().0.iter().enumerate() {
        for (i, x) in row.iter().enumerate() {
            assert_eq!(
                x.is_finite(),
                i != 99 && (day >= cfg.retrain_every || i % 3 != 0),
                "day {day}, stock {i}"
            );
        }
    }
}
