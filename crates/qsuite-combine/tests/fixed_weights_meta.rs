#[expect(dead_code, reason = "only fixture() helper from common is used")]
mod common;

use qsuite_combine::{
    CombineConfig, CombineFactorMeta, CombineInputFactor, FeaturePreprocess, LinearFoldModel,
    LinearMethod, LinearTrainParams, MissingLegPolicy, PostNeutralizeConfig,
    PostNeutralizeControls, PostNeutralizeStyle, decode_fold_models_blob, encode_fold_models_blob,
    predict_linear_row, predict_linear_row_f64, predict_precomputed_legs_on_view,
    preprocess_section, run_combine, run_precomputed_fixed_weights,
};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalConfigExt, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor::{FactorSpec, FieldSet};
use std::collections::BTreeMap;

fn eval_cfg(start: TradeDate, end: TradeDate) -> EvalConfig {
    let mut cfg = EvalConfig::new(start);
    cfg.end = Some(end);
    cfg.universe = UniverseSpec::AllStock;
    cfg.benchmark = Some("000300.SH".parse().unwrap());
    cfg.min_list_days = 0;
    cfg.neutralize = Some(NeutralizeMode::None);
    cfg
}

#[test]
fn fixed_weights_zero_fill_vs_renormalize_exact_values() {
    let weights = vec![0.7, 0.3];
    let model_zf = LinearFoldModel {
        intercept: 0.0,
        weights: weights.clone(),
        feature_means: vec![0.0, 0.0],
        feature_scales: vec![1.0, 1.0],
        selected_alpha: 0.0,
        min_valid_feature_ratio: 0.0,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    let model_rn = LinearFoldModel {
        missing_policy: MissingLegPolicy::Renormalize,
        ..model_zf.clone()
    };

    // When all legs are finite, ZeroFill and Renormalize match identically.
    let full = [2.0_f32, -1.0_f32];
    let zf_full = predict_linear_row(&model_zf, &full);
    let rn_full = predict_linear_row(&model_rn, &full);
    assert!((zf_full - 1.1).abs() < 1e-12);
    assert!((rn_full - 1.1).abs() < 1e-12);

    // When leg 1 (weight 0.3) is missing (NaN), ZeroFill yields 0.7 * 2.0 = 1.4,
    // while Renormalize rescales by valid weight sum 0.7 -> 2.0.
    let partial = [2.0_f32, f32::NAN];
    let zf_part = predict_linear_row(&model_zf, &partial);
    let rn_part = predict_linear_row(&model_rn, &partial);
    assert!((zf_part - 1.4).abs() < 1e-12);
    assert!((rn_part - 2.0).abs() < 1e-12);
    assert!((predict_linear_row_f64(&model_zf, &[2.0, f64::NAN]) - 1.4).abs() < 1e-12);
    assert!((predict_linear_row_f64(&model_rn, &[2.0, f64::NAN]) - 2.0).abs() < 1e-12);

    // When all legs are NaN, both return NaN.
    assert!(predict_linear_row(&model_zf, &[f32::NAN, f32::NAN]).is_nan());
    assert!(predict_linear_row(&model_rn, &[f32::NAN, f32::NAN]).is_nan());
}

#[test]
fn legacy_v3_blob_without_missing_policy_defaults_to_zero_fill() {
    // Construct a legacy V3 JSON bundle lacking the new `missing_policy` field.
    let legacy_json = serde_json::json!({
        "version": 3,
        "folds": [{
            "fold_index": 0,
            "pred_start": "2025-01-02",
            "pred_end": "2025-01-10",
            "best_iteration": 1,
            "model_str": "",
            "linear": {
                "intercept": 0.0_f64.to_bits(),
                "weights": [0.5_f64.to_bits(), 0.5_f64.to_bits()],
                "feature_means": [0.0_f64.to_bits(), 0.0_f64.to_bits()],
                "feature_scales": [1.0_f64.to_bits(), 1.0_f64.to_bits()],
                "selected_alpha": 0.0_f64.to_bits(),
                "min_valid_feature_ratio": 0.0_f64.to_bits()
            }
        }]
    });
    let encoded =
        zstd::stream::encode_all(serde_json::to_vec(&legacy_json).unwrap().as_slice(), 3).unwrap();
    let decoded = decode_fold_models_blob(&encoded).unwrap();
    assert_eq!(decoded.len(), 1);
    let lin = decoded[0].linear.as_ref().unwrap();
    assert_eq!(lin.missing_policy, MissingLegPolicy::ZeroFill);

    // Renormalize round-trips through V3 CAS codec cleanly.
    let mut with_rn = decoded;
    with_rn[0].linear.as_mut().unwrap().missing_policy = MissingLegPolicy::Renormalize;
    let reencoded = encode_fold_models_blob(&with_rn).unwrap();
    let redecoded = decode_fold_models_blob(&reencoded).unwrap();
    assert_eq!(
        redecoded[0].linear.as_ref().unwrap().missing_policy,
        MissingLegPolicy::Renormalize
    );
}

#[test]
fn fixed_weights_scaled_dedup_and_validation_rules() {
    let mk = |w1: f64, w2: f64, pp: FeaturePreprocess, mp: MissingLegPolicy| CombineConfig {
        preprocess: pp,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(101, w1), (205, w2)])),
            missing_policy: mp,
            ..Default::default()
        }),
        ..Default::default()
    };

    let c1 = mk(
        0.5,
        0.5,
        FeaturePreprocess::CsZscore,
        MissingLegPolicy::ZeroFill,
    );
    let c2 = mk(
        1.0,
        1.0,
        FeaturePreprocess::CsZscore,
        MissingLegPolicy::ZeroFill,
    );
    assert!(c1.validate().is_ok());
    assert!(c2.validate().is_ok());
    assert_eq!(
        c1.canonical_dedup_key().unwrap(),
        c2.canonical_dedup_key().unwrap()
    );

    let c3 = mk(
        0.3,
        0.6,
        FeaturePreprocess::CsRank,
        MissingLegPolicy::Renormalize,
    );
    let c4 = mk(
        1.0,
        2.0,
        FeaturePreprocess::CsRank,
        MissingLegPolicy::Renormalize,
    );
    assert_eq!(
        c3.canonical_dedup_key().unwrap(),
        c4.canonical_dedup_key().unwrap()
    );
    assert_ne!(
        c1.canonical_dedup_key().unwrap(),
        c3.canonical_dedup_key().unwrap()
    );

    // Different missing_policy produces distinct dedup key.
    let c_rn = mk(
        0.5,
        0.5,
        FeaturePreprocess::CsZscore,
        MissingLegPolicy::Renormalize,
    );
    assert_ne!(
        c1.canonical_dedup_key().unwrap(),
        c_rn.canonical_dedup_key().unwrap()
    );

    // JSON string keys deserialize cleanly into BTreeMap<i64, f64>.
    let parsed: CombineConfig = serde_json::from_str(
        r#"{"preprocess":"cs_rank","linear":{"method":"fixed_weights","weights":{"101":0.7,"205":0.3},"missing_policy":"renormalize"}}"#,
    )
    .unwrap();
    assert!(parsed.validate().is_ok());
    assert_eq!(parsed.auto_name_prefix(), "fw");
    assert!(parsed.is_zero_param_linear());
    assert_eq!(parsed.required_history_days(), 0);

    // Validation rejections:
    assert!(
        mk(
            0.0,
            1.0,
            FeaturePreprocess::CsZscore,
            MissingLegPolicy::ZeroFill
        )
        .validate()
        .is_err()
    );
    assert!(
        mk(
            -0.2,
            1.0,
            FeaturePreprocess::CsZscore,
            MissingLegPolicy::ZeroFill
        )
        .validate()
        .is_err()
    );
    assert!(
        mk(
            0.5,
            0.5,
            FeaturePreprocess::None,
            MissingLegPolicy::ZeroFill
        )
        .validate()
        .is_err()
    );
    assert!(
        mk(
            0.5,
            0.5,
            FeaturePreprocess::TsZscore,
            MissingLegPolicy::ZeroFill
        )
        .validate()
        .is_err()
    );

    // clip_sigma rejected on cs_rank for fixed_weights.
    let mut bad_sigma = mk(
        0.5,
        0.5,
        FeaturePreprocess::CsRank,
        MissingLegPolicy::ZeroFill,
    );
    bad_sigma.linear.as_mut().unwrap().clip_sigma = Some(2.5);
    assert!(bad_sigma.validate().is_err());

    // missing_policy=renormalize rejected on non-fixed_weights.
    let bad_mp = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::WinsorZscore,
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(bad_mp.validate().is_err());
}

#[test]
fn precomputed_multi_leg_meta_combine_exact_zscore_rank_and_post_neutralize() {
    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let eval = eval_cfg(dates[30], dates[70]);
    let request = eval.data_request(25, FieldSet::new()).unwrap();
    let ctx = EvalContext(engine.prepare(&request).unwrap());
    let secs: Vec<SecurityId> = ctx
        .panel()
        .securities
        .iter()
        .map(|s| s.security_id)
        .collect();
    let obs = ctx.obs_dates().to_vec();

    // Synthesize two heterogeneous leg signal maps; drop leg 1 for sec[0] on obs[5].
    let mut leg_a: BTreeMap<TradeDate, Vec<(SecurityId, f64)>> = BTreeMap::new();
    let mut leg_b: BTreeMap<TradeDate, Vec<(SecurityId, f64)>> = BTreeMap::new();
    for (r, &date) in obs.iter().enumerate() {
        let mut row_a = Vec::new();
        let mut row_b = Vec::new();
        for (c, &sec) in secs.iter().enumerate() {
            row_a.push((sec, (c as f64 + 1.0) * 1.5 + (r as f64) * 0.1));
            if !(r == 5 && c == 0) {
                row_b.push((sec, (secs.len() - c) as f64 * 2.0 - (r as f64) * 0.05));
            }
        }
        leg_a.insert(date, row_a);
        leg_b.insert(date, row_b);
    }

    // Verify exact cs_rank + renormalize vs zero_fill on missing day obs[5].
    for (policy, check_renorm) in [
        (MissingLegPolicy::ZeroFill, false),
        (MissingLegPolicy::Renormalize, true),
    ] {
        let cfg = CombineConfig {
            preprocess: FeaturePreprocess::CsRank,
            linear: Some(LinearTrainParams {
                method: LinearMethod::FixedWeights,
                weights: Some(BTreeMap::from([(11, 0.7), (22, 0.3)])),
                missing_policy: policy,
                ..Default::default()
            }),
            ..Default::default()
        };
        let factors = vec![
            CombineFactorMeta {
                id: Some(11),
                name: "leg_a".into(),
                expr_hash: "a".repeat(64),
                warmup_days: 0,
            },
            CombineFactorMeta {
                id: Some(22),
                name: "leg_b".into(),
                expr_hash: "b".repeat(64),
                warmup_days: 0,
            },
        ];
        let (_scope, report) =
            run_precomputed_fixed_weights(&ctx, &eval, &cfg, factors, &[&leg_a, &leg_b], 0, || {
                false
            })
            .unwrap();
        assert_eq!(report.folds.len(), 1);
        assert!(report.oos_predicted_cells > 0);
        assert_eq!(report.feature_importance.len(), 2);
        assert!(
            (report.feature_importance[0].mean_coef.unwrap() - 0.7).abs() < 1e-12
                && (report.feature_importance[1].mean_coef.unwrap() - 0.3).abs() < 1e-12
        );

        let pred_signals = predict_precomputed_legs_on_view(
            ctx.0,
            cfg.projection(),
            &[&leg_a, &leg_b],
            &report.fold_models,
            || false,
        )
        .unwrap();
        let d5 = obs[5];
        // Compute expected cs_rank for sec[0] on d5 (leg_a present, leg_b missing).
        let mut sec_a: Vec<(usize, f64)> = leg_a[&d5]
            .iter()
            .enumerate()
            .map(|(i, &(_, v))| (i, v))
            .collect();
        preprocess_section(&mut sec_a, FeaturePreprocess::CsRank, None);
        let z_a0 = sec_a.iter().find(|&&(i, _)| i == 0).unwrap().1;
        let expected_s0 = if check_renorm { z_a0 } else { 0.7 * z_a0 };
        let actual_s0 = pred_signals[&d5]
            .iter()
            .find(|&&(s, _)| s == secs[0])
            .unwrap()
            .1;
        assert!(
            (actual_s0 - expected_s0).abs() < 1e-10,
            "policy={policy}: actual={actual_s0} expected={expected_s0}"
        );
    }

    // Verify all-expr fixed_weights through standard run_combine matches scaled equivalent combo_hash.
    let f1 = CombineInputFactor {
        id: Some(10),
        name: "f1".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'close / open - 1'").unwrap(),
    };
    let f2 = CombineInputFactor {
        id: Some(20),
        name: "f2".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'volume / ts_mean(volume, 5) - 1'")
            .unwrap(),
    };
    let cfg_a = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(10, 0.6), (20, 0.4)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let cfg_b = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(10, 3.0), (20, 2.0)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let r_a = run_combine(&mut engine, &[f1.clone(), f2.clone()], &eval, &cfg_a).unwrap();
    let r_b = run_combine(&mut engine, &[f1.clone(), f2.clone()], &eval, &cfg_b).unwrap();
    assert_eq!(r_a.combo_hash, r_b.combo_hash);

    // Optional post_neutralize works cleanly when explicitly enabled and changes combo_hash.
    let cfg_pn = CombineConfig {
        post_neutralize: Some(PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 10,
            strength: 0.5,
            controls: PostNeutralizeControls::None,
        }),
        ..cfg_a
    };
    let r_pn = run_combine(&mut engine, &[f1, f2], &eval, &cfg_pn).unwrap();
    assert_ne!(r_a.combo_hash, r_pn.combo_hash);
    assert!(r_pn.oos_predicted_cells > 0);
}

#[test]
fn legacy_v3_zero_fill_predict_linear_row_is_zero_ulp_bit_exact() {
    let model = LinearFoldModel {
        intercept: 0.1,
        weights: vec![0.2, 0.3],
        feature_means: vec![0.0, 0.0],
        feature_scales: vec![1.0, 1.0],
        selected_alpha: 1.0,
        min_valid_feature_ratio: 0.0,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    let out = predict_linear_row(&model, &[1.0_f32, 1.0_f32]);
    assert_eq!(out.to_bits(), 0x3fe3_3333_3333_3334);
    let out_f64 = predict_linear_row_f64(&model, &[1.0_f64, 1.0_f64]);
    assert_eq!(out_f64.to_bits(), 0x3fe3_3333_3333_3334);
}

#[test]
fn fixed_weights_dedup_distinguishes_tiny_weights_and_sign_without_truncation() {
    let make = |w1: f64, w2: f64, w3: f64| CombineConfig {
        preprocess: FeaturePreprocess::CsRank,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(1, w1), (2, w2), (3, w3)])),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };
    let cfg_a = make(1.0, 1e-13, 3e-13);
    let cfg_b = make(1.0, 3e-13, 1e-13);
    cfg_a.validate().unwrap();
    cfg_b.validate().unwrap();
    assert_ne!(
        cfg_a.canonical_dedup_key().unwrap(),
        cfg_b.canonical_dedup_key().unwrap(),
        "tiny distinct leg weights must not collide via decimal truncation"
    );

    // Opposite-sign weights in canonical_weight_hash_entries must never collide.
    let pos = LinearTrainParams {
        method: LinearMethod::FixedWeights,
        weights: Some(BTreeMap::from([(1, 1.0), (2, 2.0)])),
        ..Default::default()
    };
    let neg = LinearTrainParams {
        method: LinearMethod::FixedWeights,
        weights: Some(BTreeMap::from([(1, -1.0), (2, -2.0)])),
        ..Default::default()
    };
    assert_ne!(
        pos.canonical_weight_hash_entries(),
        neg.canonical_weight_hash_entries(),
        "opposite-sign weights must remain distinct under max(|w|) normalization"
    );

    // Extreme dynamic range underflow [1e-200, 1e200, 1.0] must fail upfront in validate().
    let underflow = make(1e-200, 1e200, 1.0);
    assert!(underflow.validate().is_err());

    // sample_filter on fixed_weights must fail upfront in validate().
    let mut with_filter = make(0.6, 0.3, 0.1);
    with_filter.sample_filter = Some(Box::new(
        serde_json::from_str(r#"{"exclude_st": true}"#).unwrap(),
    ));
    assert!(with_filter.validate().is_err());
}

#[test]
fn fixed_weights_rejects_duplicate_json_weight_keys_and_duplicate_input_ids() {
    let dup_json = r#"{
        "preprocess": "cs_zscore",
        "linear": {
            "method": "fixed_weights",
            "weights": { "1": -1.0, "1": 2.0, "2": 1.0 }
        }
    }"#;
    let err = serde_json::from_str::<CombineConfig>(dup_json).unwrap_err();
    assert!(
        err.to_string().contains("duplicate factor id 1"),
        "unexpected error: {err}"
    );
}

#[test]
fn fixed_weights_types_validation_and_serde_edge_cases() {
    use std::str::FromStr;

    // LinearMethod::from_str & MissingLegPolicy Display/FromStr.
    assert_eq!(
        LinearMethod::from_str("fixed_weights").unwrap(),
        LinearMethod::FixedWeights
    );
    assert!(LinearMethod::from_str("unknown_method").is_err());
    assert_eq!(MissingLegPolicy::ZeroFill.to_string(), "zero_fill");
    assert_eq!(MissingLegPolicy::Renormalize.to_string(), "renormalize");
    assert_eq!(
        MissingLegPolicy::from_str("zero_fill").unwrap(),
        MissingLegPolicy::ZeroFill
    );
    assert_eq!(
        MissingLegPolicy::from_str("renormalize").unwrap(),
        MissingLegPolicy::Renormalize
    );
    assert!(MissingLegPolicy::from_str("drop").is_err());

    // deserialize_opt_factor_weights: null, omitted, invalid key, non-map.
    let null_cfg: CombineConfig =
        serde_json::from_str(r#"{"linear":{"method":"regularized","weights":null}}"#).unwrap();
    assert!(null_cfg.linear.as_ref().unwrap().weights.is_none());
    assert!(
        null_cfg
            .linear
            .as_ref()
            .unwrap()
            .canonical_weight_hash_entries()
            .is_empty()
    );
    let bad_key = serde_json::from_str::<CombineConfig>(
        r#"{"linear":{"method":"fixed_weights","weights":{"abc":1.0,"2":1.0}}}"#,
    );
    assert!(bad_key.is_err());
    let bad_type = serde_json::from_str::<CombineConfig>(
        r#"{"linear":{"method":"fixed_weights","weights":[1.0,2.0]}}"#,
    );
    assert!(bad_type.is_err());

    // LinearTrainParams::normalized_weights edge failures.
    for raw in [
        BTreeMap::from([(1, 1.0)]),
        BTreeMap::from([(0, 0.5), (2, 0.5)]),
        BTreeMap::from([(1, -0.5), (2, 0.5)]),
        BTreeMap::from([(1, f64::NAN), (2, 0.5)]),
        BTreeMap::from([(1, 1e-200), (2, 1e200), (3, 1.0)]),
    ] {
        let lp = LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(raw),
            ..Default::default()
        };
        assert!(lp.normalized_weights().is_none());
    }

    // LinearTrainParams::validate & CombineConfig::validate error branches.
    let base_fw = || CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(1, 0.6), (2, 0.4)])),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut cfg = CombineConfig {
        linear: Some(LinearTrainParams {
            method: LinearMethod::Regularized,
            weights: Some(BTreeMap::from([(1, 0.5), (2, 0.5)])),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(cfg.validate().is_err());

    cfg.linear.as_mut().unwrap().weights = None;
    cfg.linear.as_mut().unwrap().missing_policy = MissingLegPolicy::Renormalize;
    assert!(cfg.validate().is_err());

    for mut bad in [
        {
            let mut c = base_fw();
            c.linear.as_mut().unwrap().alpha_grid = Some(vec![1.0]);
            c
        },
        {
            let mut c = base_fw();
            c.linear.as_mut().unwrap().weights = None;
            c
        },
        {
            let mut c = base_fw();
            c.linear.as_mut().unwrap().weights = Some(BTreeMap::from([(1, 1.0)]));
            c
        },
        {
            let mut c = base_fw();
            c.linear.as_mut().unwrap().weights = Some(BTreeMap::from([(0, 0.5), (2, 0.5)]));
            c
        },
        {
            let mut c = base_fw();
            c.linear.as_mut().unwrap().weights = Some(BTreeMap::from([(1, -0.5), (2, 0.5)]));
            c
        },
        {
            let mut c = base_fw();
            c.preprocess = FeaturePreprocess::None;
            c
        },
        {
            let mut c = base_fw();
            c.preprocess = FeaturePreprocess::CsRank;
            c.linear.as_mut().unwrap().clip_sigma = Some(2.5);
            c
        },
        {
            let mut c = base_fw();
            c.extra_factor_ids = Some(vec![99]);
            c
        },
        {
            let mut c = base_fw();
            c.rank_within_filtered = Some(false);
            c
        },
    ] {
        assert!(
            bad.validate().is_err(),
            "expected validation failure: {bad:?}"
        );
        let _ = &mut bad;
    }
}

#[test]
fn linear_row_and_precomputed_engine_error_branches() {
    use qsuite_combine::{
        CombineFactorMeta, FoldModelSnapshot, Projection, predict_precomputed_legs_on_view,
        run_precomputed_fixed_weights,
    };

    // predict_linear_row & predict_linear_row_f64 edge cases.
    let m_zf = LinearFoldModel {
        intercept: 0.0,
        weights: vec![0.5, 0.5],
        feature_means: vec![0.0, 0.0],
        feature_scales: vec![0.0, 1.0],
        selected_alpha: 0.0,
        min_valid_feature_ratio: 0.8,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    assert!(predict_linear_row(&m_zf, &[1.0]).is_nan());
    assert!(predict_linear_row_f64(&m_zf, &[1.0]).is_nan());
    assert!(predict_linear_row(&m_zf, &[1.0, f32::NAN]).is_nan());
    assert!(predict_linear_row_f64(&m_zf, &[1.0, f64::NAN]).is_nan());

    let m_ratio = LinearFoldModel {
        feature_scales: vec![1.0, 1.0],
        ..m_zf.clone()
    };
    assert!(predict_linear_row(&m_ratio, &[1.0, f32::NAN]).is_nan());
    assert!(predict_linear_row_f64(&m_ratio, &[1.0, f64::NAN]).is_nan());

    let m_rn = LinearFoldModel {
        missing_policy: MissingLegPolicy::Renormalize,
        ..m_ratio.clone()
    };
    assert!(predict_linear_row(&m_rn, &[f32::NAN, f32::NAN]).is_nan());
    assert!(predict_linear_row_f64(&m_rn, &[f64::NAN, f64::NAN]).is_nan());
    assert!(predict_linear_row(&m_rn, &[1.0, f32::NAN]).is_nan());
    assert!(predict_linear_row_f64(&m_rn, &[1.0, f64::NAN]).is_nan());

    let m_zero_w = LinearFoldModel {
        weights: vec![0.0, 0.0],
        min_valid_feature_ratio: 0.0,
        ..m_rn.clone()
    };
    assert!(predict_linear_row(&m_zero_w, &[1.0, 2.0]).is_nan());
    assert!(predict_linear_row_f64(&m_zero_w, &[1.0, 2.0]).is_nan());

    // resolve_fixed_weights_for_ids & run_precomputed_fixed_weights & predict_precomputed_legs_on_view errors.
    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let eval = eval_cfg(dates[30], dates[50]);

    let f1 = CombineInputFactor {
        id: None,
        name: "f1".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'close / open - 1'").unwrap(),
    };
    let f2 = CombineInputFactor {
        id: Some(20),
        name: "f2".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = '(high - low) / close'").unwrap(),
    };
    let fw_cfg = CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(BTreeMap::from([(10, 0.6), (20, 0.4)])),
            ..Default::default()
        }),
        ..Default::default()
    };
    // Missing id on input.
    let err = run_combine(&mut engine, &[f1.clone(), f2.clone()], &eval, &fw_cfg).unwrap_err();
    assert!(
        err.to_string().contains("factor id"),
        "unexpected error: {err}"
    );
    // Duplicate id on inputs.
    let err = run_combine(&mut engine, &[f2.clone(), f2.clone()], &eval, &fw_cfg).unwrap_err();
    assert!(
        err.to_string().contains("duplicate"),
        "unexpected error: {err}"
    );
    // Input id not in weights map.
    let f3 = CombineInputFactor {
        id: Some(99),
        ..f2.clone()
    };
    let err = run_combine(&mut engine, &[f2.clone(), f3.clone()], &eval, &fw_cfg).unwrap_err();
    assert!(
        err.to_string().contains("not found") || err.to_string().contains("missing"),
        "unexpected error: {err}"
    );
    // Mismatched input count vs weights map count.
    let f1_ok = CombineInputFactor { id: Some(10), ..f1 };
    let err = run_combine(&mut engine, &[f1_ok, f2, f3], &eval, &fw_cfg).unwrap_err();
    assert!(err.to_string().contains("count"), "unexpected error: {err}");

    // Direct run_precomputed_fixed_weights & predict_precomputed_legs_on_view validation errors.
    let ctx = qsuite_eval::EvalContext::prepare(
        &mut engine,
        &eval,
        0,
        qsuite_combine::combine_fields_for_projection(&[], None, None),
    )
    .unwrap();
    let empty_sig = BTreeMap::new();
    let meta1 = CombineFactorMeta {
        id: Some(10),
        name: "a".into(),
        expr_hash: "h1".into(),
        warmup_days: 0,
    };
    let meta2 = CombineFactorMeta {
        id: Some(20),
        name: "b".into(),
        expr_hash: "h2".into(),
        warmup_days: 0,
    };
    // Non-fixed_weights config rejected.
    let non_fw = CombineConfig::default();
    let err = run_precomputed_fixed_weights(
        &ctx,
        &eval,
        &non_fw,
        vec![meta1.clone(), meta2.clone()],
        &[&empty_sig, &empty_sig],
        0,
        || false,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("fixed_weights"),
        "unexpected error: {err}"
    );
    // Mismatched leg_signals count rejected.
    let err = run_precomputed_fixed_weights(
        &ctx,
        &eval,
        &fw_cfg,
        vec![meta1, meta2],
        &[&empty_sig],
        0,
        || false,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("at least 2") || err.to_string().contains("matching"),
        "unexpected error: {err}"
    );
    // predict_precomputed_legs_on_view errors: <2 legs, non-linear fold, wrong weight len.
    let proj = Projection {
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: None,
        feature_neutralize: None,
        post_neutralize: None,
        winsor_clip_sigma: Some(3.0),
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
    };
    let valid_fold = FoldModelSnapshot {
        fold_index: 0,
        pred_start: dates[30],
        pred_end: dates[50],
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![0.6, 0.4],
            feature_means: vec![0.0, 0.0],
            feature_scales: vec![1.0, 1.0],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.0,
            missing_policy: MissingLegPolicy::ZeroFill,
        }),
        active_input_indices: None,
    };
    let err = predict_precomputed_legs_on_view(
        ctx.0,
        proj.clone(),
        &[&empty_sig],
        std::slice::from_ref(&valid_fold),
        || false,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("at least two"),
        "unexpected error: {err}"
    );
    let tree_fold = FoldModelSnapshot {
        linear: None,
        model_str: "tree".into(),
        ..valid_fold.clone()
    };
    let err = predict_precomputed_legs_on_view(
        ctx.0,
        proj.clone(),
        &[&empty_sig, &empty_sig],
        &[tree_fold],
        || false,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("linear"),
        "unexpected error: {err}"
    );
    let wrong_dim_fold = FoldModelSnapshot {
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![0.5, 0.3, 0.2],
            feature_means: vec![0.0; 3],
            feature_scales: vec![1.0; 3],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.0,
            missing_policy: MissingLegPolicy::ZeroFill,
        }),
        ..valid_fold
    };
    let err = predict_precomputed_legs_on_view(
        ctx.0,
        proj,
        &[&empty_sig, &empty_sig],
        &[wrong_dim_fold],
        || false,
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("weight") || err.to_string().contains("dimension"),
        "unexpected error: {err}"
    );
}

#[test]
fn scaled_weights_exact_canonical_dedup_and_bit_exact_compute() {
    let make_cfg = |pairs: &[(i64, f64)]| CombineConfig {
        preprocess: FeaturePreprocess::CsZscore,
        linear: Some(LinearTrainParams {
            method: LinearMethod::FixedWeights,
            weights: Some(pairs.iter().copied().collect()),
            missing_policy: MissingLegPolicy::Renormalize,
            ..Default::default()
        }),
        ..Default::default()
    };

    // 1. Exact QA A2 cases: (4, 43) vs (8, 86) vs (0.4, 4.3) vs scientific/decimal/reverse/leg-order.
    let base_4_43 = make_cfg(&[(1, 4.0), (4, 43.0)]);
    let base_key = base_4_43.canonical_dedup_key().unwrap();
    let base_norm = base_4_43
        .linear
        .as_ref()
        .unwrap()
        .normalized_weights()
        .unwrap();
    for equiv in [
        vec![(1, 8.0), (4, 86.0)],
        vec![(1, 0.4), (4, 4.3)],
        vec![(4, 4.3), (1, 0.4)], // reordered legs
        vec![(1, 0.04), (4, 0.43)],
        vec![(1, 4e-1), (4, 4.3e0)],
        vec![(1, 4e-200), (4, 43e-200)],
        vec![(1, 4e200), (4, 43e200)],
        vec![(1, 1.2), (4, 12.9)],
        vec![(1, 2.0), (4, 21.5)],
    ] {
        let cfg = make_cfg(&equiv);
        assert_eq!(
            cfg.canonical_dedup_key().unwrap(),
            base_key,
            "scaled weights {equiv:?} must share canonical_dedup_key with (4, 43)"
        );
        let norm = cfg.linear.as_ref().unwrap().normalized_weights().unwrap();
        assert_eq!(
            norm.get(&1).unwrap().to_bits(),
            base_norm.get(&1).unwrap().to_bits(),
            "scaled weights {equiv:?} must produce bit-exact normalized weight for leg 1"
        );
        assert_eq!(
            norm.get(&4).unwrap().to_bits(),
            base_norm.get(&4).unwrap().to_bits(),
            "scaled weights {equiv:?} must produce bit-exact normalized weight for leg 4"
        );
    }

    // 2. Exact QA A2 case 2: (59, 81) vs (118, 162) vs (0.59, 0.81) vs scientific.
    let base_59_81 = make_cfg(&[(2, 59.0), (4, 81.0)]);
    let key_59_81 = base_59_81.canonical_dedup_key().unwrap();
    let norm_59_81 = base_59_81
        .linear
        .as_ref()
        .unwrap()
        .normalized_weights()
        .unwrap();
    for equiv in [
        vec![(2, 118.0), (4, 162.0)],
        vec![(2, 0.59), (4, 0.81)],
        vec![(4, 0.81), (2, 0.59)],
        vec![(2, 5.9e-5), (4, 8.1e-5)],
        vec![(2, 5.9e100), (4, 8.1e100)],
    ] {
        let cfg = make_cfg(&equiv);
        assert_eq!(cfg.canonical_dedup_key().unwrap(), key_59_81);
        let norm = cfg.linear.as_ref().unwrap().normalized_weights().unwrap();
        assert_eq!(
            norm.get(&2).unwrap().to_bits(),
            norm_59_81.get(&2).unwrap().to_bits()
        );
        assert_eq!(
            norm.get(&4).unwrap().to_bits(),
            norm_59_81.get(&4).unwrap().to_bits()
        );
    }

    // 3. True near-neighbor differences must remain strictly distinct (zero fuzzy bucketing).
    assert_ne!(
        base_key,
        make_cfg(&[(1, 4.0), (4, 43.000_000_000_000_01)])
            .canonical_dedup_key()
            .unwrap()
    );
    assert_ne!(
        key_59_81,
        make_cfg(&[(2, 59.0), (4, 81.000_000_000_000_01)])
            .canonical_dedup_key()
            .unwrap()
    );
    assert_ne!(
        make_cfg(&[(1, 1.0), (2, 1e-13), (3, 3e-13)])
            .canonical_dedup_key()
            .unwrap(),
        make_cfg(&[(1, 1.0), (2, 3e-13), (3, 1e-13)])
            .canonical_dedup_key()
            .unwrap()
    );

    // 4. Extreme finite values & exponent-split path & underflow rejection.
    let tiny_a = make_cfg(&[(1, 1e-300), (2, 2e-300)]);
    let huge_a = make_cfg(&[(1, 1e300), (2, 2e300)]);
    assert_eq!(
        tiny_a.canonical_dedup_key().unwrap(),
        huge_a.canonical_dedup_key().unwrap()
    );
    assert_eq!(
        tiny_a
            .linear
            .as_ref()
            .unwrap()
            .normalized_weights()
            .unwrap()[&1]
            .to_bits(),
        huge_a
            .linear
            .as_ref()
            .unwrap()
            .normalized_weights()
            .unwrap()[&1]
            .to_bits()
    );

    // Wide exponent span (> u128, exercises exponent-split path) stays bit-exact under scaling!
    let wide_a = make_cfg(&[(1, 1e-150), (2, 1e150)]);
    let wide_b = make_cfg(&[(1, 1e-100), (2, 1e200)]);
    assert_eq!(
        wide_a.canonical_dedup_key().unwrap(),
        wide_b.canonical_dedup_key().unwrap()
    );
    let wn_a = wide_a
        .linear
        .as_ref()
        .unwrap()
        .normalized_weights()
        .unwrap();
    let wn_b = wide_b
        .linear
        .as_ref()
        .unwrap()
        .normalized_weights()
        .unwrap();
    assert_eq!(wn_a[&1].to_bits(), wn_b[&1].to_bits());
    assert_eq!(wn_a[&2].to_bits(), wn_b[&2].to_bits());
    assert!(wn_a[&1] > 0.0 && wn_a[&1].is_finite());

    // Extreme underflow rejected cleanly.
    assert!(
        make_cfg(&[(1, 1e-200), (2, 1e200), (3, 1.0)])
            .linear
            .as_ref()
            .unwrap()
            .normalized_weights()
            .is_none()
    );
    assert!(
        make_cfg(&[(1, f64::from_bits(1)), (2, 3.0)])
            .linear
            .as_ref()
            .unwrap()
            .normalized_weights()
            .is_none()
    );
    let max_half = make_cfg(&[(1, f64::MAX / 4.0), (2, f64::MAX / 2.0)]);
    assert!(
        max_half
            .linear
            .as_ref()
            .unwrap()
            .normalized_weights()
            .is_some()
    );
    // Diagnostic coverage for zero & non-finite entries in canonical_weight_hash_entries.
    let diag = LinearTrainParams {
        method: LinearMethod::FixedWeights,
        weights: Some(BTreeMap::from([(1, 0.0), (2, f64::NAN)])),
        ..Default::default()
    };
    let entries = diag.canonical_weight_hash_entries();
    assert_eq!(entries.get("1").map(String::as_str), Some("0"));
    assert_eq!(entries.get("2").map(String::as_str), Some("non_finite"));

    // 5. End-to-end bit-exact compute & evaluation: (4, 43) vs (0.4, 4.3) and (59, 81) vs (0.59, 0.81).
    let (_dir, store, dates) = common::fixture(false);
    let mut engine = DataEngine::new(store);
    let eval = eval_cfg(dates[30], dates[50]);
    let spec1 = FactorSpec::parse_toml("[steps]\noutput='close / open - 1'").unwrap();
    let spec2 = FactorSpec::parse_toml("[steps]\noutput='(high - low) / close'").unwrap();
    let sig1 = qsuite_combine::compute_factor_signals(
        &mut engine,
        eval.start,
        eval.end.unwrap(),
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        &spec1,
    )
    .unwrap();
    let sig2 = qsuite_combine::compute_factor_signals(
        &mut engine,
        eval.start,
        eval.end.unwrap(),
        &eval.universe,
        eval.benchmark,
        eval.min_list_days,
        &spec2,
    )
    .unwrap();
    let ctx = qsuite_eval::EvalContext::prepare(
        &mut engine,
        &eval,
        0,
        qsuite_combine::combine_fields_for_projection(&[], None, None),
    )
    .unwrap();
    for (id_a, id_b, w_a1, w_b1, w_a2, w_b2) in [
        (1_i64, 4_i64, 4.0_f64, 43.0_f64, 0.4_f64, 4.3_f64),
        (2_i64, 4_i64, 59.0_f64, 81.0_f64, 0.59_f64, 0.81_f64),
    ] {
        let metas = vec![
            CombineFactorMeta {
                id: Some(id_a),
                name: format!("f{id_a}"),
                expr_hash: format!("h{id_a}"),
                warmup_days: 0,
            },
            CombineFactorMeta {
                id: Some(id_b),
                name: format!("f{id_b}"),
                expr_hash: format!("h{id_b}"),
                warmup_days: 0,
            },
        ];
        let cfg1 = make_cfg(&[(id_a, w_a1), (id_b, w_b1)]);
        let cfg2 = make_cfg(&[(id_a, w_a2), (id_b, w_b2)]);
        let (sha1, rep1) = run_precomputed_fixed_weights(
            &ctx,
            &eval,
            &cfg1,
            metas.clone(),
            &[&sig1, &sig2],
            0,
            || false,
        )
        .unwrap();
        let (sha2, rep2) =
            run_precomputed_fixed_weights(&ctx, &eval, &cfg2, metas, &[&sig1, &sig2], 0, || false)
                .unwrap();
        assert_eq!(sha1, sha2);
        assert_eq!(rep1.combo_hash, rep2.combo_hash);
        assert_eq!(
            rep1.eval.portfolio.ir.map(f64::to_bits),
            rep2.eval.portfolio.ir.map(f64::to_bits)
        );
        assert_eq!(
            rep1.eval.rank_ic.mean.map(f64::to_bits),
            rep2.eval.rank_ic.mean.map(f64::to_bits)
        );
        let lw1 = &rep1.fold_models[0].linear.as_ref().unwrap().weights;
        let lw2 = &rep2.fold_models[0].linear.as_ref().unwrap().weights;
        assert_eq!(
            lw1.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
            lw2.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
        let p1 = predict_precomputed_legs_on_view(
            ctx.0,
            cfg1.projection(),
            &[&sig1, &sig2],
            &rep1.fold_models,
            || false,
        )
        .unwrap();
        let p2 = predict_precomputed_legs_on_view(
            ctx.0,
            cfg2.projection(),
            &[&sig1, &sig2],
            &rep2.fold_models,
            || false,
        )
        .unwrap();
        assert_eq!(p1.len(), p2.len());
        for (date, v1) in &p1 {
            let v2 = &p2[date];
            assert_eq!(
                v1.iter()
                    .map(|(s, x)| (*s, x.to_bits()))
                    .collect::<Vec<_>>(),
                v2.iter()
                    .map(|(s, x)| (*s, x.to_bits()))
                    .collect::<Vec<_>>(),
                "prediction bits differ on {date}"
            );
        }
    }
}
