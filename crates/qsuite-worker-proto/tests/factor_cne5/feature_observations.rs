use super::*;
use qsuite_factor_types::combine::FeatureNeutralizeConfig;

#[test]
fn reads_only_requested_observations_in_panel_independent_order() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let selected = [dates[0], dates[6], dates[30], dates[36]];
    let mut rows = BTreeMap::new();
    let compressed = store
        .visit_cne5_observations(&selected, &[0, 3, 6], true, |i, id, sector, v| {
            assert!(
                rows.insert((id, selected[i]), (sector, v.to_vec()))
                    .is_none()
            );
        })
        .unwrap();
    assert_eq!(rows.len(), N as usize * selected.len());
    let full = store.read_cne5_exposure_year(2024).unwrap();
    for row in full.iter().filter(|r| selected.contains(&r.trade_date)) {
        assert_eq!(
            rows[&(row.security_id, row.trade_date)],
            (
                row.sector_code,
                vec![row.styles[0], row.styles[3], row.styles[6]]
            )
        );
    }
    let small = store
        .visit_cne5_observations(&selected, &[3], false, |i, id, sector, v| {
            assert_eq!(sector, 1);
            assert_eq!(v, &[rows[&(id, selected[i])].1[1]]);
        })
        .unwrap();
    assert!(small > 0 && small < compressed);
    for invalid in [&[][..], &[0, 0], &[5, 4], &[10]] {
        assert!(
            store
                .visit_cne5_observations(&selected, invalid, true, |_, _, _, _| {})
                .is_err()
        );
    }
    assert!(
        store
            .visit_cne5_observations(&[dates[1], dates[0]], &[0], true, |_, _, _, _| {})
            .is_err()
    );
    assert_eq!(
        store
            .visit_cne5_observations(&[], &[0], false, |_, _, _, _| unreachable!())
            .unwrap(),
        0
    );
}

#[test]
fn input_revision_ignores_both_settlements_and_unconsumed_days() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let mut manifest = store.read_manifest().unwrap();
    let used = &dates[..=30];
    let before = manifest.cne5_observation_digest(used).unwrap();
    let summaries = &mut manifest.tables.cne5_digests;
    summaries.get_mut(&dates[30]).unwrap()[1] = "3".repeat(64);
    summaries.get_mut(&dates[12]).unwrap()[2] = "4".repeat(64);
    summaries.get_mut(&dates[31]).unwrap()[0] = "5".repeat(64);
    assert_eq!(manifest.cne5_observation_digest(used).unwrap(), before);
    manifest.tables.cne5_digests.get_mut(&dates[2]).unwrap()[0] = "7".repeat(64);
    assert_ne!(manifest.cne5_observation_digest(used).unwrap(), before);
    manifest.tables.cne5_digests.remove(&dates[2]);
    let error = manifest.cne5_observation_digest(used).unwrap_err();
    assert!(error.contains(&dates[2].to_string()));
    assert!(
        manifest
            .cne5_observation_digest(&[TradeDate::from_ymd(2023, 1, 3).unwrap()])
            .unwrap_err()
            .contains("partition")
    );
    manifest.tables.cne5_source.as_mut().unwrap().spec_version = "unknown".into();
    assert!(manifest.cne5_observation_digest(&dates[5..]).is_err());
}

fn request(req: &EvalFactorCne5Request, cfg: &FeatureNeutralizeConfig) -> RunCombineRequest {
    RunCombineRequest {
        segment_start: req.eval.start,
        segment_end: req.eval.end,
        eval_template: req.eval.clone(),
        combine_config: CombineConfig {
            feature_neutralize: Some(cfg.clone()),
            linear: Some(LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                ..Default::default()
            }),
            ..Default::default()
        },
        inputs: [EXPR, "[steps]\noutput='close/open - 1'"]
            .iter()
            .enumerate()
            .map(|(i, s)| WireCombineInputFactor {
                id: Some(i as i64 + 1),
                name: format!("input{i}"),
                expr_toml: (*s).to_owned(),
            })
            .collect(),
        extra_inputs: vec![],
        factor_set_slices: vec![],
        fold_index_offset: 0,
        leg_sources: vec![],
        blobs: vec![],
    }
}

#[test]
fn feature_projection_reaches_worker_training_and_nested_source_replay() {
    let cfg = serde_json::from_str::<FeatureNeutralizeConfig>(
        r#"{"mode":"cne5","cne5_styles":["liquidity","size","resvol"]}"#,
    )
    .unwrap();
    for available in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, dates) = snapshot(dir.path(), available);
        let (kernel, mut req) = setup(&store, &dates);
        let input = request(&req, &cfg);
        let input_exprs = input.inputs.iter().map(|i| i.expr_toml.clone()).collect();
        let result = kernel.execute(ComputeRequest::RunCombine(input), &AtomicBool::new(false));
        if !available {
            assert!(result.err().unwrap().to_string().contains("CNE5"));
            continue;
        }
        let ComputeResponse::CombineCompleted(out) = result.unwrap() else {
            unreachable!()
        };
        let summary = out.report.folds[0].feature_neutralize.as_ref().unwrap();
        assert!(summary.column_days > 0 && summary.valid_cells > 0);
        assert_eq!(summary.reference_cells, summary.column_days * u64::from(N));
        assert!(summary.max_error_f64 <= 1e-12 && summary.max_error_f32 <= 1e-6);
        assert_eq!(summary.observation_digest.as_ref().unwrap().len(), 64);
        let auto = out.cne5.as_ref().unwrap().unpack(&out.blobs).unwrap();
        req.source = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: Some(cfg.clone()),
            winsor_clip_sigma: Some(3.0),
            train_universe: UniverseSpec::AllStock,
            train_benchmark: req.eval.benchmark.unwrap(),
            train_min_list_days: 0,
            input_exprs,
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: out.model_sha256,
            model_blob: out.model_blob,
        };
        req.blobs = out.model_blob.bytes(&out.blobs).unwrap().to_vec();
        let ComputeResponse::FactorCne5(manual) = run(&kernel, req.clone()).unwrap() else {
            unreachable!()
        };
        assert_eq!(manual.blobs, auto.blobs);
        if let WireFactorSource::Combine {
            feature_neutralize, ..
        } = &mut req.source
        {
            *feature_neutralize = None;
        }
        let ComputeResponse::FactorCne5(raw) = run(&kernel, req).unwrap() else {
            unreachable!()
        };
        assert_ne!(manual.blobs, raw.blobs);
    }
}
