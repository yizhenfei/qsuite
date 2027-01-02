use super::*;
use qsuite_core::TradeDate;
use qsuite_eval::UniverseSpec;
use qsuite_factor_types::combine::{CombineModelKind, FeaturePreprocess};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, ExportFactorScoresOutput, ExportFactorScoresRequest, ExportScoreFormat,
    WireFactorSource,
};
use sha2::{Digest, Sha256};

fn linear_export_request(
    window_start: TradeDate,
    window_end: TradeDate,
    export_start: TradeDate,
    export_end: TradeDate,
) -> (ComputeRequest, usize) {
    let model_bytes = b"synthetic-linear-8fold-model-blob".to_vec();
    let model_sha256 = format!("{:x}", Sha256::digest(&model_bytes));
    let mut builder = BlobAttachmentBuilder::new();
    let model_blob = builder.attach_bytes(&model_sha256, &model_bytes).unwrap();
    let blobs = builder.into_bytes();
    let blobs_len = blobs.len();
    let req = ComputeRequest::ExportFactorScores(Box::new(ExportFactorScoresRequest {
        blobs,
        market_manifest: "m-test-manifest".into(),
        window_start,
        window_end,
        export_start,
        export_end,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: Some("000300.SH".parse().unwrap()),
        study_min_list_days: 60,
        source: WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 60,
            input_exprs: vec!["[steps]\noutput = 'close'".into()],
            extra_exprs: Vec::new(),
            ts_norm_window: None,
            ts_zscore_col_indices: Vec::new(),
            leg_sources: Vec::new(),
            model_sha256,
            model_blob,
        },
        top_k: 250,
        bottom_k: 250,
        format: ExportScoreFormat::Parquet,
    }));
    (req, blobs_len)
}

fn expr_export_request(export_start: TradeDate, export_end: TradeDate) -> ComputeRequest {
    ComputeRequest::ExportFactorScores(Box::new(ExportFactorScoresRequest {
        blobs: Vec::new(),
        market_manifest: "m-test-manifest".into(),
        window_start: export_start,
        window_end: export_end,
        export_start,
        export_end,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: None,
        study_min_list_days: 0,
        source: WireFactorSource::Expr {
            expr_toml: "[steps]\noutput = 'close'".into(),
        },
        top_k: 200,
        bottom_k: 0,
        format: ExportScoreFormat::Csv,
    }))
}

fn export_response(
    format: ExportScoreFormat,
    day_count: u32,
    row_count: u64,
    payload: Vec<u8>,
) -> ComputeResponse {
    let total_bytes = payload.len() as u64;
    let file_sha256 = format!("{:x}", Sha256::digest(&payload));
    ComputeResponse::FactorScoresExported(Box::new(ExportFactorScoresOutput {
        panel_scope: "bt:scope".into(),
        format,
        row_count,
        day_count,
        total_bytes,
        file_sha256,
        chunk_sizes: vec![payload.len() as u32],
        payload,
    }))
}

#[test]
fn export_factor_scores_multi_year_range_uses_single_request_unit() {
    // Inclusive 2555 calendar days: the previous formula ((2555) * 5 / 7) inflated
    // work_units to 1825 while estimated_units / completed_units / EMA bucket stayed 1 request.
    let start = TradeDate::from_ymd(2019, 1, 1).unwrap();
    let end = TradeDate::from_ymd(2025, 12, 29).unwrap();
    let calendar_days_inclusive = (end.as_naive_date() - start.as_naive_date()).num_days() + 1;
    assert_eq!(calendar_days_inclusive, 2555);
    assert_eq!(calendar_days_inclusive * 5 / 7, 1825);

    let (req, blobs_len) = linear_export_request(start, end, start, end);
    assert_eq!(req.estimated_units(), 1);

    // Check both Input::new and Input::with_max_chunk_items entrypoints.
    for input in [
        Input::new(req.clone(), Some("m-test-manifest".into())).unwrap(),
        Input::with_max_chunk_items(req.clone(), Some("m-test-manifest".into()), Some(16)).unwrap(),
    ] {
        assert_eq!(input.kind(), ComputeKind::ExportFactorScores);
        assert_eq!(input.work_units, 1);
        assert_eq!(input.len(), 1);
        assert_eq!(input.units(0..1), 1);
        assert_eq!(input.max_parallelism, 1);
        assert_eq!(input.split_point(&(0..1)), None);
        assert_eq!(input.end(0, 1).unwrap(), 1);
        assert_eq!(input.end(0, 100).unwrap(), 1);
        assert!(input.bytes > blobs_len);

        // Retry / slice path preserves the single indivisible request intact.
        let sliced = input.slice(0..1);
        assert_eq!(sliced.estimated_units(), 1);
        match sliced {
            ComputeRequest::ExportFactorScores(ex) => {
                assert_eq!(ex.export_start, start);
                assert_eq!(ex.export_end, end);
                assert_eq!(ex.top_k, 250);
                assert_eq!(ex.bottom_k, 250);
                assert_eq!(ex.blobs.len(), blobs_len);
            }
            other => panic!("unexpected sliced payload: {:?}", other.kind()),
        }

        // Response completed_units matches both estimated_units and Input::units(0..1) == 1.
        let resp = export_response(
            ExportScoreFormat::Parquet,
            1699,
            849_500,
            b"parquet-bytes".to_vec(),
        );
        let completed = resp.completed_units(input.units(0..1));
        assert_eq!(completed, 1);
        assert_eq!(completed, req.estimated_units() as u64);
        assert_eq!(completed, input.units(0..1) as u64);
        input.validate(0..1, &resp).unwrap();

        // Validation still fails closed on format or length mismatch.
        let bad_format = export_response(
            ExportScoreFormat::Csv,
            1699,
            849_500,
            b"parquet-bytes".to_vec(),
        );
        assert!(input.validate(0..1, &bad_format).is_err());

        let mut bad_len = export_response(
            ExportScoreFormat::Parquet,
            1699,
            849_500,
            b"parquet-bytes".to_vec(),
        );
        if let ComputeResponse::FactorScoresExported(out) = &mut bad_len {
            out.total_bytes += 1;
        }
        assert!(input.validate(0..1, &bad_len).is_err());

        let merged = input.merge(vec![resp]).unwrap();
        assert!(matches!(merged, ComputeResponse::FactorScoresExported(_)));
    }
}

#[test]
fn export_factor_scores_date_boundaries_and_sources_stay_single_request_unit() {
    let cases = [
        // Single trading day
        (
            TradeDate::from_ymd(2025, 1, 2).unwrap(),
            TradeDate::from_ymd(2025, 1, 2).unwrap(),
        ),
        // Short 2-day window
        (
            TradeDate::from_ymd(2025, 1, 2).unwrap(),
            TradeDate::from_ymd(2025, 1, 3).unwrap(),
        ),
        // Leap year span (366 calendar days)
        (
            TradeDate::from_ymd(2024, 1, 1).unwrap(),
            TradeDate::from_ymd(2024, 12, 31).unwrap(),
        ),
        // Multi-decade span
        (
            TradeDate::from_ymd(2015, 1, 5).unwrap(),
            TradeDate::from_ymd(2025, 12, 31).unwrap(),
        ),
        // Inverted dates (defensive check: never underflows or diverges from unit=1)
        (
            TradeDate::from_ymd(2025, 1, 10).unwrap(),
            TradeDate::from_ymd(2025, 1, 2).unwrap(),
        ),
    ];

    for (start, end) in cases {
        let (combine_req, _) = linear_export_request(start, end, start, end);
        let expr_req = expr_export_request(start, end);
        for (req, format) in [
            (combine_req, ExportScoreFormat::Parquet),
            (expr_req, ExportScoreFormat::Csv),
        ] {
            assert_eq!(req.estimated_units(), 1);
            let input = Input::new(req, Some("m-test-manifest".into())).unwrap();
            assert_eq!(input.work_units, 1, "start={start} end={end}");
            assert_eq!(input.units(0..1), 1, "start={start} end={end}");
            assert_eq!(input.len(), 1, "start={start} end={end}");
            assert_eq!(input.max_parallelism, 1, "start={start} end={end}");
            assert_eq!(input.split_point(&(0..1)), None, "start={start} end={end}");
            let resp = export_response(format, 10, 50, b"payload".to_vec());
            assert_eq!(resp.completed_units(input.units(0..1)), 1);
            input.validate(0..1, &resp).unwrap();
        }
    }
}
