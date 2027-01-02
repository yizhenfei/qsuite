use super::*;
use qsuite_eval::ExecPriceMode;
use qsuite_factor_types::cne5::Cne5Metrics;
use qsuite_worker_proto::{
    ChunkContext, ChunkExecStats, ComputeKind, IncrementalMemoryGuard, KernelBackend,
    PrepareSeedEvalRequest, ProtoError, RequestStream, ScreenCne5Batch, ScreenCne5Output,
    StreamDecision, WorkerCapabilities, merge_compute_responses, request_stream_len,
    split_compute_request,
};

fn batch(req: &EvalFactorCne5Request) -> ScreenCne5Batch {
    ScreenCne5Batch {
        eval: req.eval.clone(),
        warmup_days: 2,
        ret_kind: req.ret_kind,
        items: vec![
            (9, EXPR.into()),
            (7, "[steps]\noutput='close/open - 1'".into()),
            (
                3,
                "[steps]\noutput='close/where(cs_rank(close)>0.96,0,1)'".into(),
            ),
            (1, "[steps]\noutput='volume'".into()),
        ],
    }
}

fn screened(kernel: &ComputeKernel, batch: ScreenCne5Batch) -> ScreenCne5Output {
    let req = ComputeRequest::ScreenCne5(batch);
    let bytes = MasterToWorker::Request {
        req_id: 14,
        manifest_id: None,
        estimated_core_secs: None,
        payload: req,
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request { payload, .. } = MasterToWorker::decode(&bytes).unwrap() else {
        panic!()
    };
    assert_eq!(payload.kind(), ComputeKind::ScreenCne5);
    assert!(WorkerCapabilities::new(false).supports(&payload));
    let n = payload.estimated_units();
    let mut stats = ChunkExecStats::default();
    let result = kernel
        .execute_chunk(
            payload,
            ChunkContext {
                req_id: 14,
                guard: Arc::new(IncrementalMemoryGuard::local_default(|| {})),
                manifest: None,
                stop: Arc::default(),
                drain: Arc::default(),
            },
            None,
            &mut stats,
        )
        .unwrap();
    assert!(stats.peak_reserved_bytes > 264 << 20);
    assert_eq!(stats.completed_units, n as u64);
    assert_eq!(result.completed_units(0), n as u64);
    let bytes = WorkerToMaster::Response {
        req_id: 14,
        result: Ok(result),
        telemetry: Default::default(),
        stats,
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::Cne5Screened(out)),
        ..
    } = WorkerToMaster::decode(&bytes).unwrap()
    else {
        panic!()
    };
    assert_eq!(out.items.len(), n);
    out
}

#[test]
fn only_settled_nonoverlapping_five_day_returns_contribute_to_ir() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let (kernel, mut req) = setup(&store, &dates);
    for kind in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o] {
        req.ret_kind = kind;
        for (offset, retention, ir) in [
            (4, false, false),
            (5, true, false),
            (9, true, false),
            (10, true, true),
        ] {
            req.eval.end = Some(dates[7 + offset]);
            let mut input = batch(&req);
            input.items.truncate(1);
            let m = screened(&kernel, input).items[0].2;
            assert!(m.r2_total_mean.is_some());
            assert_eq!(m.ic_retention_5d.is_some(), retention);
            assert_eq!(m.pure_rank_ic_ann_ir_5d.is_some(), ir);
        }
    }
}

#[test]
fn scoped_cross_year_batch_matches_single_diagnostics_and_ignores_future_data() {
    let mut original: Vec<ScreenCne5Output> = vec![];
    for change_future in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (store, dates) = snapshot_at(
            dir.path(),
            true,
            TradeDate::from_ymd(2023, 12, 16).unwrap(),
            N - 5,
            change_future,
        );
        let (kernel, mut req) = setup(&store, &dates);
        req.eval.exec_price = ExecPriceMode::Vwap;
        req.eval.scope_universe = req.eval.benchmark;
        let seed = ComputeRequest::PrepareSeedEval(PrepareSeedEvalRequest {
            segment_start: req.eval.start,
            segment_end: req.eval.end,
            universe: req.eval.universe.clone(),
            scope_universe: req.eval.scope_universe,
            benchmark: req.eval.benchmark.unwrap(),
            min_list_days: 0,
            neutralize: NeutralizeMode::None,
            exec_price: req.eval.exec_price,
            fee_bps: req.eval.fee_bps,
            custom_head: None,
            periods_per_year: None,
        });
        let ComputeResponse::SeedEvalPrepared(prepared) =
            kernel.execute(seed, &AtomicBool::new(false)).unwrap()
        else {
            panic!()
        };
        req.eval = prepared.eval;
        for (idx, kind) in [Cne5ReturnKind::C2c, Cne5ReturnKind::O2o]
            .into_iter()
            .enumerate()
        {
            req.ret_kind = kind;
            let input = batch(&req);
            let out = screened(&kernel, input.clone());
            assert_eq!(out.eval_config_hash, prepared.eval_config_hash);
            assert_eq!(out.ret_kind, kind);
            assert!(out.items[..3].iter().all(|(_, _, m)| {
                m.r2_total_mean.is_some()
                    && m.r2_style_mean.is_some()
                    && m.pure_rank_ic_ann_ir_5d.is_some()
                    && m.ic_retention_5d.is_some()
            }));
            assert_eq!(out.items[3].2, Cne5Metrics::default());
            if change_future {
                assert_eq!(original[idx].items, out.items);
                assert_eq!(original[idx].cne5_spec_hash, out.cne5_spec_hash);
                continue;
            }
            for ((id, expr_toml), (got, hash, metrics)) in input.items.into_iter().zip(&out.items) {
                let factor = qsuite_factor::FactorSpec::parse_toml(&expr_toml).unwrap();
                assert_eq!(&id, got);
                assert_eq!(
                    &qsuite_factor::check_factor(&factor).unwrap().expr_hash,
                    hash
                );
                req.source = WireFactorSource::Expr { expr_toml };
                let ComputeResponse::FactorCne5(single) = run(&kernel, req.clone()).unwrap() else {
                    panic!()
                };
                if id == 3 {
                    assert!(single.summary.avg_coverage < 1.);
                }
                assert_eq!(single.cne5_spec_hash, out.cne5_spec_hash);
                assert_eq!(*metrics, Cne5Metrics::from(&single.summary));
            }
            let mut all = batch(&req);
            all.eval.scope_universe = None;
            assert_ne!(screened(&kernel, all).items[0].2, out.items[0].2);
            original.push(out);
        }
    }
    assert_ne!(original[0].items, original[1].items);
}

#[test]
fn stream_slices_reassemble_in_order_and_reject_mixed_identities() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), true);
    let (mut kernel, req) = setup(&store, &dates);
    let input = batch(&req);
    let expected = screened(&kernel, input.clone());
    let payload = ComputeRequest::ScreenCne5(input.clone());
    assert_eq!(request_stream_len(&payload), Some(4));
    let shards = split_compute_request(payload.clone(), &[1, 1]);
    assert_eq!(shards.len(), 2);
    let mut replies = vec![];
    let stop = AtomicBool::new(false);
    kernel
        .execute_request_stream(
            RequestStream::Request {
                req: payload,
                max_chunk_items: Some(2),
            },
            &stop,
            &mut |_, range, reply| {
                assert_eq!(range, replies.len() * 2..replies.len() * 2 + 2);
                assert_eq!(
                    reply.as_ref().unwrap().completed_units(0),
                    shards[replies.len()].estimated_units() as u64
                );
                replies.push(reply?);
                Ok(StreamDecision::Continue)
            },
        )
        .unwrap();
    let ComputeResponse::Cne5Screened(out) = merge_compute_responses(replies.clone()).unwrap()
    else {
        panic!()
    };
    assert_eq!(out.items, expected.items);
    assert_eq!(out.eval_config_hash, expected.eval_config_hash);
    let wrong = |change: fn(&mut ScreenCne5Output)| {
        let mut broken = replies.clone();
        let ComputeResponse::Cne5Screened(second) = &mut broken[1] else {
            panic!()
        };
        change(second);
        merge_compute_responses(broken).is_err()
    };
    assert!(wrong(|o| o.eval_config_hash.clear()));
    assert!(wrong(|o| o.cne5_spec_hash.clear()));
    assert!(wrong(|o| o.ret_kind = Cne5ReturnKind::C2c));
    assert!(wrong(|o| o.items[0].0 = 9));
    replies[1] = ComputeResponse::RoundFinalized;
    assert!(merge_compute_responses(replies).is_err());
    let mut invalid = expected;
    invalid.items[0].2.r2_total_mean = Some(f64::NAN);
    assert!(
        WorkerToMaster::Response {
            req_id: 14,
            result: Ok(ComputeResponse::Cne5Screened(invalid)),
            telemetry: Default::default(),
            stats: Default::default(),
        }
        .encode()
        .is_err()
    );
    assert!(matches!(
        kernel.execute(
            ComputeRequest::ScreenCne5(input.clone()),
            &AtomicBool::new(true)
        ),
        Err(ProtoError::Cancelled)
    ));
    let mut short = input.clone();
    short.warmup_days = 0;
    assert!(matches!(
        kernel.execute(ComputeRequest::ScreenCne5(short), &stop),
        Err(ProtoError::Invalid("insufficient CNE5 screen warmup"))
    ));
    let malformed = |change: fn(&mut ScreenCne5Batch)| {
        let mut x = input.clone();
        change(&mut x);
        x.validate().is_err()
    };
    assert!(malformed(|b| b.items.clear()));
    assert!(malformed(|b| b.items[0].0 = b.items[1].0));
    assert!(malformed(|b| b.items[1].1.clear()));
    assert!(malformed(|b| b.eval.end = None));
    assert!(malformed(|b| b.eval.universe = UniverseSpec::AllEtf));
    assert!(malformed(|b| b
        .eval
        .param_overrides
        .push(("w".into(), "3".into()))));
}

#[test]
fn screen_requires_paired_risk_data() {
    let dir = tempfile::tempdir().unwrap();
    let (store, dates) = snapshot(dir.path(), false);
    let (kernel, req) = setup(&store, &dates);
    assert!(matches!(
        kernel.execute(ComputeRequest::ScreenCne5(batch(&req)), &AtomicBool::new(false)),
        Err(ProtoError::Config(msg)) if msg.contains("cne5_exposure")
    ));
}
