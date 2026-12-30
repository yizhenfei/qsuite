use super::*;

fn diagnosis() -> ComputeRequest {
    let mut eval = qsuite_eval::EvalConfig::new("2023-01-03".parse().unwrap());
    let end = "2025-01-02".parse().unwrap();
    eval.end = Some(end);
    ComputeRequest::EvalFactorCne5(Box::new(EvalFactorCne5Request {
        source: WireFactorSource::Expr {
            expr_toml: "[steps]\noutput='close'".into(),
        },
        eval,
        market_manifest: "snapshot".into(),
        ret_kind: qsuite_core::cne5::Cne5ReturnKind::O2o,
        unlocked_end: end,
        blobs: Vec::new(),
    }))
}

#[test]
fn multi_year_diagnosis_reserves_one_year_and_keeps_attachments_on_retry() {
    let mut req = diagnosis();
    let demand = |req: &ComputeRequest| request_demand(req, 5000, None, 7, u64::MAX);
    assert_eq!(demand(&req).memory_mb, 264);
    let ComputeRequest::EvalFactorCne5(r) = &mut req else {
        unreachable!()
    };
    let len = 1024 * 1024 + 1;
    r.blobs = vec![42; len];
    assert_eq!(demand(&req).memory_mb, 266);
    assert_eq!(demand(&req).scratch_bytes, 7);
    let bytes = serde_json::to_vec(&req).unwrap().len() + len;
    assert_eq!(
        batch::OrderedStreamInput::payload_bytes(&req).unwrap(),
        bytes
    );
    let input = Input::new(req, Some("snapshot".into())).unwrap();
    assert_eq!(input.bytes, bytes);
    assert_eq!(input.kind(), ComputeKind::EvalFactorCne5);
    assert_eq!(
        (input.work_units, input.max_parallelism, input.len()),
        (1, 1, 1)
    );
    assert_eq!(input.split_point(&(0..1)), None);
    let ComputeRequest::EvalFactorCne5(retry) = input.slice(0..1) else {
        unreachable!()
    };
    assert_eq!(retry.blobs.len(), len);
    assert!(
        input
            .validate(
                0..1,
                &ComputeResponse::EvalGru(Box::new(EvalGruResponse::Screened(vec![])))
            )
            .is_err()
    );
}

#[tokio::test]
async fn cancelled_diagnosis_debits_forecast_and_charges_worker_time() {
    let (_dir, c) = cluster();
    let (id, _) = task_backend(&c);
    let mut backend = ClusterComputeBackend::new(
        c.clone(),
        WorkloadId::FactorEval(id as u64),
        watch::channel(false).1,
        Arc::default(),
    );
    backend.set_test_manifest("snapshot");
    let mut rx = attach(&c, 1);
    let req = diagnosis();
    let spec = ComputeDemandSpec::from_request(&req, 264);
    backend.report_supply_spec("factor_cne5", spec, 3, 2);
    let forecast = c.demand_snapshot();
    assert_eq!(forecast.forecast_core_secs, 15.);
    assert_eq!(forecast.forecast_parallelism, 2);
    let serve = async {
        let Some((_, WsMessage::Binary(frame))) = rx.recv().await else {
            panic!("expected worker request")
        };
        let MasterToWorker::Request {
            req_id,
            manifest_id,
            payload: ComputeRequest::EvalFactorCne5(r),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!("expected diagnosis")
        };
        assert_eq!(manifest_id.as_deref(), Some(r.market_manifest.as_str()));
        let remaining = c.demand_snapshot();
        assert_eq!(remaining.forecast_core_secs, 10.);
        assert_eq!(remaining.forecast_parallelism, 1);
        c.scheduler.lock().unwrap().debit_forecast_item(
            WorkloadId::FactorEval(id as u64),
            1,
            ForecastScope::Default,
            ComputeKind::EvalFactorCne5,
            1,
            1,
        );
        assert_eq!(c.demand_snapshot().forecast_core_secs, 0.);
        let pending = c
            .nodes
            .lock()
            .unwrap()
            .get_mut(&1)
            .unwrap()
            .complete(req_id, c.grace)
            .unwrap();
        let load = pending.load.unwrap();
        assert_eq!((load.threads, load.occupancy), (1, Occupancy::Serial));
        pending
            .reply
            .send((
                Err(ProtoError::Cancelled.into()),
                ChunkExecStats {
                    compute_core_secs: 1.25,
                    ..Default::default()
                },
            ))
            .unwrap();
        c.changed();
    };
    let (result, ()) = timeout(Duration::from_secs(5), async {
        tokio::join!(backend.compute(req, None), serve)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(ProtoError::Cancelled)));
    let total: f64 = c
        .pool
        .read()
        .query_row(
            "SELECT total_core_secs FROM task_stats WHERE task_id=?",
            [id],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(total, 1.25);
}

#[test]
fn diagnosis_checks_snapshot_hashes_and_daily_curve_before_accepting_reply() {
    use qsuite_core::cne5::Cne5Day;

    let req = diagnosis();
    let input = Input::new(req.clone(), Some("snapshot".into())).unwrap();
    let day = Cne5Day {
        date: "2025-01-02".parse().unwrap(),
        styles: [0.; 10],
        r2_total: 0.5,
        raw_ic_1d: None,
        pure_ic_1d: None,
        fm_ret: None,
    };
    let out = Cne5Output {
        start_date: "2023-01-03".parse().unwrap(),
        end_date: "2025-01-02".parse().unwrap(),
        summary: qsuite_factor_types::cne5::Cne5SignalSummary {
            valid_days: 1,
            avg_coverage: 0.75,
            ..Default::default()
        },
        eval_config_hash: "a".repeat(64),
        cne5_spec_hash: "b".repeat(64),
        blobs: qsuite_risk_cne5::codec::encode_daily(&[day]).unwrap(),
    };
    let response = |o| ComputeResponse::FactorCne5(Box::new(o));
    let valid = response(out.clone());
    input.validate(0..1, &valid).unwrap();
    assert_eq!(valid.completed_units(1), 1);
    assert_eq!(
        batch::result_size(&valid).unwrap(),
        serde_json::to_vec(&valid).unwrap().len() + out.blobs.len()
    );
    let stale = Input::new(req.clone(), Some("stale".into())).unwrap();
    assert!(stale.validate(0..1, &valid).is_err());
    let ComputeRequest::EvalFactorCne5(mut locked) = req else {
        unreachable!()
    };
    locked.unlocked_end = "2025-01-01".parse().unwrap();
    let locked = Input::new(
        ComputeRequest::EvalFactorCne5(locked),
        Some("snapshot".into()),
    )
    .unwrap();
    assert!(locked.validate(0..1, &valid).is_err());
    let mut bad = out.clone();
    bad.eval_config_hash.clear();
    assert!(input.validate(0..1, &response(bad)).is_err());
    let mut bad = out.clone();
    bad.cne5_spec_hash = "0".repeat(64);
    assert!(input.validate(0..1, &response(bad)).is_err());
    let mut bad = out.clone();
    bad.summary.valid_days += 1;
    assert!(input.validate(0..1, &response(bad)).is_err());
    let mut bad = out;
    bad.blobs.truncate(12);
    assert!(input.validate(0..1, &response(bad)).is_err());
}
