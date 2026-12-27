mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture, get};
use qsuite_core::{
    Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, MarketDomain, RiskStatus,
    SecurityId, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, CreateStudyInput, DuplicatePolicy, FactorCreateOrigin,
    FactorDefinition, FactorRecord, FactorService, PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_store::DataStore;
use serde_json::json;
use std::collections::BTreeMap;

fn seed_market(market_dir: &std::path::Path) -> Vec<TradeDate> {
    let store = DataStore::new(market_dir);
    let first = TradeDate::from_ymd(2020, 1, 2).unwrap().days_since_epoch();
    let dates: Vec<_> = (0..80)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i / 5) * 2).unwrap())
        .collect();
    let index: SecurityId = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Bench", dates[0], None).unwrap()];
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let p = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect();
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut members = Vec::new();
    for col in 0..8u32 {
        let id: SecurityId = format!("6000{col:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "S", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        for (row, &date) in dates.iter().enumerate() {
            let open = 100 + col * 5 + (row as u32) * (col + 1) % 29;
            let close = open + (col % 4) + ((row as u32 + col) % 3);
            let volume = 1000 + (col + 1) * 40 + (row as u32) * 15;
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                open: open.into(),
                high: (close + 1).into(),
                low: open.into(),
                close: close.into(),
                pre_close: open.into(),
                volume: i64::from(volume),
                amount: ((open + close) * volume / 2).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    let mut cal_dates = vec!["1990-12-19".parse::<TradeDate>().unwrap()];
    cal_dates.extend(dates.iter().copied());
    store
        .publish_trading_calendar(&TradingCalendar::new(cal_dates).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    dates
}

fn create_expr_with_watermark(
    store: &FactorService,
    name: &str,
    expr: &str,
    watermark: Option<&str>,
) -> FactorRecord {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
    let wm = watermark.map(|s| s.parse::<TradeDate>().unwrap());
    match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: wm },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    }
}

#[tokio::test]
async fn fixed_weights_meta_combine_end_to_end_http_watermark_dedup_export_and_closed_lock() {
    let (_dir, manager, router) = fixture(None);
    let dates = seed_market(&manager.layout().market_dir);
    let store = manager.factor_service();

    // 1. Check GET /api/capabilities exposes fixed_weights contract.
    let caps = get(&router, "/api/capabilities").await;
    assert_eq!(caps["protocol_version"], 51);
    let methods = caps["combine"]["linear_methods"].as_array().unwrap();
    assert!(methods.iter().any(|v| v == "fixed_weights"));
    assert_eq!(
        caps["combine"]["fixed_weights"]["preprocesses"],
        json!(["cs_zscore", "cs_rank"])
    );
    assert_eq!(
        caps["combine"]["fixed_weights"]["missing_policies"],
        json!(["zero_fill", "renormalize"])
    );
    assert_eq!(
        caps["combine"]["fixed_weights"]["allowed_input_kinds"],
        json!(["expr", "lgbm", "linear", "gru"])
    );
    assert_eq!(caps["combine"]["fixed_weights"]["max_combine_depth"], 4);

    // 2. Create CN-A Study with fee_bps = 15.0 and factor_combine phase active on segment 1.
    let segs = [StudySegmentInput {
        name: "train".into(),
        start_date: dates[15].to_string(),
        end_date: Some(dates[65].to_string()),
    }];
    let phases = [
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorScreening,
            segment_seq: 1,
        },
        StudyPhaseBinding {
            phase_kind: PhaseKind::FactorCombine,
            segment_seq: 1,
        },
    ];
    let study = store
        .create_study(CreateStudyInput {
            name: "meta-study",
            market: "cn_a",
            bar_interval: "1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 15.0,
            segments: &segs,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: Default::default(),
        })
        .unwrap();

    // 3. Create 4 expr factors with staggered discovery_end_date watermarks <= segment end & evaluate them.
    let wm1 = dates[20].to_string();
    let wm2 = dates[35].to_string();
    let wm4 = dates[50].to_string();
    let f1 = create_expr_with_watermark(&store, "e1", "close / open - 1", Some(&wm1));
    let f2 =
        create_expr_with_watermark(&store, "e2", "volume / ts_mean(volume, 5) - 1", Some(&wm2));
    let f3 = create_expr_with_watermark(&store, "e3", "(high - low) / close", None);
    let f4 = create_expr_with_watermark(&store, "e4", "(close - low) / close", Some(&wm4));
    for f in [&f1, &f2, &f3, &f4] {
        let _ = api(
            &router,
            Method::POST,
            &format!("/api/studies/{}/factors", study.id),
            Some(json!({ "factor": f.id.to_string() })),
            StatusCode::CREATED,
        )
        .await;
        let ev = api(
            &router,
            Method::POST,
            &format!("/api/studies/{}/factor-evals", study.id),
            Some(json!({ "factor": f.id.to_string() })),
            StatusCode::ACCEPTED,
        )
        .await;
        let eval_id = ev["eval_id"].as_str().unwrap().to_owned();
        let mut final_ev = ev;
        for _ in 0..200 {
            let st = final_ev["status"].as_str().unwrap_or("");
            if st != "queued" && st != "running" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            final_ev = get(
                &router,
                &format!("/api/studies/{}/factor-evals/{eval_id}", study.id),
            )
            .await;
        }
        assert!(
            matches!(final_ev["status"].as_str(), Some("completed" | "succeeded")),
            "eval failed: {final_ev}"
        );
    }

    // 4. Legacy --factor-set winsor_zscore combine (zero regression + watermark inheritance).
    let fs = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/factor-sets", study.id),
        Some(json!({
            "name": "base-set",
            "factor_ids": [f1.id, f2.id]
        })),
        StatusCode::CREATED,
    )
    .await;
    let set_id = fs["id"].as_i64().unwrap();
    let base_run = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs?wait=true", study.id),
        Some(json!({
            "factor_set_id": set_id,
            "target_name": "base_wz",
            "combine_config": {
                "linear": { "method": "winsor_zscore" }
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(base_run["status"], "completed", "{base_run}");
    let base_model_id = base_run["result_factor_id"].as_i64().unwrap();
    let base_detail = store
        .get_factor_detail_in_study(Some(study.id), &base_model_id.to_string())
        .unwrap();
    assert_eq!(
        base_detail.factor.discovery_end_date.as_deref(),
        Some(wm2.as_str())
    );

    // 5. Dry-run & execute Level-1 heterogeneous fixed_weights meta-combine (linear model + expr).
    let fw_payload = json!({
        "target_name": "meta_l1",
        "combine_config": {
            "preprocess": "cs_zscore",
            "linear": {
                "method": "fixed_weights",
                "weights": {
                    base_model_id.to_string(): 0.7,
                    f3.id.to_string(): 0.3
                },
                "missing_policy": "renormalize"
            }
        }
    });
    let dry = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs/dry-run", study.id),
        Some(fw_payload.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(dry["valid"], true);
    assert_eq!(dry["factor_count"], 2);
    assert_eq!(dry["model_kind"], "linear");

    let meta1_run = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs?wait=true", study.id),
        Some(fw_payload),
        StatusCode::OK,
    )
    .await;
    assert_eq!(meta1_run["status"], "completed", "{meta1_run}");
    let meta1_id = meta1_run["result_factor_id"].as_i64().unwrap();
    let meta1_detail = store
        .get_factor_detail_in_study(Some(study.id), &meta1_id.to_string())
        .unwrap();
    assert_eq!(meta1_detail.factor.kind.to_string(), "linear");
    assert_eq!(meta1_detail.factor.source.to_string(), "combine");
    // Watermark inherited from max(base_model=wm2, f3=NULL) = wm2.
    assert_eq!(
        meta1_detail.factor.discovery_end_date.as_deref(),
        Some(wm2.as_str())
    );
    // Auto-evaluated at study fee_bps = 15.0.
    assert!(
        meta1_detail
            .evals
            .iter()
            .any(|e| (e.fee_bps - 15.0).abs() < 1e-9),
        "expected study fee_bps=15.0 eval: {:?}",
        meta1_detail.evals
    );

    // 6. Scaled equivalent weights {base: 1.4, f3: 0.6} must be rejected as duplicate (409).
    let dup = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study.id),
        Some(json!({
            "target_name": "meta_l1_dup_scaled",
            "combine_config": {
                "preprocess": "cs_zscore",
                "linear": {
                    "method": "fixed_weights",
                    "weights": {
                        base_model_id.to_string(): 1.4,
                        f3.id.to_string(): 0.6
                    },
                    "missing_policy": "renormalize"
                }
            }
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        dup["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("already exists"),
        "{dup}"
    );

    // 7. Level-2 nested meta-combine (meta1 + f4) inherits transitive max watermark 2020-09-01.
    let meta2_run = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs?wait=true", study.id),
        Some(json!({
            "target_name": "meta_l2",
            "combine_config": {
                "preprocess": "cs_rank",
                "linear": {
                    "method": "fixed_weights",
                    "weights": {
                        meta1_id.to_string(): 0.6,
                        f4.id.to_string(): 0.4
                    },
                    "missing_policy": "zero_fill"
                }
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(meta2_run["status"], "completed", "{meta2_run}");
    let meta2_id = meta2_run["result_factor_id"].as_i64().unwrap();
    let meta2_detail = store
        .get_factor_detail_in_study(Some(study.id), &meta2_id.to_string())
        .unwrap();
    assert_eq!(
        meta2_detail.factor.discovery_end_date.as_deref(),
        Some(wm4.as_str())
    );

    // 8. ScoreExport directly consumes the Level-2 nested multi-leg meta-combine factor.
    let export_submit = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/factor-score-exports", study.id),
        Some(json!({
            "factor": meta2_id.to_string(),
            "segment_seq": 1,
            "start_date": dates[25].to_string(),
            "end_date": dates[35].to_string(),
            "top_k": 4,
            "bottom_k": 4,
            "format": "csv"
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let export_id = export_submit["export_id"].as_str().unwrap().to_owned();
    let mut export_resp = export_submit;
    for _ in 0..200 {
        let st = export_resp["status"].as_str().unwrap_or("");
        if st != "queued" && st != "running" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        export_resp = get(
            &router,
            &format!("/api/studies/{}/factor-score-exports/{export_id}", study.id),
        )
        .await;
    }
    assert!(
        matches!(
            export_resp["status"].as_str(),
            Some("completed" | "succeeded")
        ),
        "{export_resp}"
    );
    assert!(export_resp["row_count"].as_u64().unwrap_or(0) > 0);

    // 9. Nesting beyond MAX_COMBINE_DEPTH (=4): build L3 -> L4, then L5 must be rejected (400).
    let mut prev_id = meta2_id;
    for level in 3..=4 {
        let run = api(
            &router,
            Method::POST,
            &format!("/api/studies/{}/combine-runs?wait=true", study.id),
            Some(json!({
                "target_name": format!("meta_l{level}"),
                "combine_config": {
                    "preprocess": "cs_rank",
                    "linear": {
                        "method": "fixed_weights",
                        "weights": {
                            prev_id.to_string(): 0.5,
                            f1.id.to_string(): 0.5
                        }
                    }
                }
            })),
            StatusCode::OK,
        )
        .await;
        assert_eq!(run["status"], "completed", "level {level}: {run}");
        prev_id = run["result_factor_id"].as_i64().unwrap();
    }
    let too_deep = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study.id),
        Some(json!({
            "target_name": "meta_l5_blocked",
            "combine_config": {
                "preprocess": "cs_rank",
                "linear": {
                    "method": "fixed_weights",
                    "weights": {
                        prev_id.to_string(): 0.5,
                        f1.id.to_string(): 0.5
                    }
                }
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        too_deep["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("depth"),
        "{too_deep}"
    );

    // 10. PR #253: Closed/voided Study enforces 409 Conflict read-only hard lock.
    let _closed = api(
        &router,
        Method::PUT,
        &format!("/api/studies/{}", study.id),
        Some(json!({ "status": "completed" })),
        StatusCode::OK,
    )
    .await;
    let blocked_payload = json!({
        "target_name": "after_close_meta",
        "combine_config": {
            "preprocess": "cs_zscore",
            "linear": {
                "method": "fixed_weights",
                "weights": {
                    f1.id.to_string(): 0.5,
                    f4.id.to_string(): 0.5
                }
            }
        }
    });
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs/dry-run", study.id),
        Some(blocked_payload.clone()),
        StatusCode::CONFLICT,
    )
    .await;
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/combine-runs", study.id),
        Some(blocked_payload),
        StatusCode::CONFLICT,
    )
    .await;
}
