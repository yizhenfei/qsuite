mod common;

use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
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
use serde_json::{Value, json};
use std::collections::BTreeMap;
use tower::ServiceExt as _;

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

fn create_expr(store: &FactorService, name: &str, expr: &str) -> FactorRecord {
    let toml = format!("[steps]\noutput = '{expr}'");
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, &toml).unwrap();
    match store
        .create_factor(CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap()
    {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    }
}

async fn post_raw(router: &axum::Router, uri: &str, raw_json: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method(Method::POST)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(raw_json.to_owned()))
        .unwrap();
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 2 * 1024 * 1024).await.unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap();
    (status, parsed)
}

async fn attach_eval_and_accept(router: &axum::Router, study_id: i64, factor_id: i64) {
    let _ = api(
        router,
        Method::POST,
        &format!("/api/studies/{study_id}/factors"),
        Some(json!({ "factor": factor_id.to_string() })),
        StatusCode::CREATED,
    )
    .await;
    let ev = api(
        router,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-evals"),
        Some(json!({ "factor": factor_id.to_string() })),
        StatusCode::ACCEPTED,
    )
    .await;
    let eval_id = ev["eval_id"].as_str().unwrap().to_owned();
    let mut final_ev = ev;
    for _ in 0..200 {
        if matches!(
            final_ev["status"].as_str(),
            Some("succeeded" | "completed" | "failed" | "cancelled")
        ) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        final_ev = get(
            router,
            &format!("/api/studies/{study_id}/factor-evals/{eval_id}"),
        )
        .await;
    }
    assert_eq!(final_ev["status"], json!("succeeded"), "{final_ev}");
}

#[tokio::test]
async fn http_raw_numeric_parity_scaled_dedup_and_compute_bit_exactness() {
    let (_dir, manager, router) = fixture(None);
    let dates = seed_market(&manager.layout().market_dir);
    let store = manager.factor_service();

    let f1 = create_expr(&store, "f_ret", "close / open - 1");
    let f2 = create_expr(&store, "f_vol", "volume / ts_mean(volume, 5) - 1");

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
    let s1 = store
        .create_study(CreateStudyInput {
            name: "num_parity_a",
            market: "cn_a",
            bar_interval: "1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 10.0,
            segments: &segs,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: Default::default(),
        })
        .unwrap();
    let s2 = store
        .create_study(CreateStudyInput {
            name: "num_parity_b",
            market: "cn_a",
            bar_interval: "1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 10.0,
            segments: &segs,
            phases: &phases,
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: Default::default(),
        })
        .unwrap();

    for sid in [s1.id, s2.id] {
        attach_eval_and_accept(&router, sid, f1.id).await;
        attach_eval_and_accept(&router, sid, f2.id).await;
    }

    // 1. Direct raw HTTP dry-run on all numeric boundary forms.
    let ok_payloads = [
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":0.4,"{}":4.3}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4e-2,"{}":4.3e-1}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4e-200,"{}":43e-200}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4e+200,"{}":43e+200}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4,"{}":43.00000000000001}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":0.12345678901234567,"{}":0.9876543210987654}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":9007199254740993,"{}":9007199254740994}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":5e-324,"{}":1}}}}}}}}"#,
            f1.id, f2.id
        ),
    ];
    for raw in &ok_payloads {
        let (st, body) = post_raw(
            &router,
            &format!("/api/studies/{}/combine-runs/dry-run", s1.id),
            raw,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "expected 200 for {raw}, got {body}");
    }

    // Wrapped "$serde_json::private::Number" object must be rejected with 422, not accepted.
    let wrapped = format!(
        r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":{{"$serde_json::private::Number":"0.4"}},"{}":4.3}}}}}}}}"#,
        f1.id, f2.id
    );
    let (st_wrap, body_wrap) = post_raw(
        &router,
        &format!("/api/studies/{}/combine-runs/dry-run", s1.id),
        &wrapped,
    )
    .await;
    assert_eq!(st_wrap, StatusCode::UNPROCESSABLE_ENTITY, "{body_wrap}");

    // Underflow-to-zero 1e-324 must return 400 (not 422).
    let zero_underflow = format!(
        r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":1e-324,"{}":1}}}}}}}}"#,
        f1.id, f2.id
    );
    let (st_uf, body_uf) = post_raw(
        &router,
        &format!("/api/studies/{}/combine-runs/dry-run", s1.id),
        &zero_underflow,
    )
    .await;
    assert_eq!(st_uf, StatusCode::BAD_REQUEST, "{body_uf}");

    // 2. End-to-end execution parity: (4, 43) in s1 vs (0.4, 4.3) in s2 -> bit-exact IR & combo_hash.
    let raw_int = format!(
        r#"{{"target_name":"fw_4_43","combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4,"{}":43}}}}}}}}"#,
        f1.id, f2.id
    );
    let (st1, run1) = post_raw(
        &router,
        &format!("/api/studies/{}/combine-runs?wait=true", s1.id),
        &raw_int,
    )
    .await;
    assert_eq!(st1, StatusCode::OK, "{run1}");
    assert_eq!(run1["status"], json!("completed"), "{run1}");
    let id1 = run1["result_factor_id"].as_i64().unwrap();

    // Scaled (0.4, 4.3) & (4e-2, 4.3e-1) & (8, 86) must dedup with 409 in s1.
    for dup_raw in [
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":0.4,"{}":4.3}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":4e-2,"{}":4.3e-1}}}}}}}}"#,
            f1.id, f2.id
        ),
        format!(
            r#"{{"combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":8,"{}":86}}}}}}}}"#,
            f1.id, f2.id
        ),
    ] {
        let (st_dup, body_dup) = post_raw(
            &router,
            &format!("/api/studies/{}/combine-runs/dry-run", s1.id),
            &dup_raw,
        )
        .await;
        assert_eq!(st_dup, StatusCode::CONFLICT, "{dup_raw}: {body_dup}");
    }

    // Executing (0.4, 4.3) in s2 must reuse identical expr_hash (combo_hash) and produce identical IR.
    let raw_dec = format!(
        r#"{{"target_name":"fw_04_43","combine_config":{{"linear":{{"method":"fixed_weights","weights":{{"{}":0.4,"{}":4.3}}}}}}}}"#,
        f1.id, f2.id
    );
    let (st2, run2) = post_raw(
        &router,
        &format!("/api/studies/{}/combine-runs?wait=true", s2.id),
        &raw_dec,
    )
    .await;
    assert_eq!(st2, StatusCode::OK, "{run2}");
    assert_eq!(run2["status"], json!("completed"), "{run2}");
    let id2 = run2["result_factor_id"].as_i64().unwrap();
    assert_eq!(
        id1, id2,
        "scaled (0.4,4.3) in s2 must reuse exact factor_id via combo_hash"
    );

    // 3. Shared factor-set preview & create with negative decimal min_ir=-100.0,
    //    plus non-fixed winsor_zscore with clip_sigma=2.5.
    let (st_prev, body_prev) = post_raw(
        &router,
        &format!("/api/studies/{}/factor-sets/preview", s1.id),
        r#"{"accepted_only":false,"max_factors":2,"min_ir":-100.0}"#,
    )
    .await;
    assert_eq!(st_prev, StatusCode::OK, "{body_prev}");
    let (st_fs, body_fs) = post_raw(
        &router,
        &format!("/api/studies/{}/factor-sets", s1.id),
        &format!(
            r#"{{"name":"fs_num","factor_ids":[{},{}],"description":"","tags":[]}}"#,
            f1.id, f2.id
        ),
    )
    .await;
    assert_eq!(st_fs, StatusCode::CREATED, "{body_fs}");
    let fs_id = body_fs["id"].as_i64().unwrap();
    let raw_wz = format!(
        r#"{{"factor_set_id":{fs_id},"combine_config":{{"linear":{{"method":"winsor_zscore","clip_sigma":2.5}}}}}}"#
    );
    let (st_wz, body_wz) = post_raw(
        &router,
        &format!("/api/studies/{}/combine-runs/dry-run", s1.id),
        &raw_wz,
    )
    .await;
    assert_eq!(st_wz, StatusCode::OK, "{body_wz}");
}
