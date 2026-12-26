use std::collections::BTreeMap;
use std::fs;

use qsuite_core::{
    BarInterval, CryptoExchange, CryptoInstrument, CryptoInstrumentId, CryptoKline,
    CryptoMarkIndexKline, CryptoProductKind, CryptoTradeStatus,
};
use qsuite_eval::{ExecPriceMode, TimeSeriesEvalConfig, TimeSeriesPositionMode};
use qsuite_factor_service::{
    BackfillTarget, CreateMiningArenaInput, CreateStudyInput, PhaseKind, StudyPhaseBinding,
    StudySegmentInput,
};
use qsuite_jobs::{
    FactorEvalOverrides, JobManager, JobsConfig, JobsError, SubmitFactorEval, TaskActor,
};
use qsuite_storage::config;
use qsuite_store::{CryptoDataStore, CryptoSnapshotInput};
use rust_decimal::Decimal;
use tempfile::TempDir;

const H1_MS: i64 = 3_600_000;

fn setup_manager() -> (TempDir, JobManager) {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("qsuited.toml");
    fs::write(
        &cfg_path,
        "[paths]\nhome_dir = 'home'\nmarket_dir = 'shared'\nmarket_read_only = true\n",
    )
    .unwrap();
    let layout = config::resolve(Some(cfg_path)).unwrap();
    let manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    (dir, manager)
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

fn seed_crypto_store(root: &std::path::Path, start_ms: i64, hours: i64) -> CryptoDataStore {
    let store = CryptoDataStore::new(root);
    let perp_id = CryptoInstrumentId::new(
        "BTCUSDT",
        CryptoProductKind::UsdtPerp,
        CryptoExchange::Binance,
    )
    .unwrap();
    let perp = CryptoInstrument {
        instrument_id: perp_id,
        product_kind: CryptoProductKind::UsdtPerp,
        exchange: CryptoExchange::Binance,
        symbol: "BTCUSDT".into(),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        list_time_ms: start_ms - H1_MS * 100,
        delist_time_ms: None,
        tick_size: dec("0.01"),
        min_order_qty: dec("0.001"),
        order_qty_step: dec("0.001"),
        default_maker_fee_rate: dec("0.0002"),
        default_taker_fee_rate: dec("0.0005"),
        maintenance_margin_rate: dec("0.005"),
    };
    let mut klines_2024 = Vec::new();
    let mut marks_2024 = Vec::new();
    for i in 0..hours {
        let t = start_ms + i * H1_MS;
        let price = Decimal::from(50_000 + (i % 37) * 15 + (i / 12) * 3);
        let close = price + Decimal::from(((i % 5) - 2) * 10);
        klines_2024.push(CryptoKline {
            instrument_id: perp_id,
            open_time_ms: t,
            open: price,
            high: price.max(close) + Decimal::from(20),
            low: price.min(close) - Decimal::from(20),
            close,
            volume: dec("100"),
            quote_amount: dec("100") * close,
            trade_count: 100,
            taker_buy_volume: dec("50"),
            taker_buy_quote_amount: dec("50") * close,
            trade_status: CryptoTradeStatus::Trading,
        });
        marks_2024.push(CryptoMarkIndexKline {
            instrument_id: perp_id,
            open_time_ms: t,
            mark_open: price,
            mark_high: price.max(close) + Decimal::from(20),
            mark_low: price.min(close) - Decimal::from(20),
            mark_close: close,
            index_open: Some(price),
            index_high: Some(price.max(close) + Decimal::from(20)),
            index_low: Some(price.min(close) - Decimal::from(20)),
            index_close: Some(close),
        });
    }
    let mut klines = BTreeMap::new();
    klines.insert(BarInterval::H1, BTreeMap::from([(2024, klines_2024)]));
    let mut mark_index = BTreeMap::new();
    mark_index.insert(BarInterval::H1, BTreeMap::from([(2024, marks_2024)]));
    store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: start_ms + hours * H1_MS,
            instruments: vec![perp],
            funding_rates: Vec::new(),
            klines,
            mark_index,
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();
    store
}

fn load_request_json(manager: &JobManager, task_id: i64) -> serde_json::Value {
    let conn = manager.db_pool().read();
    let raw: String = conn
        .query_row(
            "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

fn create_crypto_study(
    manager: &JobManager,
    name: &str,
    start_date: &str,
    end_date: &str,
) -> qsuite_factor_service::StudyRecord {
    manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name,
            description: "crypto test",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[
                StudySegmentInput {
                    name: "Mining".into(),
                    start_date: start_date.into(),
                    end_date: Some(end_date.into()),
                },
                StudySegmentInput {
                    name: "Holdout".into(),
                    start_date: "2025-01-01".into(),
                    end_date: Some("2025-01-31".into()),
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap()
}

fn create_cn_a_study(manager: &JobManager, name: &str) -> qsuite_factor_service::StudyRecord {
    manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "cn_a test",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Mining".into(),
                start_date: "2024-01-01".into(),
                end_date: Some("2024-12-31".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            }],
            ignore_discovery_watermark: false,
            holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
            set_default: false,
        })
        .unwrap()
}

const CRYPTO_EXPR_TOML: &str = r#"
[params]
w = 5

[steps]
ret = "close / ts_delay(close, w) - 1"
output = "ret"
"#;

const CN_A_EXPR_TOML: &str = "[steps]\noutput = \"close\"\n";

fn create_factor_in_study(
    manager: &JobManager,
    study_id: i64,
    name: &str,
    toml: &str,
) -> qsuite_factor_service::FactorRecord {
    let store = manager.factor_service();
    let study = store.resolve_study(Some(&study_id.to_string())).unwrap();
    let market = study.market.parse::<qsuite_core::MarketDomain>().unwrap();
    let checked = qsuite_factor::compile_expr(market, toml).unwrap();
    let outcome = store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market,
            name: Some(name),
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    let id = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    store
        .attach_factor_to_study(
            study_id,
            id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap()
}

#[test]
fn crypto_study_submit_overrides_execute_and_hash_diff() {
    let (dir, manager) = setup_manager();
    let study = create_crypto_study(&manager, "btc_1h", "2024-12-01", "2024-12-31");
    let factor = create_factor_in_study(&manager, study.id, "mom_w", CRYPTO_EXPR_TOML);

    let default_job = manager
        .submit_factor_eval_for_actor(
            &TaskActor::Admin,
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor.name.clone().unwrap(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: true,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap();
    let default_spec = load_request_json(&manager, default_job.task_id);
    assert!(default_spec["eval_config"].is_null());
    assert_eq!(
        default_spec["instruments"],
        serde_json::json!(["BTCUSDT-PERP.BINANCE"])
    );
    assert_eq!(default_spec["include_series"], true);
    let default_ts: TimeSeriesEvalConfig =
        serde_json::from_value(default_spec["ts_config"].clone()).unwrap();
    assert_eq!(
        default_ts.start_time_ms,
        chrono::DateTime::parse_from_rfc3339("2024-12-01T00:00:00.000Z")
            .unwrap()
            .timestamp_millis()
    );
    assert_eq!(
        default_ts.end_time_ms,
        Some(
            chrono::DateTime::parse_from_rfc3339("2024-12-31T23:59:59.999Z")
                .unwrap()
                .timestamp_millis()
        )
    );
    assert_eq!(default_ts.position_mode, TimeSeriesPositionMode::LongShort);
    assert_eq!(default_ts.fee_bps, 5.0);
    assert_eq!(default_ts.exec_price, ExecPriceMode::Open);

    let overridden_job = manager
        .submit_factor_eval_for_actor(
            &TaskActor::Admin,
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor.name.clone().unwrap(),
                segment_seq: Some(1),
                params: BTreeMap::from([("w".into(), "8".into())]),
                include_series: true,
                overrides: FactorEvalOverrides {
                    position_mode: Some(TimeSeriesPositionMode::LongOnly),
                    fee_bps: Some(8.0),
                    exec_price: Some(ExecPriceMode::Vwap),
                    norm_window_bars: Some(48),
                    z_max: Some(3.0),
                    ..FactorEvalOverrides::default()
                },
            },
        )
        .unwrap();
    let overridden_spec = load_request_json(&manager, overridden_job.task_id);
    let overridden_ts: TimeSeriesEvalConfig =
        serde_json::from_value(overridden_spec["ts_config"].clone()).unwrap();
    assert_eq!(
        overridden_ts.position_mode,
        TimeSeriesPositionMode::LongOnly
    );
    assert_eq!(overridden_ts.fee_bps, 8.0);
    assert_eq!(overridden_ts.exec_price, ExecPriceMode::Vwap);
    assert_eq!(overridden_ts.norm_window_bars, Some(48));
    assert_eq!(overridden_ts.z_max, 3.0);
    assert_eq!(
        overridden_ts.param_overrides,
        vec![("w".to_string(), "8".to_string())]
    );

    // Seed 2024-11-25..2025-01-01 (37 days * 24h) so warmup + full inclusive 2024-12-31 are present.
    let seed_start_ms = chrono::DateTime::parse_from_rfc3339("2024-11-25T00:00:00Z")
        .unwrap()
        .timestamp_millis();
    let crypto_store = seed_crypto_store(&dir.path().join("crypto"), seed_start_ms, 37 * 24);
    let spec = qsuite_factor::FactorSpec::parse_toml(CRYPTO_EXPR_TOML).unwrap();
    let ids = vec![
        "BTCUSDT-PERP.BINANCE"
            .parse::<CryptoInstrumentId>()
            .unwrap(),
    ];
    let default_report =
        qsuite_eval::evaluate_time_series_factor(&crypto_store, &spec, &ids, &default_ts).unwrap();
    let overridden_report =
        qsuite_eval::evaluate_time_series_factor(&crypto_store, &spec, &ids, &overridden_ts)
            .unwrap();
    assert_ne!(
        default_report.eval_config_hash,
        overridden_report.eval_config_hash
    );
    assert!(!overridden_report.daily_curve.is_empty());
    let last_day = overridden_report.daily_curve.last().unwrap().day_utc_ms;
    assert_eq!(
        last_day,
        chrono::DateTime::parse_from_rfc3339("2024-12-31T00:00:00Z")
            .unwrap()
            .timestamp_millis(),
        "inclusive 2024-12-31 end_time_ms must retain bars on 2024-12-31"
    );

    // Invalid CTA overrides are rejected with Invalid.
    for bad in [
        FactorEvalOverrides {
            fee_bps: Some(-1.0),
            ..FactorEvalOverrides::default()
        },
        FactorEvalOverrides {
            z_max: Some(0.0),
            ..FactorEvalOverrides::default()
        },
        FactorEvalOverrides {
            norm_window_bars: Some(5),
            ..FactorEvalOverrides::default()
        },
    ] {
        let err = manager
            .submit_factor_eval_for_actor(
                &TaskActor::Admin,
                &study.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: factor.name.clone().unwrap(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: bad,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Invalid(_)),
            "expected Invalid, got {err:?}"
        );
    }

    // Inverted dates on crypto study segment return Invalid (bypass create_study guard via SQL).
    let bad_study = create_crypto_study(&manager, "btc_bad", "2024-12-01", "2024-12-31");
    let bad_factor = create_factor_in_study(&manager, bad_study.id, "mom_bad", CRYPTO_EXPR_TOML);
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_segments SET start_date = '2024-12-31T12:00:00Z', end_date = '2024-12-31T11:00:00Z' WHERE study_id = ?1 AND seq = 1",
                [bad_study.id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let err = manager
        .submit_factor_eval_for_actor(
            &TaskActor::Admin,
            &bad_study.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: bad_factor.name.unwrap(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, JobsError::Invalid(ref msg) if msg.contains("start_time_ms")),
        "expected Invalid mentioning start_time_ms, got {err:?}"
    );
}

#[test]
fn crypto_study_rejects_backfill_and_locks_holdout_audit() {
    let (_dir, manager) = setup_manager();
    let study = create_crypto_study(&manager, "btc_holdout", "2024-12-01", "2024-12-31");
    let factor = create_factor_in_study(&manager, study.id, "mom_h", CRYPTO_EXPR_TOML);

    let err = manager
        .submit_factor_eval_for_actor(
            &TaskActor::Admin,
            &study.id.to_string(),
            SubmitFactorEval {
                backfill: Some(BackfillTarget {
                    eval_id: 1,
                    eval_config_hash: "abc".into(),
                    evaluated_at: "2024-12-01T00:00:00Z".into(),
                }),
                factor: factor.name.clone().unwrap(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(err, JobsError::Invalid(ref msg) if msg.contains("backfill is not supported for crypto factor evaluations")),
        "unexpected error: {err:?}"
    );

    // Advance study directly to segment 2 (holdout_audit) for lock testing.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE studies SET current_segment_seq = 2 WHERE id = ?1",
                [study.id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    for (label, params, overrides) in [
        (
            "position_mode",
            BTreeMap::new(),
            FactorEvalOverrides {
                position_mode: Some(TimeSeriesPositionMode::LongOnly),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "fee_bps",
            BTreeMap::new(),
            FactorEvalOverrides {
                fee_bps: Some(10.0),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "exec_price",
            BTreeMap::new(),
            FactorEvalOverrides {
                exec_price: Some(ExecPriceMode::Vwap),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "norm_window_bars",
            BTreeMap::new(),
            FactorEvalOverrides {
                norm_window_bars: Some(100),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "z_max",
            BTreeMap::new(),
            FactorEvalOverrides {
                z_max: Some(3.0),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "params",
            BTreeMap::from([("w".into(), "10".into())]),
            FactorEvalOverrides::default(),
        ),
    ] {
        let err = manager
            .submit_factor_eval_for_actor(
                &TaskActor::Admin,
                &study.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: factor.name.clone().unwrap(),
                    segment_seq: Some(2),
                    params,
                    include_series: false,
                    overrides,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Conflict(_)),
            "expected Conflict for holdout override {label}, got {err:?}"
        );
    }

    // Matching defaults succeed on holdout_audit.
    let ok = manager.submit_factor_eval_for_actor(
        &TaskActor::Admin,
        &study.id.to_string(),
        SubmitFactorEval {
            backfill: None,
            factor: factor.name.unwrap(),
            segment_seq: Some(2),
            params: BTreeMap::new(),
            include_series: false,
            overrides: FactorEvalOverrides::default(),
        },
    );
    assert!(ok.is_ok(), "unexpected error: {ok:?}");
}

#[test]
fn crypto_mining_range_locks_all_cta_overrides_and_uses_inclusive_end() {
    let (_dir, manager) = setup_manager();
    let store = manager.factor_service();
    let range = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "btc_range",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-12-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let checked =
        qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, CRYPTO_EXPR_TOML).unwrap();
    let factor = match store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::Crypto,
            name: Some("g_mom"),
            description: None,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
    };

    let job = manager
        .submit_range_factor_eval(
            &range.id.to_string(),
            SubmitFactorEval {
                backfill: None,
                factor: factor.id.to_string(),
                segment_seq: None,
                params: BTreeMap::new(),
                include_series: false,
                overrides: FactorEvalOverrides::default(),
            },
        )
        .unwrap();
    let spec = load_request_json(&manager, job.task_id);
    let ts: TimeSeriesEvalConfig = serde_json::from_value(spec["ts_config"].clone()).unwrap();
    assert_eq!(
        ts.end_time_ms,
        Some(
            chrono::DateTime::parse_from_rfc3339("2024-12-31T23:59:59.999Z")
                .unwrap()
                .timestamp_millis()
        )
    );

    // Same-as-default overrides are accepted.
    assert!(
        manager
            .submit_range_factor_eval(
                &range.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: factor.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: FactorEvalOverrides {
                        position_mode: Some(TimeSeriesPositionMode::LongShort),
                        fee_bps: Some(5.0),
                        exec_price: Some(ExecPriceMode::Open),
                        norm_window_bars: Some(720),
                        z_max: Some(2.0),
                        ..FactorEvalOverrides::default()
                    },
                },
            )
            .is_ok()
    );

    for (label, overrides) in [
        (
            "exec_price",
            FactorEvalOverrides {
                exec_price: Some(ExecPriceMode::Vwap),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "fee_bps",
            FactorEvalOverrides {
                fee_bps: Some(6.0),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "position_mode",
            FactorEvalOverrides {
                position_mode: Some(TimeSeriesPositionMode::LongOnly),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "norm_window_bars",
            FactorEvalOverrides {
                norm_window_bars: Some(360),
                ..FactorEvalOverrides::default()
            },
        ),
        (
            "z_max",
            FactorEvalOverrides {
                z_max: Some(2.5),
                ..FactorEvalOverrides::default()
            },
        ),
    ] {
        let err = manager
            .submit_range_factor_eval(
                &range.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: factor.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Conflict(_)),
            "expected Conflict for mining-arena override {label}, got {err:?}"
        );
    }
}

#[test]
fn cross_market_override_mutual_exclusion() {
    let (_dir, manager) = setup_manager();
    let store = manager.factor_service();

    let crypto_study = create_crypto_study(&manager, "cm_crypto", "2024-12-01", "2024-12-31");
    let crypto_f = create_factor_in_study(&manager, crypto_study.id, "cf", CRYPTO_EXPR_TOML);
    let cn_study = create_cn_a_study(&manager, "cm_cna");
    let cn_f = create_factor_in_study(&manager, cn_study.id, "af", CN_A_EXPR_TOML);

    let crypto_range = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "cm_crypto_r",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-12-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();
    let cn_range = store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cm_cna_r",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-12-31",
            ..Default::default()
        })
        .unwrap();

    for (field, json_val) in [
        ("neutralize", serde_json::json!({"neutralize": "market"})),
        ("decay", serde_json::json!({"decay": 2})),
        ("truncation", serde_json::json!({"truncation": 0.08})),
        ("booksize", serde_json::json!({"booksize": 1000000.0})),
        ("ic_horizon", serde_json::json!({"ic_horizon": 5})),
        ("min_list_days", serde_json::json!({"min_list_days": 30})),
        ("quantiles", serde_json::json!({"quantiles": false})),
    ] {
        let overrides_s: FactorEvalOverrides = serde_json::from_value(json_val.clone()).unwrap();
        let err = manager
            .submit_factor_eval_for_actor(
                &TaskActor::Admin,
                &crypto_study.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: crypto_f.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: overrides_s,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Invalid(ref msg) if msg.contains(field)),
            "crypto study expected Invalid mentioning {field}, got {err:?}"
        );

        let overrides_r: FactorEvalOverrides = serde_json::from_value(json_val).unwrap();
        let err = manager
            .submit_range_factor_eval(
                &crypto_range.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: crypto_f.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: overrides_r,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Invalid(ref msg) if msg.contains(field)),
            "crypto range expected Invalid mentioning {field}, got {err:?}"
        );
    }

    for (field, json_val) in [
        (
            "position_mode",
            serde_json::json!({"position_mode": "long_only"}),
        ),
        ("fee_bps", serde_json::json!({"fee_bps": 5.0})),
        (
            "norm_window_bars",
            serde_json::json!({"norm_window_bars": 48}),
        ),
        ("z_max", serde_json::json!({"z_max": 2.0})),
    ] {
        let overrides_s: FactorEvalOverrides = serde_json::from_value(json_val.clone()).unwrap();
        let err = manager
            .submit_factor_eval_for_actor(
                &TaskActor::Admin,
                &cn_study.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: cn_f.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: overrides_s,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Invalid(ref msg) if msg.contains(field)),
            "cn_a study expected Invalid mentioning {field}, got {err:?}"
        );

        let overrides_r: FactorEvalOverrides = serde_json::from_value(json_val).unwrap();
        let err = manager
            .submit_range_factor_eval(
                &cn_range.id.to_string(),
                SubmitFactorEval {
                    backfill: None,
                    factor: cn_f.id.to_string(),
                    segment_seq: None,
                    params: BTreeMap::new(),
                    include_series: false,
                    overrides: overrides_r,
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Invalid(ref msg) if msg.contains(field)),
            "cn_a range expected Invalid mentioning {field}, got {err:?}"
        );
    }
}
