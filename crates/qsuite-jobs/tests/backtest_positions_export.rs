use flate2::{Compression, write::GzEncoder};
use qsuite_backtest_store::{
    BacktestArchive, BacktestTaskRequest, CreateStrategyInput, RecordBuildSuccessInput,
};
use qsuite_backtest_types::{BacktestMetrics, BacktestRunInput};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, RiskStatus, SecurityId, SecurityIndustry,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_factor_service::{
    CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{PathSource, StorageLayout, blobs::put_blob, tasks::TaskStore};
use qsuite_store::DataStore;
use std::{collections::BTreeMap, io::Write};

fn day(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn gz_blob(blobs_dir: &std::path::Path, text: &str) -> String {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(text.as_bytes()).unwrap();
    let bytes = enc.finish().unwrap();
    put_blob(blobs_dir, &bytes).unwrap()
}

fn dummy_run_input(start: TradeDate, end: TradeDate) -> BacktestRunInput {
    let initial_cash = Decimal::from(100_000);
    BacktestRunInput {
        market: "cn_a".into(),
        bar_interval: "1d".into(),
        quote_currency: "CNY".into(),
        max_leverage: Decimal::ONE,
        total_funding_pnl: Decimal::ZERO,
        liquidation_count: 0,
        holdings_attribution: None,
        strategy_name: "demo".into(),
        strategy_version: "1".into(),
        strategy_description: String::new(),
        start_date: start,
        end_date: end,
        benchmark: None,
        initial_cash,
        config_json: serde_json::json!({}),
        params: BTreeMap::new(),
        data_latest_date: end,
        metrics: BacktestMetrics {
            trading_days: 2,
            start_date: start,
            end_date: end,
            initial_cash,
            final_equity: initial_cash,
            total_return: Some(0.0),
            cagr: None,
            benchmark_total_return: None,
            benchmark_annualized_return: None,
            excess_return: None,
            annualized_excess_return: None,
            volatility: None,
            sharpe: None,
            sortino: None,
            max_drawdown: 0.0,
            max_drawdown_peak_date: None,
            max_drawdown_trough_date: None,
            max_drawdown_recovery_date: None,
            max_drawdown_days: 0,
            calmar: None,
            information_ratio: None,
            daily_win_rate: None,
            total_fills: 0,
            closed_trades: 0,
            trade_win_rate: None,
            profit_loss_ratio: None,
            avg_daily_turnover: None,
            turnover: None,
            utilization: None,
            min_utilization: None,
            utilization_error: None,
            capacity_wan: None,
            cost_ratio: None,
            trades_per_year: None,
            total_commission: Decimal::ZERO,
            total_stamp_duty: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            reject_stats: Default::default(),
            notices: Vec::new(),
            yearly: Vec::new(),
        },
        equity_curve: Vec::new(),
        trades: Vec::new(),
        timing: None,
    }
}

fn seed_strategy_and_build(manager: &JobManager, name: &str, market: &str) -> (i64, i64) {
    let store = manager.backtest_store();
    let strategy = store
        .create_strategy(&CreateStrategyInput {
            name: name.into(),
            market: market.into(),
            source_code: "pub struct S;".into(),
            ..Default::default()
        })
        .unwrap()
        .strategy;
    store.mark_strategy_building(strategy.id).unwrap();
    let build = store
        .record_strategy_build_success(
            strategy.id,
            &RecordBuildSuccessInput {
                source_code: "pub struct S;".into(),
                source_sha256: "a".repeat(64),
                ..Default::default()
            },
        )
        .unwrap();
    (strategy.id, build.id)
}

fn seed_run_with_archive(
    manager: &JobManager,
    study_id: i64,
    segment_seq: i32,
    strategy_id: i64,
    build_id: i64,
    archive: Option<&BacktestArchive>,
) -> i64 {
    let task = manager
        .backtest_store()
        .create_backtest_task(
            study_id,
            segment_seq,
            None,
            strategy_id,
            build_id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 32, "2026-01-01T00:00:00Z")?;
            assert_eq!(claimed.map(|t| t.task_id), Some(task.id));
            Ok::<_, qsuite_storage::StorageError>(())
        })
        .unwrap();
    manager
        .backtest_store()
        .complete_with_archive(
            task.id,
            "sha",
            dummy_run_input(day("2024-01-02"), day("2024-01-05")),
            archive,
        )
        .unwrap()
        .run_id
        .unwrap()
}

fn read_all_parts(manager: &JobManager, study: &str, run_id: i64, kind: &str) -> String {
    let mut out = String::new();
    for part in 0usize.. {
        let Some((text, count)) = manager
            .read_archive_part(study, run_id, kind, part)
            .unwrap()
        else {
            panic!("unexpected None at part {part}");
        };
        out.push_str(&text);
        if part + 1 == count {
            return out;
        }
    }
    unreachable!()
}

#[test]
fn read_archive_part_enriches_legacy_cn_a_chunks_preserves_new_and_handles_crypto() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();

    // Seed CN-A market store with PIT industry switch, delisting, missing mapping, and special-char sector name.
    let days = [
        day("2024-01-02"),
        day("2024-01-03"),
        day("2024-01-04"),
        day("2024-01-05"),
    ];
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let s2: SecurityId = "600001.SH".parse().unwrap();
    let s3: SecurityId = "000001.SZ".parse().unwrap();
    let s4: SecurityId = "000002.SZ".parse().unwrap();
    let store = DataStore::new(layout.market_dir());
    let mut cal = vec![CALENDAR_START_DATE];
    cal.extend_from_slice(&days);
    store
        .publish_trading_calendar(&TradingCalendar::new(cal).unwrap())
        .unwrap();
    let mut secs = vec![
        SecurityInfo::stock(s1, Board::Main, "S1", days[0], None).unwrap(),
        SecurityInfo::stock(s2, Board::Main, "S2", days[0], Some(days[3])).unwrap(),
        SecurityInfo::stock(s3, Board::Main, "S3", days[0], None).unwrap(),
        SecurityInfo::stock(s4, Board::Main, "S4", days[0], None).unwrap(),
    ];
    secs.sort_by_key(|s| s.security_id);
    store.publish_security_info(&secs).unwrap();
    let mut bars = Vec::new();
    for &dt in &days {
        for &id in &[s1, s2, s3, s4] {
            if id == s2 && dt >= days[3] {
                continue;
            }
            bars.push(DailyBar {
                security_id: id,
                trade_date: dt,
                open: Decimal::from(10),
                high: Decimal::from(10),
                low: Decimal::from(10),
                close: Decimal::from(10),
                pre_close: Decimal::from(10),
                volume: 1000,
                amount: Decimal::from(10_000),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    bars.sort_by_key(|b| (b.security_id, b.trade_date));
    store
        .publish_market_tables(&[], &BTreeMap::from([(2024, bars)]), true)
        .unwrap();
    let mut ind = vec![
        SecurityIndustry {
            security_id: s1,
            in_date: days[0],
            out_date: Some(days[2]),
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        },
        SecurityIndustry {
            security_id: s1,
            in_date: days[2],
            out_date: None,
            sector: "电子".into(),
            industry: "半导体".into(),
            subindustry: "半导体".into(),
        },
        SecurityIndustry {
            security_id: s2,
            in_date: days[0],
            out_date: None,
            sector: "医药生物".into(),
            industry: "中药".into(),
            subindustry: "中药".into(),
        },
        SecurityIndustry {
            security_id: s4,
            in_date: days[0],
            out_date: None,
            sector: "特殊,行业\"X\"".into(),
            industry: "子类".into(),
            subindustry: "子类".into(),
        },
    ];
    ind.sort_by_key(|r| (r.security_id, r.in_date));
    store.publish_security_industry(&ind).unwrap();

    // Create CN-A study + strategy + build.
    let cn_study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cn_pit",
            description: "CN PIT",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-05".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strategy_id, build_id) = seed_strategy_and_build(&manager, "cn_strat", "cn_a");

    // 1. Legacy 8-column archive split mid-line across 4 chunks (including a chunk with NO newline!).
    let legacy_chunks = [
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\r\n2024-01-02,600000.SH,100,0,10,10,1000,0.2\r\n2024-01-04,600000.",
        "SH,100,100,10,10",
        ",1000,0.2\n2024-01-05,600001.SH,100,100,10,10,1000,0.2\n2024-01-02,000001.SZ,100,0,10,10,1000,0.2\n",
        "2024-01-02,IF2403.CCFX,-1,0,3500,3500,1000,0.2\n2024-01-02,000002.SZ,100,0,10,10,1000,0.2\n\n",
    ];
    let blobs_dir = layout.blobs_dir();
    let legacy_archive = BacktestArchive {
        positions: legacy_chunks
            .iter()
            .map(|c| gz_blob(&blobs_dir, c))
            .collect(),
        logs: vec![gz_blob(&blobs_dir, "hello log\n")],
    };
    let legacy_run = seed_run_with_archive(
        &manager,
        cn_study.id,
        1,
        strategy_id,
        build_id,
        Some(&legacy_archive),
    );
    let legacy_out = read_all_parts(&manager, "cn_pit", legacy_run, "positions");
    let expected = concat!(
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\r\n",
        "2024-01-02,600000.SH,100,0,10,10,1000,0.2,801780,银行\r\n",
        "2024-01-04,600000.SH,100,100,10,10,1000,0.2,801080,电子\n",
        // s2 delisted on 2024-01-05 -> listed_on is false -> empty sector
        "2024-01-05,600001.SH,100,100,10,10,1000,0.2,,\n",
        // s3 has no industry rows -> empty sector
        "2024-01-02,000001.SZ,100,0,10,10,1000,0.2,,\n",
        // futures symbol -> empty sector
        "2024-01-02,IF2403.CCFX,-1,0,3500,3500,1000,0.2,,\n",
        // non-canonical sector name with comma and quote -> empty code + RFC-4180 escaped name
        "2024-01-02,000002.SZ,100,0,10,10,1000,0.2,,\"特殊,行业\"\"X\"\"\"\n",
        "\n",
    );
    assert_eq!(legacy_out, expected);
    // Logs passthrough untouched.
    assert_eq!(
        read_all_parts(&manager, "cn_pit", legacy_run, "logs"),
        "hello log\n"
    );

    // 2. New 10-column archive is returned verbatim (not double-appended).
    let modern_text = "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n2024-01-02,600000.SH,100,0,10,10,1000,0.2,801780,银行\n";
    let modern_archive = BacktestArchive {
        positions: vec![gz_blob(&blobs_dir, modern_text)],
        logs: vec![gz_blob(&blobs_dir, "")],
    };
    let modern_run = seed_run_with_archive(
        &manager,
        cn_study.id,
        1,
        strategy_id,
        build_id,
        Some(&modern_archive),
    );
    assert_eq!(
        read_all_parts(&manager, "cn_pit", modern_run, "positions"),
        modern_text
    );

    // 3. Header-only legacy 8-column archive upgrades header without loading data rows.
    let header_only_archive = BacktestArchive {
        positions: vec![gz_blob(
            &blobs_dir,
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n",
        )],
        logs: vec![gz_blob(&blobs_dir, "")],
    };
    let header_only_run = seed_run_with_archive(
        &manager,
        cn_study.id,
        1,
        strategy_id,
        build_id,
        Some(&header_only_archive),
    );
    assert_eq!(
        read_all_parts(&manager, "cn_pit", header_only_run, "positions"),
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n"
    );

    // 4. Run without archive returns None; unknown kind errors.
    let unarchived = seed_run_with_archive(&manager, cn_study.id, 1, strategy_id, build_id, None);
    assert_eq!(
        manager
            .read_archive_part("cn_pit", unarchived, "positions", 0)
            .unwrap(),
        None
    );
    assert!(
        manager
            .read_archive_part("cn_pit", unarchived, "other", 0)
            .is_err()
    );

    // 5. Crypto study: empty positions archive AND legacy 8-column positions archive both work cleanly
    //    without touching A-share security_industry.
    let crypto_study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_pit",
            description: "Crypto PIT",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-05".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (c_strat, c_build) = seed_strategy_and_build(&manager, "crypto_strat", "crypto");
    let crypto_empty = seed_run_with_archive(
        &manager,
        crypto_study.id,
        1,
        c_strat,
        c_build,
        Some(&BacktestArchive {
            positions: vec![gz_blob(&blobs_dir, "")],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );
    assert_eq!(
        read_all_parts(&manager, "crypto_pit", crypto_empty, "positions"),
        ""
    );
    let crypto_legacy = seed_run_with_archive(
        &manager,
        crypto_study.id,
        1,
        c_strat,
        c_build,
        Some(&BacktestArchive {
            positions: vec![gz_blob(
                &blobs_dir,
                "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,BTCUSDT-PERP.BINANCE,1,1,42000,42500,42500,0.5",
            )],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );
    assert_eq!(
        read_all_parts(&manager, "crypto_pit", crypto_legacy, "positions"),
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n2024-01-02,BTCUSDT-PERP.BINANCE,1,1,42000,42500,42500,0.5,,"
    );
}

#[test]
fn read_archive_part_handles_missing_market_manifest_and_missing_industry_table() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "no_ind",
            description: "No Ind",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strat, build) = seed_strategy_and_build(&manager, "no_ind_strat", "cn_a");
    let run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![gz_blob(
                &layout.blobs_dir(),
                "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.2\n",
            )],
            logs: vec![gz_blob(&layout.blobs_dir(), "")],
        }),
    );
    // 1. No market manifest at all -> graceful empty sector columns.
    assert_eq!(
        read_all_parts(&manager, "no_ind", run, "positions"),
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n2024-01-02,600000.SH,100,0,10,10,1000,0.2,,\n"
    );

    // 2. Market manifest exists, but security_industry table is absent -> graceful empty sector columns.
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    assert_eq!(
        read_all_parts(&manager, "no_ind", run, "positions"),
        "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n2024-01-02,600000.SH,100,0,10,10,1000,0.2,,\n"
    );
}

#[test]
fn legacy_positions_export_pins_single_industry_snapshot_across_chunks_and_cold_cache() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();

    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(s1, Board::Main, "S1", d0, None).unwrap()])
        .unwrap();
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(
                2024,
                vec![
                    DailyBar {
                        security_id: s1,
                        trade_date: d0,
                        open: Decimal::from(10),
                        high: Decimal::from(10),
                        low: Decimal::from(10),
                        close: Decimal::from(10),
                        pre_close: Decimal::from(10),
                        volume: 1000,
                        amount: Decimal::from(10_000),
                        has_price_limit: false,
                        limit_up: Decimal::ZERO,
                        limit_down: Decimal::ZERO,
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    },
                    DailyBar {
                        security_id: s1,
                        trade_date: d1,
                        open: Decimal::from(10),
                        high: Decimal::from(10),
                        low: Decimal::from(10),
                        close: Decimal::from(10),
                        pre_close: Decimal::from(10),
                        volume: 1000,
                        amount: Decimal::from(10_000),
                        has_price_limit: false,
                        limit_up: Decimal::ZERO,
                        limit_down: Decimal::ZERO,
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    },
                ],
            )]),
            true,
        )
        .unwrap();
    // Revision 1: 600000.SH is 银行 (801780).
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pin_test",
            description: "Pin Test",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strat, build) = seed_strategy_and_build(&manager, "pin_strat", "cn_a");
    let blobs_dir = layout.blobs_dir();
    let run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![
                gz_blob(
                    &blobs_dir,
                    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.5\n",
                ),
                gz_blob(&blobs_dir, "2024-01-03,600000.SH,100,100,10,10,1000,0.5\n"),
            ],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );

    // 1. Fetch part 0 under Revision 1 -> pins manifest M1.
    let part0 = manager
        .read_archive_part_with_manifest("pin_test", run, "positions", 0, None)
        .unwrap()
        .unwrap();
    let m1 = part0
        .market_manifest
        .clone()
        .expect("part 0 must return pinned market_manifest");
    assert_eq!(part0.count, 2);
    assert!(
        part0
            .text
            .contains("2024-01-02,600000.SH,100,0,10,10,1000,0.5,801780,银行\n")
    );

    // 2. Publish Revision 2 between part 0 and part 1: 600000.SH switches to 电子 (801080).
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "电子".into(),
            industry: "半导体".into(),
            subindustry: "半导体".into(),
        }])
        .unwrap();

    // 3. Fetch part 1 using pinned M1 -> MUST stay on Revision 1 (801780,银行), ZERO mixed revisions.
    let part1 = manager
        .read_archive_part_with_manifest("pin_test", run, "positions", 1, Some(&m1))
        .unwrap()
        .unwrap();
    assert_eq!(part1.market_manifest.as_deref(), Some(m1.as_str()));
    assert_eq!(
        part1.text,
        "2024-01-03,600000.SH,100,100,10,10,1000,0.5,801780,银行\n"
    );

    // 4. Cold-cache reload (fresh JobManager) using M1 still resolves immutable history/M1.json.
    let cold_manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let part1_cold = cold_manager
        .read_archive_part_with_manifest("pin_test", run, "positions", 1, Some(&m1))
        .unwrap()
        .unwrap();
    assert_eq!(part1_cold.market_manifest.as_deref(), Some(m1.as_str()));
    assert_eq!(
        part1_cold.text,
        "2024-01-03,600000.SH,100,100,10,10,1000,0.5,801780,银行\n"
    );

    // 5. A fresh export starting at part 0 after Revision 2 pins M2 consistently across all parts.
    let fresh0 = manager
        .read_archive_part_with_manifest("pin_test", run, "positions", 0, None)
        .unwrap()
        .unwrap();
    let m2 = fresh0.market_manifest.clone().unwrap();
    assert_ne!(m1, m2);
    assert!(fresh0.text.contains("801080,电子"));
    let fresh1 = manager
        .read_archive_part_with_manifest("pin_test", run, "positions", 1, Some(&m2))
        .unwrap()
        .unwrap();
    assert_eq!(
        fresh1.text,
        "2024-01-03,600000.SH,100,100,10,10,1000,0.5,801080,电子\n"
    );

    // 6. Invalid or nonexistent pinned manifest fails closed explicitly (never falls back to live).
    assert!(
        manager
            .read_archive_part_with_manifest("pin_test", run, "positions", 1, Some("not-a-sha"))
            .is_err()
    );
    assert!(
        manager
            .read_archive_part_with_manifest(
                "pin_test",
                run,
                "positions",
                1,
                Some(&"f".repeat(64)),
            )
            .is_err()
    );
}

#[test]
fn legacy_positions_export_pins_none_manifest_sentinel_across_chunks() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();

    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "none_pin",
            description: "None Pin",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strat, build) = seed_strategy_and_build(&manager, "none_strat", "cn_a");
    let blobs_dir = layout.blobs_dir();
    let run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![
                gz_blob(
                    &blobs_dir,
                    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.5\n",
                ),
                gz_blob(&blobs_dir, "2024-01-03,600000.SH,100,100,10,10,1000,0.5\n"),
            ],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );

    // Part 0 sees ManifestNotFound -> pins "none".
    let part0 = manager
        .read_archive_part_with_manifest("none_pin", run, "positions", 0, None)
        .unwrap()
        .unwrap();
    assert_eq!(part0.market_manifest.as_deref(), Some("none"));
    assert!(
        part0
            .text
            .contains("2024-01-02,600000.SH,100,0,10,10,1000,0.5,,\n")
    );

    // Publish market manifest + industry mid-export.
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(s1, Board::Main, "S1", d0, None).unwrap()])
        .unwrap();
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    // Part 1 with pinned "none" remains consistent (empty sector columns).
    let part1 = manager
        .read_archive_part_with_manifest("none_pin", run, "positions", 1, Some("none"))
        .unwrap()
        .unwrap();
    assert_eq!(part1.market_manifest.as_deref(), Some("none"));
    assert_eq!(
        part1.text,
        "2024-01-03,600000.SH,100,100,10,10,1000,0.5,,\n"
    );
}

#[test]
fn corrupt_registered_industry_table_errors_explicitly_never_silently_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();

    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(s1, Board::Main, "S1", d0, None).unwrap()])
        .unwrap();
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "corrupt_ind",
            description: "Corrupt Ind",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strat, build) = seed_strategy_and_build(&manager, "corrupt_strat", "cn_a");
    let blobs_dir = layout.blobs_dir();
    let run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![gz_blob(
                &blobs_dir,
                "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.5\n",
            )],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );
    let header_only_run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![gz_blob(
                &blobs_dir,
                "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n",
            )],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );

    let manifest = store.read_manifest().unwrap();
    let ind_path = layout
        .market_dir()
        .join(manifest.tables.security_industry.unwrap().path);

    // 1. Corrupt registered security_industry.parquet bytes -> fresh manager MUST fail closed.
    std::fs::write(&ind_path, b"corrupt-parquet").unwrap();
    let cold_corrupt = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let err = cold_corrupt
        .read_archive_part_with_manifest("corrupt_ind", run, "positions", 0, None)
        .unwrap_err();
    assert!(
        err.to_string().contains("security_industry"),
        "expected security_industry error, got: {err}"
    );
    // Even header-only legacy archive must NOT silently bypass corrupt registered industry table.
    assert!(
        cold_corrupt
            .read_archive_part_with_manifest("corrupt_ind", header_only_run, "positions", 0, None)
            .is_err()
    );

    // 2. Missing registered security_industry.parquet file -> MUST fail closed.
    std::fs::remove_file(&ind_path).unwrap();
    let cold_missing = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    assert!(
        cold_missing
            .read_archive_part_with_manifest("corrupt_ind", run, "positions", 0, None)
            .is_err()
    );

    // 3. Corrupt manifest.json -> MUST fail closed (distinct from ManifestNotFound).
    std::fs::write(store.manifest_path(), b"{corrupt-json").unwrap();
    let cold_bad_manifest = JobManager::new(JobsConfig::new(layout)).unwrap();
    assert!(
        cold_bad_manifest
            .read_archive_part_with_manifest("corrupt_ind", run, "positions", 0, None)
            .is_err()
    );
}

#[test]
fn hot_cached_industry_lookup_detects_delete_truncate_and_same_length_tamper() {
    let tmp = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();

    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(s1, Board::Main, "S1", d0, None).unwrap()])
        .unwrap();
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    let study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "hot_cache_verify",
            description: "Hot Cache Verify",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let (strat, build) = seed_strategy_and_build(&manager, "hot_cache_strat", "cn_a");
    let blobs_dir = layout.blobs_dir();
    let run = seed_run_with_archive(
        &manager,
        study.id,
        1,
        strat,
        build,
        Some(&BacktestArchive {
            positions: vec![
                gz_blob(
                    &blobs_dir,
                    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.5\n",
                ),
                gz_blob(&blobs_dir, "2024-01-03,600000.SH,100,100,10,10,1000,0.5\n"),
            ],
            logs: vec![gz_blob(&blobs_dir, "")],
        }),
    );

    let manifest = store.read_manifest().unwrap();
    let ind_path = layout
        .market_dir()
        .join(manifest.tables.security_industry.unwrap().path);
    let original_bytes = std::fs::read(&ind_path).unwrap();
    assert!(original_bytes.len() > 8);

    // Helper: restore valid file and warm up hot pit_sector_cache on the SAME JobManager.
    let warmup = || -> String {
        std::fs::write(&ind_path, &original_bytes).unwrap();
        let part0 = manager
            .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 0, None)
            .unwrap()
            .unwrap();
        assert!(part0.text.contains("801780,银行"));
        part0.market_manifest.unwrap()
    };

    // Case 1: Hot cache warmed -> DELETE registered security_industry -> fresh export & pinned part MUST fail.
    let m1 = warmup();
    std::fs::remove_file(&ind_path).unwrap();
    let err_del_new = manager
        .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 0, None)
        .unwrap_err();
    assert!(
        err_del_new.to_string().contains("security_industry"),
        "expected security_industry delete error, got: {err_del_new}"
    );
    // Warm up again and verify pinned part 1 hot-cache hit also fails on delete.
    let _ = warmup();
    std::fs::remove_file(&ind_path).unwrap();
    assert!(
        manager
            .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 1, Some(&m1))
            .is_err()
    );

    // Case 2: Hot cache warmed -> TRUNCATE registered security_industry -> fresh export MUST fail.
    let _ = warmup();
    std::fs::write(&ind_path, &original_bytes[..original_bytes.len() / 2]).unwrap();
    let err_trunc = manager
        .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 0, None)
        .unwrap_err();
    assert!(
        err_trunc.to_string().contains("integrity mismatch")
            && err_trunc.to_string().contains("security_industry"),
        "expected size integrity mismatch error, got: {err_trunc}"
    );

    // Case 3: Hot cache warmed -> SAME-LENGTH byte tamper -> fresh export MUST fail on sha256 mismatch.
    let _ = warmup();
    let mut tampered = original_bytes.clone();
    tampered[0] ^= 0xFF;
    assert_eq!(tampered.len(), original_bytes.len());
    std::fs::write(&ind_path, &tampered).unwrap();
    let err_tamper = manager
        .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 0, None)
        .unwrap_err();
    assert!(
        err_tamper.to_string().contains("sha256 mismatch")
            && err_tamper.to_string().contains("security_industry"),
        "expected sha256 mismatch error, got: {err_tamper}"
    );

    // After restoring the valid file, export succeeds again cleanly (dirty cache entry was evicted).
    let restored_m = warmup();
    let part1 = manager
        .read_archive_part_with_manifest("hot_cache_verify", run, "positions", 1, Some(&restored_m))
        .unwrap()
        .unwrap();
    assert_eq!(
        part1.text,
        "2024-01-03,600000.SH,100,100,10,10,1000,0.5,801780,银行\n"
    );
}
