use qsuite_core::*;
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    ComputePool, EvalBatch, EvalConfig, EvalConfigExt, EvalContext, EvalError, ExecPriceMode,
    evaluate_batch, evaluate_factor_report,
};
use qsuite_factor::{
    BuiltinField, CheckedFactor, FactorSpec, FieldSet, check_factor, evaluate_on_panel_from,
};
use qsuite_store::DataStore;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
};

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn empty_store() -> (Fixture, DataStore) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "qsuite-eval-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&fixture.0).unwrap();
    let store = DataStore::new(&fixture.0);
    (fixture, store)
}

fn fixture() -> (Fixture, DataStore, [TradeDate; 9]) {
    let (fixture, store) = empty_store();
    let dates =
        [19, 20, 21, 24, 25, 26, 27, 28, 31].map(|day| TradeDate::from_ymd(1990, 12, day).unwrap());
    let index_id = "000300.SH".parse().unwrap();
    let second_index = "000905.SH".parse().unwrap();
    let late_index = "000852.SH".parse().unwrap();
    let mut securities = vec![
        SecurityInfo::index(index_id, "Index", dates[0], None).unwrap(),
        SecurityInfo::index(second_index, "Second Index", dates[0], None).unwrap(),
        SecurityInfo::index(late_index, "Late Index", dates[5], None).unwrap(),
    ];
    let mut members = vec![];
    let mut industries = vec![];
    let mut bars = vec![];
    for i in 0..13u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(
            IndexConstituent::new(index_id, id, dates[0], (i == 0).then_some(dates[2])).unwrap(),
        );
        if i == 2 {
            members.push(IndexConstituent::new(second_index, id, dates[4], None).unwrap());
            members.push(IndexConstituent::new(late_index, id, dates[1], None).unwrap());
        }
        industries.push(SecurityIndustry {
            security_id: id,
            sector: (i % 2).to_string(),
            industry: (i % 3).to_string(),
            subindustry: (i % 3).to_string(),
            in_date: dates[0],
            out_date: None,
        });
        for (t, &trade_date) in dates.iter().enumerate() {
            let suspended = i == 1 && (3..=5).contains(&t);
            let price = 10 + i + (t as u32 * (i + 3) % 13);
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: price.into(),
                high: price.into(),
                low: price.into(),
                close: price.into(),
                pre_close: price.into(),
                volume: if suspended { 0 } else { 100 },
                amount: if suspended { 0 } else { 100 * price }.into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: if suspended {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                },
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.to_vec()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    let index_bars = [index_id, second_index]
        .into_iter()
        .flat_map(|id| {
            dates.into_iter().enumerate().map(move |(i, date)| {
                let price = Decimal::from(if id == index_id { 100 } else { 200 + i as i64 });
                IndexDailyBar::new(id, date, price, price, price, price, price, 100, price).unwrap()
            })
        })
        .collect::<Vec<_>>();
    members.sort_by_key(|m| (m.index_id, m.security_id, m.in_date));
    store.publish_index_tables(&index_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &[(1990, bars)].into(), true)
        .unwrap();
    (fixture, store, dates)
}

fn long_market() -> (Fixture, DataStore, EvalConfig) {
    let (fixture, store) = empty_store();
    let start = TradeDate::from_ymd(1990, 12, 19)
        .unwrap()
        .days_since_epoch();
    let dates: Vec<_> = (0..)
        .filter(|i| (i + 2) % 7 < 5)
        .take(400)
        .map(|i| TradeDate::from_days_since_epoch(start + i).unwrap())
        .collect();
    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "CSI 300", dates[0], None).unwrap()];
    let mut members = Vec::new();
    let mut industries = Vec::new();
    let mut actions = Vec::new();
    let mut bars = std::collections::BTreeMap::new();
    for i in 0..16u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        industries.push(SecurityIndustry {
            security_id: id,
            sector: (i % 2).to_string(),
            industry: (i % 3).to_string(),
            subindustry: (i % 4).to_string(),
            in_date: dates[0],
            out_date: None,
        });
        let multiplier = Decimal::new(110 + i64::from(i), 2);
        actions.push(CorporateAction {
            security_id: id,
            ex_date: dates[180 + i as usize * 11],
            action_kind: ActionKind::Ordinary,
            cash_dividend_per_unit: Decimal::ZERO,
            share_multiplier: multiplier,
            rights_ratio: Decimal::ZERO,
            rights_price: Decimal::ZERO,
            cum_adj_factor: multiplier,
        });
        let mut previous = 100 + i;
        for (t, &trade_date) in dates.iter().enumerate() {
            let t = t as u32;
            let suspended = t > 0 && (t + 7 * i).is_multiple_of(53);
            let spread = if suspended { 0 } else { 2 };
            let price = if suspended {
                previous
            } else {
                100 + 3 * i + (t * (i + 7) + t * t) % 47
            };
            let volume = if suspended {
                0
            } else {
                1000 + (t * (i + 3) + i * i) % 131
            };
            bars.entry(trade_date.year())
                .or_insert_with(Vec::new)
                .push(DailyBar {
                    security_id: id,
                    trade_date,
                    open: (price + u32::from(!suspended && t.is_multiple_of(2))).into(),
                    high: (price + spread).into(),
                    low: (price - spread).into(),
                    close: price.into(),
                    pre_close: previous.into(),
                    volume: volume.into(),
                    amount: (price * volume).into(),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: if suspended {
                        TradeStatus::Suspended
                    } else {
                        TradeStatus::Trading
                    },
                    risk_status: RiskStatus::Normal,
                });
            previous = price;
        }
    }
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(t, &date)| {
            let price = Decimal::from(3000 + (t as i64 * 7) % 53);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    store.publish_index_tables(&index_bars, &members).unwrap();
    store.publish_market_tables(&actions, &bars, true).unwrap();
    let mut config = EvalConfig::new(dates[361]);
    config.decay = 3;
    (fixture, store, config)
}

fn market_factors(dir: &std::path::Path, factors: &mut Vec<(PathBuf, CheckedFactor)>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            market_factors(&path, factors);
        } else if path.extension().is_some_and(|ext| ext == "toml") {
            let spec = FactorSpec::parse_toml(&fs::read_to_string(&path).unwrap())
                .unwrap_or_else(|e| panic!("{path:?} {e:?}"));
            let checked = check_factor(&spec).unwrap_or_else(|e| panic!("{path:?} {e:?}"));
            let fields = FieldSet::from_checked(&checked);
            if fields.tushare_fields().is_empty()
                && !fields.iter().any(|f| {
                    matches!(
                        f,
                        BuiltinField::Cap | BuiltinField::CircCap | BuiltinField::EtfShare
                    )
                })
            {
                factors.push((path, checked));
            }
        }
    }
}

#[test]
fn issue_21_batch_matches_individual_signals_and_reports() {
    let (_fixture, store, config) = long_market();
    let mut factors = Vec::new();
    market_factors(
        &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../factors"),
        &mut factors,
    );
    factors.sort_by(|a, b| a.0.cmp(&b.0));
    let find = |name: &str| {
        factors
            .iter()
            .position(|(path, _)| path.file_stem().unwrap() == name)
            .unwrap()
    };
    let short = find("alpha191_alpha067");
    let long = find("alpha191_alpha146");
    let rolling = find("wq101_alpha045");
    assert_eq!(factors[short].1.warmup_days, 121);
    assert_eq!(factors[long].1.warmup_days, 304);
    let pool = ComputePool::new(4);
    let compare = |ids: Vec<usize>| {
        let checked = ids.iter().map(|&i| &factors[i].1);
        let warmup = checked.clone().map(|f| f.warmup_days).max().unwrap();
        let request = config
            .data_request(warmup, FieldSet::from_batch(checked.clone()))
            .unwrap();
        let view = DataEngine::new(store.clone())
            .prepare_shared(&request)
            .unwrap();
        let batch = EvalBatch::new(&pool, view, config.clone(), ids.len());
        let base_bytes = batch.reserved_bytes();
        let batch = batch.with_shared_expressions(checked);
        if ids.len() == factors.len() {
            assert!(warmup >= 304);
            assert!(batch.reserved_bytes() > base_bytes);
        }
        let results = evaluate_batch(ids.clone(), 4, |i| {
            let (path, f) = &factors[i];
            batch
                .evaluate_with_signal_and_timing(&f.spec)
                .unwrap_or_else(|e| panic!("{path:?} {e:?}"))
        });
        let mut differences = Vec::new();
        for (&i, (report, signal, _)) in ids.iter().zip(results) {
            let (path, f) = &factors[i];
            let mut engine = DataEngine::new(store.clone());
            let individual = evaluate_factor_report(&mut engine, &f.spec, &config)
                .unwrap_or_else(|e| panic!("{path:?} {e:?}"));
            let ctx = EvalContext::prepare(
                &mut engine,
                &config,
                f.warmup_days,
                FieldSet::from_checked(f),
            )
            .unwrap();
            let panel = ctx.panel();
            let reference =
                evaluate_on_panel_from(f, panel, ctx.mask(), panel.eval_start_idx).unwrap();
            if [short, long, rolling].contains(&i) {
                assert!(signal.iter().any(|v| v.is_finite()), "{path:?}");
            }
            let bits_match = signal
                .iter()
                .map(|v| v.to_bits())
                .eq(reference.values.iter().map(|v| v.to_bits()));
            let reports_match =
                serde_json::to_vec(&individual).unwrap() == serde_json::to_vec(&report).unwrap();
            if !bits_match || !reports_match {
                differences.push((path, bits_match, reports_match));
            }
        }
        eprintln!(
            "batch size={} warmup={warmup} differences={}",
            ids.len(),
            differences.len()
        );
        assert!(differences.is_empty(), "{differences:?}");
    };
    compare(vec![short, long]);
    compare(vec![long, short]);
    compare(vec![short, rolling, long]);
    compare(vec![long, rolling, short]);
    compare((0..factors.len()).collect());
}

#[test]
fn top5_matches_individual_reports_with_shared_expressions_and_overrides() {
    use qsuite_eval::NeutralizeMode;
    use qsuite_factor::ColumnBuffer;
    use qsuite_factor_types::eval::HeadEvalSpec;
    use std::sync::Arc;

    let (_fixture, store, mut config) = long_market();
    config.start = TradeDate::from_ymd(1992, 3, 2).unwrap();
    config.ic_horizon = 3;
    config.periods_per_year = Some(365.);
    config.custom_head = Some(HeadEvalSpec {
        horizon: 5,
        head_quantile: 0.4,
    });
    config.param_overrides = vec![("w".into(), "3".into())];
    let variants = ["", "-"].map(|sign| {
        let spec = FactorSpec::parse_toml(&format!(
            "[params]\nw=2\n[steps]\noutput='{sign}cs_rank(ts_delta(close, w))'"
        ))
        .unwrap();
        check_factor(&spec).unwrap()
    });
    let pool = ComputePool::new(1);
    for mode in [
        NeutralizeMode::None,
        NeutralizeMode::Market,
        NeutralizeMode::Sector,
        NeutralizeMode::Industry,
        NeutralizeMode::MarketSize,
        NeutralizeMode::SectorSize,
        NeutralizeMode::IndustrySize,
    ] {
        config.neutralize = Some(mode);
        let request = config
            .data_request(8, FieldSet::from_batch(&variants))
            .unwrap();
        let screen_request = config
            .signal_data_request(8, FieldSet::from_batch(&variants))
            .unwrap();
        assert_eq!(screen_request.sim_context, request.sim_context);
        assert_eq!(
            screen_request.fields.contains(&BuiltinField::CircCap),
            mode.uses_size()
        );
        assert!(!screen_request.fields.contains(&BuiltinField::Amount));
        assert!(request.fields.contains(&BuiltinField::Amount));
        let explicit = config
            .signal_data_request(
                8,
                [BuiltinField::Amount, BuiltinField::CircCap]
                    .into_iter()
                    .collect(),
            )
            .unwrap();
        assert!(
            explicit.fields.contains(&BuiltinField::Amount)
                && explicit.fields.contains(&BuiltinField::CircCap)
        );
        let mut view = DataEngine::new(store.clone())
            .prepare_shared(&request)
            .unwrap();
        let data = Arc::make_mut(&mut view);
        assert!(data.first > 0 && data.panel.eval_start_idx > 3);
        let width = data.securities().len();
        let caps = (0..width).map(|i| (i * i) as f64).collect::<Vec<_>>();
        data.panel.loaded.numeric.insert(
            BuiltinField::CircCap,
            ColumnBuffer::contiguous(caps.repeat(data.panel.rows()), width),
        );
        data.initial_price_history[1] = Some((0, 6));
        data.prices[5][2] = f64::NAN;
        let spec = &variants[0].spec;
        let report = EvalContext(&view).evaluate(spec, &config).unwrap();
        let mut narrow = DataEngine::new(store.clone())
            .prepare_shared(&screen_request)
            .unwrap();
        let data = Arc::make_mut(&mut narrow);
        if mode.uses_size() {
            data.panel.loaded.numeric.insert(
                BuiltinField::CircCap,
                view.panel.loaded.numeric[&BuiltinField::CircCap].clone(),
            );
        }
        data.initial_price_history[1] = Some((0, 6));
        data.prices[5][2] = f64::NAN;
        let standalone = EvalBatch::without_forward_returns(&pool, narrow.clone(), config.clone());
        let screen = EvalBatch::without_forward_returns(&pool, narrow, config.clone());
        let batch = EvalBatch::new(&pool, view, config.clone(), 2);
        assert_eq!(screen.reserved_bytes(), 0);
        assert!(batch.reserved_bytes() > 0);
        let screen = screen.with_shared_expressions(&variants);
        let batch = batch.with_shared_expressions(&variants);
        assert_eq!(report.config.warmup_days, 3);
        let r = report.research.unwrap();
        assert_ne!(
            r.custom_head_ir.map(f64::to_bits),
            r.top5_ir_5d.map(f64::to_bits)
        );
        for (h, expected) in [
            (1, [r.top5_ann_excess, r.top5_ir, r.top5_one_sided_turnover]),
            (
                5,
                [
                    r.top5_ann_excess_5d,
                    r.top5_ir_5d,
                    r.top5_one_sided_turnover_5d,
                ],
            ),
            (
                10,
                [
                    r.top5_ann_excess_10d,
                    r.top5_ir_10d,
                    r.top5_one_sided_turnover_10d,
                ],
            ),
            (
                20,
                [
                    r.top5_ann_excess_20d,
                    r.top5_ir_20d,
                    r.top5_one_sided_turnover_20d,
                ],
            ),
        ] {
            assert!(expected.iter().all(Option::is_some), "{mode:?} {h}");
            for inputs in [&standalone, &screen, &batch] {
                let (ann, ir, turnover) = inputs.evaluate_top5(spec, h).unwrap();
                assert_eq!(
                    [ann, ir, turnover].map(|x| x.map(f64::to_bits)),
                    expected.map(|x| x.map(f64::to_bits)),
                    "{mode:?} {h}"
                );
            }
        }
        let (_, _, timing) = batch
            .evaluate_with_signal_and_timing(&variants[1].spec)
            .unwrap();
        assert!(timing.expr_eval.shared_hits > 0);
        // Screening warmed the expression cache but left the IC return rows unbuilt.
        assert!(timing.simulate.forward_rows_built > 0);
        assert_eq!(timing.simulate.forward_rows_reused, 0);
    }
}

#[test]
fn sampled_cross_sections_keep_temporal_inputs_and_shared_columns_dense() {
    use qsuite_factor::{SharedExpressions, evaluate_on_panel, evaluate_on_panel_for_rows};

    let (_fixture, store, config) = long_market();
    let factors = [
        "cs_rank(close)",
        "cs_zscore(r + ts_mean(r, 5))",
        "cs_ind_neutralize_sector(ts_sma(-r, 3, 1))",
        "cs_rank(ts_regbeta_if(r, cs_rank(open), r > 0.2, 7))",
    ]
    .map(|expr| {
        let spec = FactorSpec::parse_toml(&format!("[steps]\nr='cs_rank(close)'\noutput='{expr}'"))
            .unwrap();
        check_factor(&spec).unwrap()
    });
    let warmup = factors.iter().map(|f| f.warmup_days).max().unwrap();
    let request = config
        .signal_data_request(warmup, FieldSet::from_batch(&factors))
        .unwrap();
    let view = DataEngine::new(store).prepare_shared(&request).unwrap();
    let panel = view.panel();
    let mask = view.mask();
    let width = panel.cols();
    let start = panel.eval_start_idx;
    let mut rows = vec![false; panel.rows()];
    for t in (start + view.first..panel.rows()).step_by(5) {
        rows[t] = true;
    }
    assert!(evaluate_on_panel_for_rows(&factors[0], panel, mask, &rows[1..]).is_err());
    let shared = SharedExpressions::new(view.clone(), &factors, usize::MAX).unwrap();
    // Start by sampling the shared root. Later factors consume its history.
    for factor in &factors {
        let full = evaluate_on_panel(factor, panel, mask).unwrap().values;
        let sampled = evaluate_on_panel_for_rows(factor, panel, mask, &rows).unwrap();
        let cached = shared.evaluate_for_rows(factor, &rows).unwrap();
        assert!(sampled.iter().any(|v| v.is_finite()));
        assert_eq!(sampled.len(), full.len());
        for (i, value) in full.iter().enumerate() {
            if rows[start + i / width] {
                assert_eq!(sampled[i].to_bits(), value.to_bits());
                assert_eq!(cached[i].to_bits(), value.to_bits());
            } else {
                // Each standalone expression ends in a sparse cross-section.
                assert!(sampled[i].is_nan());
            }
        }
        let dense = shared.evaluate(factor).unwrap().0;
        assert!(
            dense
                .values
                .iter()
                .zip(&full)
                .all(|(a, b)| a.to_bits() == b.to_bits())
        );
    }
}

#[test]
fn shared_context_matches_individual_reports() {
    let (_fixture, store, dates) = fixture();
    let mut config = EvalConfig::new(dates[5]);
    config.decay = 2;
    config.param_overrides = vec![("k".into(), "3".into())];
    let fast =
        FactorSpec::parse_toml("[params]\nk = 2\n[steps]\noutput = 'cs_rank(close) * k'").unwrap();
    let slow =
        FactorSpec::parse_toml("[params]\nk = 2\n[steps]\noutput = 'cs_rank(ts_delta(close, k))'")
            .unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let (context, timing) = EvalContext::load_with_timing(
        &mut engine,
        &config,
        3,
        qsuite_factor::FieldSet::from_factor(&fast).unwrap(),
    )
    .unwrap();
    assert_eq!(timing.panel_load.cols, 13);
    for (spec, warmup) in [(&fast, 0), (&slow, 3)] {
        let (individual, timing) = qsuite_eval::evaluate_factor_report_with_timing(
            &mut qsuite_data_engine::DataEngine::new(store.clone()),
            spec,
            &config,
        )
        .unwrap();
        let shared = context.evaluate(spec, &config).unwrap();
        assert_eq!(timing.panel_load.cols, if warmup == 0 { 12 } else { 13 });
        assert_eq!(shared.config.warmup_days, warmup);
        assert!(!shared.ic_series.is_empty());
        assert_eq!(
            serde_json::to_vec(&individual).unwrap(),
            serde_json::to_vec(&shared).unwrap()
        );
    }
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let shallow = EvalContext::load(&mut engine, &config, 0).unwrap();
    assert!(matches!(
        shallow.evaluate(&slow, &config),
        Err(EvalError::InvalidConfig(_))
    ));
    let mut incompatible = config.clone();
    incompatible.exec_price = ExecPriceMode::Vwap;
    assert!(matches!(
        context.evaluate(&fast, &incompatible),
        Err(EvalError::InvalidConfig(_))
    ));
    config.ic_horizon = 2;
    assert_eq!(
        serde_json::to_vec(
            &evaluate_factor_report(
                &mut qsuite_data_engine::DataEngine::new(store.clone()),
                &fast,
                &config
            )
            .unwrap()
        )
        .unwrap(),
        serde_json::to_vec(&context.evaluate(&fast, &config).unwrap()).unwrap(),
    );
}

#[test]
fn signal_matrix_matches_factor_report_and_checks_observation_shape() {
    let (_fixture, store, dates) = fixture();
    let mut config = EvalConfig::new(dates[5]);
    config.decay = 2;
    let spec = FactorSpec::parse_toml("[steps]\noutput = 'ts_delta(close, 2)'").unwrap();
    let checked = check_factor(&spec).unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let context = EvalContext::prepare(
        &mut engine,
        &config,
        checked.warmup_days,
        qsuite_factor::FieldSet::from_checked(&checked),
    )
    .unwrap();
    let panel = context.panel();
    use qsuite_factor::BuiltinField::{AdjClose, Amount, CircCap};
    assert_eq!(panel.loaded.numeric.len(), 3);
    for field in [AdjClose, Amount, CircCap] {
        assert!(panel.loaded.numeric.contains_key(&field));
    }
    let mask = context.mask();
    let first = panel.eval_start_idx;
    let history = evaluate_on_panel_from(&checked, panel, mask, 0).unwrap();
    let output = evaluate_on_panel_from(&checked, panel, mask, first).unwrap();
    assert_eq!(history.bar_times, panel.bar_times);
    assert_eq!(output.bar_times, panel.bar_times[first..]);
    let n = panel.securities.len();
    assert!(
        history.values[first * n..]
            .iter()
            .zip(&output.values)
            .all(|(a, b)| a.to_bits() == b.to_bits())
    );
    assert_eq!(
        &output.cn_a_dates()[..context.obs_dates().len()],
        context.obs_dates()
    );
    assert_eq!(context.eval_dates(), &dates[5..]);
    assert!(
        evaluate_on_panel_from(&checked, panel, mask, panel.rows())
            .unwrap()
            .values
            .is_empty()
    );
    assert!(evaluate_on_panel_from(&checked, panel, mask, panel.rows() + 1).is_err());

    let signal = &output.values[..context.obs_dates().len() * n];
    let report = context
        .evaluate_signal_matrix(signal, &checked.expr_hash, checked.warmup_days, &config)
        .unwrap();
    let factor_report = context.evaluate(&spec, &config).unwrap();
    assert_eq!(
        serde_json::to_vec(&report).unwrap(),
        serde_json::to_vec(&factor_report).unwrap()
    );
    assert!(matches!(
        context.evaluate_signal_matrix(&output.values, "signal", 0, &config),
        Err(EvalError::InvalidConfig(_))
    ));
    config.decay = 3;
    assert!(matches!(
        context.evaluate_signal_matrix(signal, "signal", 0, &config),
        Err(EvalError::InvalidConfig(_))
    ));
}

#[test]
fn resolved_benchmark_supplies_close_and_amount_independently_of_membership() {
    let (_fixture, store, dates) = fixture();
    let mut config = EvalConfig::new(dates[5]);
    config.universe = "000905.SH".parse().unwrap();
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    use qsuite_factor::BuiltinField::*;
    let fields: qsuite_factor::FieldSet = [AdjClose, BenchClose, BenchAmount].into_iter().collect();
    let linked_context = EvalContext::prepare(&mut engine, &config, 1, fields.clone()).unwrap();
    let mut overridden = config.clone();
    overridden.benchmark = Some("000300.SH".parse().unwrap());
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let override_context =
        EvalContext::prepare(&mut engine, &overridden, 1, fields.clone()).unwrap();
    let mut wide = config.clone();
    wide.universe = "000300.SH".parse().unwrap();
    wide.benchmark = Some("000905.SH".parse().unwrap());
    let mut engine = qsuite_data_engine::DataEngine::new(store.clone());
    let wide_context = EvalContext::prepare(&mut engine, &wide, 1, fields.clone()).unwrap();

    for field in ["bench_close", "bench_amount"] {
        let spec =
            FactorSpec::parse_toml(&format!("[steps]\noutput = 'close / ts_ret({field}, 1)'"))
                .unwrap();
        let linked = linked_context.evaluate(&spec, &config).unwrap();
        let overridden_report = override_context.evaluate(&spec, &overridden).unwrap();
        let wide = wide_context.evaluate(&spec, &wide).unwrap();
        assert_eq!(linked.config.benchmark, "000905.SH");
        assert_eq!(overridden_report.config.benchmark, "000300.SH");
        assert_eq!(overridden_report.config.universe, "000905.SH");
        assert_ne!(linked.eval_config_hash, overridden_report.eval_config_hash);
        assert_eq!(linked.daily[0].pool_count, 1);
        assert_eq!(overridden_report.daily[0].pool_count, 0);
        assert!(wide.daily[0].pool_count > 1);
        assert!(matches!(
            linked_context.evaluate(&spec, &overridden),
            Err(EvalError::InvalidConfig(_))
        ));
    }
}

#[test]
fn index_ranges_require_active_constituents_and_a_valid_benchmark() {
    let (_fixture, store, dates) = fixture();
    let mut config = EvalConfig::new(dates[1]);
    config.end = Some(dates[3]);
    config.benchmark = Some("000300.SH".parse().unwrap());
    for id in ["000905.SH", "000852.SH"] {
        config.universe = id.parse().unwrap();
        let expected = EvalError::DataError(format!(
            "no active constituents for {id} in {}..={}",
            dates[1], dates[3]
        ));
        assert_eq!(
            EvalContext::load(
                &mut qsuite_data_engine::DataEngine::new(store.clone()),
                &config,
                0
            )
            .err(),
            Some(expected)
        );
    }

    config.universe = "all-stock".parse().unwrap();
    for id in ["600000.SH", "000922.SH"] {
        config.benchmark = Some(id.parse().unwrap());
        let expected = EvalError::InvalidConfig(format!("unknown benchmark index {id}"));
        assert_eq!(
            EvalContext::load(
                &mut qsuite_data_engine::DataEngine::new(store.clone()),
                &config,
                0
            )
            .err(),
            Some(expected)
        );
    }
}

#[test]
fn size_neutralization_end_to_end_uses_circ_cap_and_keeps_raw_corr_size() {
    use qsuite_eval::{FingerprintConfig, NeutralizeMode};

    let (_fixture, store) = empty_store();
    let dates =
        [19, 20, 21, 24, 25, 26, 27, 28, 31].map(|day| TradeDate::from_ymd(1990, 12, day).unwrap());
    let index_id: SecurityId = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index_id, "Index", dates[0], None).unwrap()];
    let mut industries = vec![];
    let mut share_caps = vec![];
    let mut bars = vec![];
    let stock_count = 35u32;
    let zero_cap_id: SecurityId = "600000.SH".parse().unwrap();
    for i in 0..stock_count {
        let id: SecurityId = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        industries.push(SecurityIndustry {
            security_id: id,
            sector: (i % 3).to_string(),
            industry: (i % 5).to_string(),
            subindustry: (i % 5).to_string(),
            in_date: dates[0],
            out_date: None,
        });
        share_caps.push(ShareCapital {
            security_id: id,
            change_date: dates[0],
            total_shares: 100_000_000 + i64::from(i) * 20_000_000,
            circulating_shares: if i == 0 {
                0
            } else {
                50_000_000 + i64::from(i) * 15_000_000
            },
        });
        for (t, &trade_date) in dates.iter().enumerate() {
            let price = 10 + (i % 7) + (t as u32 * (i + 3) % 9);
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: price.into(),
                high: price.into(),
                low: price.into(),
                close: price.into(),
                pre_close: price.into(),
                volume: 100,
                amount: (100 * price).into(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.to_vec()).unwrap())
        .unwrap();
    securities.sort_by_key(|s| s.security_id);
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    store.publish_share_capital(&share_caps).unwrap();
    let index_bars = dates
        .into_iter()
        .map(|date| {
            let p = Decimal::from(100);
            IndexDailyBar::new(index_id, date, p, p, p, p, p, 100, p).unwrap()
        })
        .collect::<Vec<_>>();
    store.publish_index_tables(&index_bars, &[]).unwrap();
    store
        .publish_market_tables(&[], &[(1990, bars)].into(), true)
        .unwrap();

    let spec =
        FactorSpec::parse_toml("[steps]\noutput = 'log1p(to_raw_number(circ_cap))'").unwrap();
    let checked = check_factor(&spec).unwrap();
    let fp_cfg = FingerprintConfig::default();

    for mode in [
        NeutralizeMode::MarketSize,
        NeutralizeMode::SectorSize,
        NeutralizeMode::IndustrySize,
    ] {
        let mut cfg = EvalConfig::new(dates[3]);
        cfg.end = Some(dates[8]);
        cfg.universe = "all-stock".parse().unwrap();
        cfg.min_list_days = 0;
        cfg.neutralize = Some(mode);
        cfg.decay = 3;
        cfg.truncation = 0.08;

        let report =
            evaluate_factor_report(&mut DataEngine::new(store.clone()), &spec, &cfg).unwrap();
        let research = report.research.as_ref().expect("research metrics");
        assert!(
            research.corr_size.is_some_and(|c| c > 0.95),
            "mode={mode} expected raw corr_size > 0.95, got {:?}",
            research.corr_size
        );
        assert!(report.portfolio.avg_pool_count > 0.0);

        let mut engine = DataEngine::new(store.clone());
        let ctx =
            EvalContext::prepare(&mut engine, &cfg, checked.warmup_days, FieldSet::new()).unwrap();
        let zero_col = ctx
            .securities()
            .iter()
            .position(|s| s.security_id == zero_cap_id)
            .unwrap() as u32;
        let panel = ctx.extract_neutralized_panel(&spec, &cfg).unwrap();
        assert!(!panel.dates.is_empty());
        for day in 0..panel.day_count() {
            let (cols, values) = panel.row(day);
            assert!(
                !cols.contains(&zero_col),
                "mode={mode} zero circ_cap stock should be excluded"
            );
            assert_eq!(cols.len(), (stock_count - 1) as usize);
            assert!(
                values.iter().all(|v| v.abs() <= 1e-10),
                "mode={mode} log1p(circ_cap) residual should be ~0, max={}",
                values.iter().map(|v| v.abs()).fold(0.0_f64, f64::max)
            );
        }
        let fp = ctx.extract_fingerprint(&spec, &cfg, &fp_cfg).unwrap();
        assert_eq!(fp.neutralize, mode);
    }
}
