use qsuite_core::*;
use qsuite_eval::{EvalConfig, EvalContext, EvalError, ExecPriceMode, evaluate_factor_report};
use qsuite_factor::{FactorSpec, check_factor, evaluate_on_panel_from};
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

fn fixture() -> (Fixture, DataStore, [TradeDate; 9]) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let fixture = Fixture(std::env::temp_dir().join(format!(
        "qsuite-eval-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )));
    fs::create_dir(&fixture.0).unwrap();
    let store = DataStore::new(&fixture.0);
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
    assert_eq!(panel.loaded.numeric.len(), 1);
    let mask = context.mask();
    let first = panel.eval_start_idx;
    let history = evaluate_on_panel_from(&checked, panel, mask, 0).unwrap();
    let output = evaluate_on_panel_from(&checked, panel, mask, first).unwrap();
    assert_eq!(history.dates, panel.dates);
    assert_eq!(output.dates, panel.dates[first..]);
    let n = panel.securities.len();
    assert!(
        history.values[first * n..]
            .iter()
            .zip(&output.values)
            .all(|(a, b)| a.to_bits() == b.to_bits())
    );
    assert_eq!(
        &output.dates[..context.obs_dates().len()],
        context.obs_dates()
    );
    assert_eq!(context.eval_dates(), &dates[5..]);
    assert!(
        evaluate_on_panel_from(&checked, panel, mask, panel.dates.len())
            .unwrap()
            .values
            .is_empty()
    );
    assert!(evaluate_on_panel_from(&checked, panel, mask, panel.dates.len() + 1).is_err());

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
