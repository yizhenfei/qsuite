use qsuite_core::*;
use qsuite_eval::{EvalConfig, EvalContext, EvalError, ExecPriceMode, evaluate_factor_report};
use qsuite_factor::FactorSpec;
use qsuite_store::DataStore;
use std::{fs, path::PathBuf};

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn shared_context_matches_individual_reports() {
    let fixture = Fixture(std::env::temp_dir().join(format!("qsuite-eval-{}", std::process::id())));
    fs::create_dir(&fixture.0).unwrap();
    let store = DataStore::new(&fixture.0);
    let dates =
        [19, 20, 21, 24, 25, 26, 27, 28, 31].map(|day| TradeDate::from_ymd(1990, 12, day).unwrap());
    let index_id = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index_id, "Index", dates[0], None).unwrap()];
    let mut members = vec![];
    let mut industries = vec![];
    let mut bars = vec![];
    for i in 0..13u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
        members.push(
            IndexConstituent::new(index_id, id, dates[0], (i == 0).then_some(dates[2])).unwrap(),
        );
        industries.push(SecurityIndustry {
            security_id: id,
            sector: (i % 2).to_string(),
            industry: (i % 3).to_string(),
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
    store.publish_security_info(&securities).unwrap();
    store.publish_security_industry(&industries).unwrap();
    let index_bars = dates.map(|date| {
        let price = Decimal::from(100);
        IndexDailyBar::new(
            index_id, date, price, price, price, price, price, 100, price,
        )
        .unwrap()
    });
    store.publish_index_tables(&index_bars, &members).unwrap();
    store
        .publish_market_tables(&[], &[(1990, bars)].into(), true)
        .unwrap();

    let mut config = EvalConfig::new(dates[5]);
    config.decay = 2;
    config.param_overrides = vec![("k".into(), "3".into())];
    let fast =
        FactorSpec::parse_toml("[params]\nk = 2\n[steps]\noutput = 'cs_rank(close) * k'").unwrap();
    let slow =
        FactorSpec::parse_toml("[params]\nk = 2\n[steps]\noutput = 'cs_rank(ts_delta(close, k))'")
            .unwrap();
    let (context, timing) = EvalContext::load_with_timing(&store, &config, 3).unwrap();
    assert_eq!(timing.panel_load.cols, 13);
    for (spec, warmup) in [(&fast, 0), (&slow, 3)] {
        let (individual, timing) =
            qsuite_eval::evaluate_factor_report_with_timing(&store, spec, &config).unwrap();
        let shared = context.evaluate(spec, &config).unwrap();
        assert_eq!(timing.panel_load.cols, if warmup == 0 { 12 } else { 13 });
        assert_eq!(shared.config.warmup_days, warmup);
        assert!(!shared.ic_series.is_empty());
        assert_eq!(
            serde_json::to_vec(&individual).unwrap(),
            serde_json::to_vec(&shared).unwrap()
        );
    }
    let shallow = EvalContext::load(&store, &config, 0).unwrap();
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
        serde_json::to_vec(&evaluate_factor_report(&store, &fast, &config).unwrap()).unwrap(),
        serde_json::to_vec(&context.evaluate(&fast, &config).unwrap()).unwrap(),
    );
}
