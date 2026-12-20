use qsuite_strategy_sdk::{
    FactorView, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol, TradingPhase,
};

use super::*;
use crate::BacktestEngine;

mod topk {
    include!("../../../qsuite-strategy-compiler/src/templates/factor_topk_rebalance.rs");
    pub(super) fn strategy() -> impl Strategy {
        CustomStrategy::default()
    }
}
mod dual {
    include!("../../../qsuite-strategy-compiler/src/templates/dual_factor_filter.rs");
    pub(super) fn strategy() -> impl Strategy {
        CustomStrategy::default()
    }
}

fn check_ex_date_exit(
    mut strategy: impl Strategy,
    code: &str,
    cash: &str,
    original: i64,
    adjusted: i64,
) {
    use qsuite_strategy_sdk::Side;
    let days = [day("2024-01-02"), day("2024-01-03"), day("2024-01-04")];
    let sec =
        SecurityInfo::stock(id(code), Board::Main, "stock", CALENDAR_START_DATE, None).unwrap();
    let symbol = Symbol::from_str(code);
    let mut bars = vec![
        bar(&sec, days[0], "10", "10"),
        bar(&sec, days[1], "10", "10"),
        bar(&sec, days[2], "7.14", "7.14"),
    ];
    for bar in &mut bars {
        bar.volume = 1_000_000;
        bar.amount = bar.close * d("1000000");
    }
    let event = CorporateAction {
        share_multiplier: d("1.4"),
        cum_adj_factor: d("1.4"),
        ..action(&sec, days[2], ActionKind::Ordinary)
    };
    let (_tmp, store) = fixture(&days, vec![sec], bars, vec![event]);
    let mut config = BacktestConfig::new(days[0], days[2]);
    config.benchmark = None;
    config.initial_cash = d(cash);
    for slot in ["alpha", "filter", "signal"] {
        config.insert_factor_map(
            slot,
            BTreeMap::from([
                (days[0], vec![FactorView { symbol, value: 1. }]),
                (days[1], vec![]),
            ]),
        );
    }
    let params = BTreeMap::from([
        ("top_k".into(), "1".into()),
        ("rebalance_days".into(), "1".into()),
        ("max_total_weight_bps".into(), "9900".into()),
    ]);
    let result = BacktestEngine::run(&store, config, &mut strategy, &params).unwrap();
    assert_eq!(result.fills.len(), 2);
    let buy = &result.fills[0];
    let sell = &result.fills[1];
    assert_eq!(
        (buy.trade_date, buy.side, buy.qty),
        (days[1], Side::Buy, original)
    );
    assert_eq!(
        (sell.trade_date, sell.side, sell.qty),
        (days[2], Side::Sell, adjusted)
    );
    assert!(result.final_positions.is_empty());
    assert!(
        result
            .orders
            .iter()
            .all(|o| o.submitted_phase == TradingPhase::BeforeTrading)
    );

    struct Overnight(Symbol, i64);
    impl Strategy for Overnight {
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "overnight".into(),
                version: "1".into(),
                description: String::new(),
            }
        }
        fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
            use qsuite_strategy_sdk::{OrderType, StrategyContextExt};
            match ctx.trade_day_index() {
                0 => {
                    ctx.order_target_qty(self.0, self.1, OrderType::Market)?;
                }
                1 => {
                    ctx.order_target_qty(self.0, 0, OrderType::Market)?;
                }
                _ => {}
            }
            Ok(())
        }
    }
    let fixed = BacktestEngine::run(
        &store,
        result.config,
        &mut Overnight(symbol, original),
        &BTreeMap::new(),
    )
    .unwrap();
    assert_eq!(fixed.fills[1].qty, original);
    assert_eq!(fixed.final_positions[0].sellable_qty, adjusted - original);
}

#[test]
fn official_templates_sell_all_ex_date_shares() {
    for (code, cash, original, adjusted) in [
        ("600000.SH", "60000", 5900, 8260),
        ("000001.SZ", "12000", 1100, 1540),
    ] {
        check_ex_date_exit(topk::strategy(), code, cash, original, adjusted);
        check_ex_date_exit(dual::strategy(), code, cash, original, adjusted);
    }
}

#[test]
fn factor_visibility_tracks_market_phase() {
    let friday = day("2024-01-05");
    let monday = day("2024-01-08");
    let sec = stock();
    let (_tmp, store) = fixture(
        &[friday, monday],
        vec![sec.clone()],
        vec![bar(&sec, friday, "10", "10"), bar(&sec, monday, "10", "10")],
        vec![],
    );
    let symbol = Symbol::from_str(STOCK);
    let other = Symbol::from_str("600001.SH");
    let rows = |value| {
        vec![
            FactorView {
                symbol: other,
                value: -1.0,
            },
            FactorView { symbol, value },
        ]
    };
    let mut config = BacktestConfig::new(friday, monday);
    config.benchmark = None;
    config.lookback_days = 0;
    config.insert_factor_map(
        "alpha",
        BTreeMap::from([(friday, rows(1.0)), (monday, rows(2.0))]),
    );

    let mut strategy = Observe::default();
    BacktestEngine::run(&store, config, &mut strategy, &BTreeMap::new()).unwrap();
    use TradingPhase::*;
    assert_eq!(
        strategy.seen,
        [
            (Init, None),
            (BeforeTrading, None),
            (OnBarOpen, None),
            (OnBarClose, Some(1.0)),
            (AfterTrading, Some(1.0)),
            (BeforeTrading, Some(1.0)),
            (OnBarOpen, Some(1.0)),
            (OnBarClose, Some(2.0)),
            (AfterTrading, Some(2.0)),
            (Finish, None),
        ]
    );
}

#[derive(Default)]
struct Observe {
    seen: Vec<(TradingPhase, Option<f64>)>,
}

impl Observe {
    fn record(&mut self, ctx: &dyn StrategyContext) {
        let factors = ctx.factors("alpha");
        assert!(
            factors
                .windows(2)
                .all(|pair| pair[0].symbol < pair[1].symbol)
        );
        let value = ctx.factor("alpha", Symbol::from_str(STOCK));
        assert_eq!(value, factors.first().map(|entry| entry.value));
        assert_eq!(ctx.factor("missing", Symbol::from_str(STOCK)), None);
        assert!(ctx.factors("missing").is_empty());
        self.seen.push((ctx.trading_phase(), value));
    }
}

impl Strategy for Observe {
    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "observe".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn init(
        &mut self,
        ctx: &mut dyn StrategyContext,
        _: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_before_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_bar_open(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_bar_close(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_after_trading(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }

    fn on_finish(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        self.record(ctx);
        Ok(())
    }
}

#[test]
fn cancelled_backtest_does_not_read_market_or_initialize_strategy() {
    let tmp = tempfile::tempdir().unwrap();
    let date = day("2024-01-05");
    let mut strategy = Observe::default();
    let result = BacktestEngine::run_with_options::<_, Vec<u8>>(
        &DataStore::new(tmp.path()),
        BacktestConfig::new(date, date),
        &mut strategy,
        &BTreeMap::new(),
        None,
        Some(&std::sync::atomic::AtomicBool::new(true)),
    );
    assert!(matches!(result, Err(BacktestError::Cancelled)));
    assert!(strategy.seen.is_empty());
}

#[test]
fn daily_factor_table_sorts_searches_and_reports_heap_bytes() {
    let d1 = day("2024-01-05");
    let d2 = day("2024-01-08");
    let d_missing = day("2024-01-09");
    let s1 = id("600000.SH");
    let s2 = id("600001.SH");
    let s3 = id("000001.SZ");
    let table = crate::DailyFactorTable::from_daily_rows(BTreeMap::from([
        (d1, vec![(s2, 2.0), (s3, 3.0), (s1, 1.0)]),
        (d2, vec![(s1, 10.0), (s2, 20.0)]),
    ]));
    assert!(!table.is_empty());
    assert_eq!(table.dates_len(), 2);
    assert_eq!(table.entries_len(), 5);
    assert_eq!(
        table.slice_on(d1),
        &[
            FactorView {
                symbol: crate::symbol_from_security_id(s3),
                value: 3.0,
            },
            FactorView {
                symbol: crate::symbol_from_security_id(s1),
                value: 1.0,
            },
            FactorView {
                symbol: crate::symbol_from_security_id(s2),
                value: 2.0,
            },
        ]
    );
    assert_eq!(table.slice_on(d2).len(), 2);
    assert!(table.slice_on(d_missing).is_empty());
    let expected_bytes = 2 * std::mem::size_of::<TradeDate>()
        + 3 * std::mem::size_of::<usize>()
        + 5 * std::mem::size_of::<FactorView>();
    assert_eq!(table.heap_bytes(), expected_bytes);
}
