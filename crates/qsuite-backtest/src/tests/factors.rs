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
mod staggered {
    include!("../../../qsuite-strategy-compiler/src/templates/factor_topk_staggered.rs");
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
        type Params = qsuite_strategy_sdk::NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "overnight".into(),
                version: "1".into(),
                description: String::new(),
            }
        }
        fn on_bar_close(
            &mut self,
            ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
        ) -> StrategyResult<()> {
            use qsuite_strategy_sdk::{BaseContext, OrderType, Qty, TradingContext};
            match ctx.trade_day_index() {
                0 => {
                    ctx.order_target_qty(self.0, Qty::shares(self.1), OrderType::Market)?;
                }
                1 => {
                    ctx.order_target_qty(self.0, Qty::shares(0), OrderType::Market)?;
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
    assert_eq!(
        fixed.final_positions[0].sellable_qty.raw(),
        adjusted - original
    );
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
    type Params = qsuite_strategy_sdk::NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "observe".into(),
            version: "1".into(),
            description: String::new(),
        }
    }

    fn init_raw(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::InitContext<'_>,
        _: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
        Ok(())
    }

    fn on_before_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BeforeTradingContext<'_>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
        Ok(())
    }

    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
        Ok(())
    }

    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
        Ok(())
    }

    fn on_after_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::AfterTradingContext<'_>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
        Ok(())
    }

    fn on_finish(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::FinishContext<'_>,
    ) -> StrategyResult<()> {
        self.record(ctx.as_raw_mut());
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

#[test]
fn daily_factor_table_windowed_shares_storage_and_masks_outside_dates() {
    let d1 = day("2024-01-05");
    let d2 = day("2024-01-08");
    let d3 = day("2024-01-09");
    let s1 = id("600000.SH");
    let s2 = id("000001.SZ");
    let table = crate::DailyFactorTable::from_daily_rows(BTreeMap::from([
        (d1, vec![(s1, 1.0)]),
        (d2, vec![(s1, 2.0), (s2, 3.0)]),
        (d3, vec![(s2, 4.0)]),
    ]));
    let win = table.windowed(d2, d2);
    assert!(win.shares_storage_with(&table));
    assert!(win.slice_on(d1).is_empty());
    assert!(win.slice_on(d3).is_empty());
    assert_eq!(win.slice_on(d2), table.slice_on(d2));
    assert_eq!(win.dates_len(), 1);
    assert_eq!(win.entries_len(), 2);
    assert!(!win.is_empty());
    assert_eq!(win.heap_bytes(), table.heap_bytes());
    let expected = crate::DailyFactorTable::from_daily_rows(BTreeMap::from([(
        d2,
        vec![(s1, 2.0), (s2, 3.0)],
    )]));
    assert_eq!(win, expected);
    let empty_win = win.windowed(d1, d1);
    assert!(empty_win.is_empty());
    assert_eq!(empty_win.dates_len(), 0);
    assert_eq!(empty_win.entries_len(), 0);
}

#[test]
fn staggered_sells_only_due_fills_and_keeps_limit_down_inventory() {
    use qsuite_strategy_sdk::Side;
    let days = (2..=7)
        .map(|i| day(&format!("2024-01-{i:02}")))
        .collect::<Vec<_>>();
    let sec = stock();
    let symbol = Symbol::from_str(STOCK);
    let mut bars = days
        .iter()
        .map(|&date| {
            let mut row = bar(&sec, date, "10", "10");
            row.volume = 1000;
            row.amount = d("10000");
            row
        })
        .collect::<Vec<_>>();
    bars[3].has_price_limit = true;
    bars[3].limit_down = d("9");
    bars[3].limit_up = d("11");
    bars[3].open = d("9");
    bars[3].low = d("9");
    let (_tmp, store) = fixture(&days, vec![sec], bars, vec![]);
    let mut cfg = BacktestConfig::new(days[0], days[5]);
    cfg.benchmark = None;
    cfg.insert_factor_map(
        "signal",
        days[..2]
            .iter()
            .map(|&dt| (dt, vec![FactorView { symbol, value: 1. }]))
            .collect(),
    );
    let params = BTreeMap::from([
        ("rebalance_days".into(), "2".into()),
        ("top_k".into(), "1".into()),
    ]);
    let result = BacktestEngine::run(&store, cfg, &mut staggered::strategy(), &params).unwrap();
    let fills = result
        .fills
        .iter()
        .map(|f| (f.trade_date, f.side, f.qty))
        .collect::<Vec<_>>();
    assert_eq!(
        fills,
        vec![
            (days[1], Side::Buy, 100),
            (days[2], Side::Buy, 100),
            (days[4], Side::Sell, 100),
            (days[5], Side::Sell, 100)
        ]
    );
    assert_eq!(result.orders.len(), 4);
    assert!(result.final_positions.is_empty());
}

#[test]
fn end_of_day_exposures_use_only_current_and_previous_sessions() {
    use qsuite_core::{IndexDailyBar, SecurityIndustry, ShareCapital};
    use qsuite_strategy_sdk::OrderType;
    struct Equal(Vec<Symbol>);
    impl Strategy for Equal {
        type Params = qsuite_strategy_sdk::NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "equal".into(),
                version: "1".into(),
                description: String::new(),
            }
        }
        fn on_bar_open(
            &mut self,
            ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
        ) -> StrategyResult<()> {
            use qsuite_strategy_sdk::{BaseContext, TradingContext};
            if ctx.trade_day_index() == 0 {
                for &sym in &self.0 {
                    ctx.order_target_qty(
                        sym,
                        qsuite_strategy_sdk::Qty::shares(100),
                        OrderType::Market,
                    )?;
                }
            }
            Ok(())
        }
    }
    let days = (1..=24)
        .map(|i| day(&format!("2024-01-{i:02}")))
        .collect::<Vec<_>>();
    let mut securities = Vec::new();
    let mut bars = Vec::new();
    let mut sectors = Vec::new();
    let mut capital = Vec::new();
    let mut syms = Vec::new();
    for (i, cap) in [49, 50, 200, 500].into_iter().enumerate() {
        let code = format!("60000{i}.SH");
        let security_id = id(&code);
        let sec = SecurityInfo::stock(security_id, Board::Main, "stock", CALENDAR_START_DATE, None)
            .unwrap();
        syms.push(Symbol::from_str(&code));
        for (k, &date) in days.iter().enumerate() {
            let mut row = bar(&sec, date, "10", "10");
            row.volume = if k == 23 { 1000 } else { 1_000_000 };
            row.amount = Decimal::from(row.volume) * d("10");
            bars.push(row);
        }
        sectors.push(SecurityIndustry {
            security_id,
            in_date: days[0],
            out_date: None,
            sector: format!("S{i}"),
            industry: "I".into(),
            subindustry: "Sub".into(),
        });
        capital.push(ShareCapital {
            security_id,
            change_date: days[0],
            total_shares: 10_000_000_000,
            circulating_shares: i64::from(cap) * 10_000_000,
        });
        securities.push(sec);
    }
    let mut index_bars = Vec::new();
    for code in [INDEX, "000852.SH"] {
        let index = id(code);
        securities.push(SecurityInfo::index(index, "Index", CALENDAR_START_DATE, None).unwrap());
        for (k, &dt) in days.iter().enumerate() {
            let p = Decimal::from(k + 10);
            index_bars.push(IndexDailyBar::new(index, dt, p, p, p, p, p, 100, p).unwrap());
        }
    }
    let (_tmp, store) = fixture(&days, securities, bars, vec![]);
    store.publish_share_capital(&capital).unwrap();
    store.publish_security_industry(&sectors).unwrap();
    store.publish_index_tables(&index_bars, &[]).unwrap();
    let mut cfg = BacktestConfig::new(days[19], days[22]);
    cfg.holdings_attribution = true;
    cfg.initial_cash = d("10000");
    let absent_res = BacktestEngine::run(
        &store,
        cfg.clone(),
        &mut Equal(syms.clone()),
        &BTreeMap::new(),
    )
    .unwrap();
    let absent_attr = absent_res.holdings_attribution.unwrap();
    assert_eq!(absent_attr.ownership_coverage, Some(0.0));
    assert_eq!(absent_attr.ownership_weights, None);

    store
        .publish_security_ownership(&[
            qsuite_core::SecurityOwnership {
                security_id: id("600000.SH"),
                in_date: days[0],
                out_date: Some(days[21]),
                ownership_type: qsuite_core::OwnershipType::CentralSoe,
                controller_name: "国务院国资委".into(),
            },
            qsuite_core::SecurityOwnership {
                security_id: id("600000.SH"),
                in_date: days[21],
                out_date: None,
                ownership_type: qsuite_core::OwnershipType::LocalSoe,
                controller_name: "省国资委".into(),
            },
            qsuite_core::SecurityOwnership {
                security_id: id("600001.SH"),
                in_date: days[0],
                out_date: None,
                ownership_type: qsuite_core::OwnershipType::Private,
                controller_name: "张三".into(),
            },
            qsuite_core::SecurityOwnership {
                security_id: id("600002.SH"),
                in_date: days[0],
                out_date: None,
                ownership_type: qsuite_core::OwnershipType::Foreign,
                controller_name: "外资控股".into(),
            },
            // Leave 600003.SH uncovered to assert partial coverage (0.75).
        ])
        .unwrap();
    let r = BacktestEngine::run(&store, cfg, &mut Equal(syms), &BTreeMap::new()).unwrap();
    let a = r.holdings_attribution.unwrap();
    assert_eq!(a.invested_days, 4);
    assert_eq!(a.mean_circ_cap_yi, Some(d("199.75")));
    assert_eq!(a.cap_weights, Some([0.25; 4]));
    assert_eq!(a.mean_top3_sector_weight, Some(0.75));
    assert_eq!(a.mean_sector_count, Some(4.0));
    assert_eq!(a.ownership_coverage, Some(0.75));
    let own = a.ownership_weights.as_ref().unwrap();
    assert_eq!(own.len(), 6);
    assert_eq!(own["central_soe"], 0.125);
    assert_eq!(own["local_soe"], 0.125);
    assert_eq!(own["private"], 0.25);
    assert_eq!(own["foreign"], 0.25);
    assert_eq!(own["no_controller"], 0.0);
    assert_eq!(own["other"], 0.0);
    let own_sum: f64 = own.values().sum();
    assert!((own_sum - a.ownership_coverage.unwrap()).abs() < 1e-12);
    assert_eq!(a.mean_amount_20d_wan, Some(d("1000")));
    assert_eq!(a.p10_amount_20d_wan, Some(d("1000")));
    assert_eq!(a.capacity_wan, Some(d("1000")));
    for code in [INDEX, "000852.SH"] {
        assert_eq!(a.index_exposures[code].pairs, 4);
        assert!(a.index_exposures[code].beta.is_some());
    }
}
