use std::collections::BTreeMap;

use qsuite_core::{
    FutureContract, FutureContractId, FutureDailyBar, FutureDominant, FutureProduct, SecurityInfo,
    TradeDate,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    BarCloseContext, BarOpenContext, BaseContext, BeforeTradingContext,
    FutureProduct as SdkFutureProduct, Money, OrderRequest, OrderType, PositionSide, Side,
    Strategy, StrategyMeta, StrategyResult, Symbol, TradingContext,
};
use rust_decimal::Decimal;

use super::{STOCK, bar, d, day, fixture, id, stock};
use crate::{
    BacktestConfig, BacktestEngine, BacktestError, SettlementEvent, SubPortfolioConfig,
    SubPortfolioKind,
};

fn if_contract(code: &str, list: &str, delist: &str) -> FutureContract {
    let cid: FutureContractId = code.parse().unwrap();
    let delist_date = day(delist);
    FutureContract {
        contract_id: cid,
        product: cid.product(),
        underlying_index: cid.product().underlying_index(),
        name: format!("Test {code}"),
        multiplier: cid.product().default_multiplier(),
        tick_size: cid.product().default_tick_size(),
        list_date: day(list),
        delist_date,
        last_delivery_date: delist_date,
    }
}

fn fbar(
    code: &str,
    date: TradeDate,
    pre_settle: &str,
    open: &str,
    close: &str,
    settle: &str,
    (limit_down, limit_up): (&str, &str),
) -> FutureDailyBar {
    let (ps, op, cl, st, ld, lu) = (
        d(pre_settle),
        d(open),
        d(close),
        d(settle),
        d(limit_down),
        d(limit_up),
    );
    FutureDailyBar {
        contract_id: code.parse().unwrap(),
        trade_date: date,
        pre_close: ps,
        pre_settle: ps,
        open: op,
        high: op.max(cl).max(st),
        low: op.min(cl).min(st),
        close: cl,
        settle: st,
        volume: 1000,
        amount: st * d("300000"),
        open_interest: 5000,
        limit_up: lu,
        limit_down: ld,
    }
}

fn futures_store(
    dates: &[TradeDate],
    contracts: &[FutureContract],
    bars: &BTreeMap<i32, Vec<FutureDailyBar>>,
    dominant: &[FutureDominant],
) -> (tempfile::TempDir, DataStore, SecurityInfo) {
    let sec = stock();
    let stock_bars = dates
        .iter()
        .map(|&dt| {
            let mut b = bar(&sec, dt, "10.00", "10.00");
            b.volume = 10_000;
            b.amount = b.close * Decimal::from(10_000);
            b
        })
        .collect::<Vec<_>>();
    let (dir, store) = fixture(dates, vec![sec.clone()], stock_bars, Vec::new());
    store.publish_future_contract(contracts).unwrap();
    store.publish_future_daily_bar(bars).unwrap();
    store.publish_future_dominant(dominant).unwrap();
    (dir, store, sec)
}

#[test]
fn config_validation_rejects_invalid_subportfolios_and_future_rates() {
    let mut cfg = BacktestConfig::new(day("2024-01-02"), day("2024-01-05"));
    assert_eq!(cfg.effective_subportfolios().len(), 1);
    assert!(!cfg.has_futures_subportfolio());
    assert!(cfg.validate().is_ok());

    // Sum mismatch.
    cfg.initial_cash = d("1000000");
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::Stock,
        initial_cash: d("500000"),
    }];
    assert!(matches!(
        cfg.validate(),
        Err(BacktestError::InvalidConfig(_))
    ));

    // Negative subportfolio cash.
    cfg.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("1100000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("-100000"),
        },
    ];
    assert!(matches!(
        cfg.validate(),
        Err(BacktestError::InvalidConfig(_))
    ));

    // Too many subportfolios (> 8).
    cfg.initial_cash = d("9000");
    cfg.subportfolios = (0..9)
        .map(|_| SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("1000"),
        })
        .collect();
    assert!(matches!(
        cfg.validate(),
        Err(BacktestError::InvalidConfig(_))
    ));

    // maintenance > initial margin.
    let mut bad_margin = BacktestConfig::new(day("2024-01-02"), day("2024-01-05"));
    bad_margin.future_margin_rate = d("0.10");
    bad_margin.future_maintenance_margin_rate = d("0.12");
    assert!(matches!(
        bad_margin.validate(),
        Err(BacktestError::InvalidConfig(_))
    ));

    // Zero maintenance margin.
    bad_margin.future_maintenance_margin_rate = Decimal::ZERO;
    assert!(matches!(
        bad_margin.validate(),
        Err(BacktestError::InvalidConfig(_))
    ));
}

#[test]
fn futures_subportfolio_requires_futures_tables() {
    let dates = vec![day("2024-01-02"), day("2024-01-03")];
    let sec = stock();
    let (_dir, store) = fixture(
        &dates,
        vec![sec.clone()],
        vec![bar(&sec, dates[0], "10", "10")],
        Vec::new(),
    );

    struct Noop;
    impl Strategy for Noop {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "noop".into(),
                version: "1.0.0".into(),
                description: "noop".into(),
            }
        }
    }
    let mut cfg = BacktestConfig::new(dates[0], dates[1]);
    cfg.benchmark = None;
    cfg.initial_cash = d("1000000");
    cfg.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("700000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("300000"),
        },
    ];
    let err = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut Noop,
        &BTreeMap::new(),
        None,
    )
    .unwrap_err();
    assert!(err.to_string().contains("future_contract"));
}

#[test]
fn dual_subportfolio_mtm_close_priority_transfer_mismatch_and_dominant_mask() {
    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let d2 = day("2024-01-04");
    let dates = vec![d0, d1, d2];
    let contracts = vec![
        if_contract("IF2403.CCFX", "2023-07-24", "2024-03-15"),
        if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2403.CCFX",
                d0,
                "3500",
                "3500",
                "3520",
                "3510",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d0,
                "3480",
                "3480",
                "3490",
                "3485",
                ("3132", "3828"),
            ),
            fbar(
                "IF2403.CCFX",
                d1,
                "3510",
                "3510",
                "3490",
                "3480",
                ("3159", "3861"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3485",
                "3485",
                "3470",
                "3470",
                ("3136.6", "3833.4"),
            ),
            fbar(
                "IF2403.CCFX",
                d2,
                "3480",
                "3480",
                "3460",
                "3460",
                ("3132", "3828"),
            ),
            fbar(
                "IF2406.CCFX",
                d2,
                "3470",
                "3470",
                "3455",
                "3455",
                ("3123", "3817"),
            ),
        ],
    );
    // Switch dominant from IF2403 to IF2406 on d1: BeforeTrading on d1 must still see IF2403 (T-1)!
    let dominant = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d0,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d1,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d2,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _sec) = futures_store(&dates, &contracts, &bars, &dominant);

    #[derive(Default)]
    struct HedgeStrat {
        dom_d1_pre: Option<Symbol>,
        dom_d1_open: Option<Symbol>,
        dom_d1_close: Option<Symbol>,
        transfer_err: Option<String>,
        saw_pre_mask: bool,
    }
    impl Strategy for HedgeStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "hedge_test".into(),
                version: "1.0.0".into(),
                description: "dual subportfolio test".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let if2403 = Symbol::from_str("IF2403.CCFX");
            let stock_sym = Symbol::from_str(STOCK);
            match ctx.trade_day_index() {
                0 => {
                    assert!(ctx.future_bar(if2403).is_some());
                    assert_eq!(ctx.future_history(if2403, 5).len(), 0);
                    self.saw_pre_mask = true;
                    // Valid cash transfer: Stock(0) -> IndexFutures(1) 50,000
                    ctx.transfer_cash(0, 1, Money::cny_yuan(50_000))?;
                    self.transfer_err = ctx.transfer_cash(0, 1, Money::cny_yuan(50_000_000)).err();
                    // Buy 100 shares in Stock(0).
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::new(
                            stock_sym,
                            Side::Buy,
                            qsuite_strategy_sdk::Qty::shares(100),
                            OrderType::Market,
                        ),
                    )?;
                    // Open 1 Short IF2403 in IndexFutures(1).
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_open(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    // Mismatch: send future to Stock(0) and stock to IndexFutures(1) and out-of-range sub.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::new(
                            stock_sym,
                            Side::Buy,
                            qsuite_strategy_sdk::Qty::shares(100),
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        5,
                        &OrderRequest::future_open(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    // InsufficientMargin: try to open 100 lots.
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_open(
                            if2403,
                            PositionSide::Short,
                            100,
                            OrderType::Market,
                        ),
                    )?;
                }
                1 => {
                    self.dom_d1_pre = ctx.dominant_future(SdkFutureProduct::If);
                    // Open 1 more Short today (now 1 yesterday + 1 today) then close 1 (must close yesterday first -> 0.23 bps fee!).
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_open(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_close(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                2 => {
                    // Close remaining 1 lot.
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_close(
                            if2403,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    // Over-close rejected with InsufficientSellableQty.
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_close(
                            if2403,
                            PositionSide::Short,
                            5,
                            OrderType::Market,
                        ),
                    )?;
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let acc = ctx.account();
            let sub_sum: i64 = ctx
                .subportfolios()
                .iter()
                .map(|s| s.total_equity.raw())
                .sum();
            assert_eq!(acc.total_equity.raw(), sub_sum);
            if ctx.trade_day_index() == 1 {
                self.dom_d1_open = ctx.dominant_future(SdkFutureProduct::If);
            }
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            let acc = ctx.account();
            let sub_sum: i64 = ctx
                .subportfolios()
                .iter()
                .map(|s| s.total_equity.raw())
                .sum();
            assert_eq!(acc.total_equity.raw(), sub_sum);
            if ctx.trade_day_index() == 1 {
                self.dom_d1_close = ctx.dominant_future(SdkFutureProduct::If);
                assert_eq!(ctx.future_positions(1).len(), 1);
                assert_eq!(
                    ctx.future_positions(1)[0].total_qty,
                    qsuite_strategy_sdk::Qty::shares(1)
                );
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d2);
    cfg.benchmark = None;
    cfg.initial_cash = d("1000000");
    cfg.slippage_bps = Decimal::ZERO;
    cfg.slippage_ticks = 0;
    cfg.future_slippage_ticks = 0;
    cfg.future_margin_rate = d("0.12");
    cfg.future_maintenance_margin_rate = d("0.08");
    cfg.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("700000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("300000"),
        },
    ];
    let market = crate::MarketView::load(&store, d0, d2, 0).unwrap();
    let mut strat = HedgeStrat::default();
    let mut pos_csv = Vec::new();
    let res = BacktestEngine::run_with_outputs::<_, Vec<u8>>(
        market,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        (None, Some(&mut pos_csv)),
        None,
        None,
    )
    .unwrap();

    // Anti-look-ahead dominant future: T-1 on BeforeTrading & OnBarOpen, T on OnBarClose.
    assert!(strat.saw_pre_mask);
    assert_eq!(strat.dom_d1_pre, Some(Symbol::from_str("IF2403.CCFX")));
    assert_eq!(strat.dom_d1_open, Some(Symbol::from_str("IF2403.CCFX")));
    assert_eq!(strat.dom_d1_close, Some(Symbol::from_str("IF2406.CCFX")));
    assert!(strat.transfer_err.is_some());

    // Exact equity conservation every day: cash + margin_used + market_value == total_equity.
    for row in &res.equity_curve {
        assert_eq!(
            row.cash + row.margin_used + row.market_value,
            row.total_equity
        );
        assert_eq!(row.unrealized_pnl, Decimal::ZERO);
    }
    assert!(res.equity_curve[0].margin_used > Decimal::ZERO);
    // Positions archive writer included both Stock and Short IF2403 (-1).
    let csv = String::from_utf8(pos_csv).unwrap();
    assert!(csv.contains("IF2403.CCFX,-1,"));
    assert!(csv.contains("600000.SH,100,"));

    // Verify rejections counted accurately.
    assert_eq!(res.metrics.reject_stats.subportfolio_mismatch, 3);
    assert_eq!(res.metrics.reject_stats.insufficient_margin, 1);
    assert_eq!(res.metrics.reject_stats.insufficient_sellable_qty, 1);
    assert!(
        res.settlement_events
            .iter()
            .any(|e| matches!(e, SettlementEvent::CashTransfer(_)))
    );

    // Verify day 1 close used close_yesterday rate (0.000023), NOT close_today (0.00023):
    // 1 lot IF @ 3510 * 300 = 1,053,000 -> cy commission = 24.2190 (vs 242.1900 for ct).
    let d1_close = res
        .fills
        .iter()
        .find(|f| {
            f.trade_date == d1 && f.symbol == Symbol::from_str("IF2403.CCFX") && f.side == Side::Buy
        })
        .unwrap();
    assert_eq!(d1_close.commission, d("24.2190"));

    // Utilization reflects both stock market_value and futures margin_used across the 3 days
    // (~0.127 on day 0, ~0.125 on day 1, ~0.001 on day 2 after closing -> avg ~0.084).
    let util = res.metrics.utilization.unwrap();
    assert!(util > 0.08 && util < 0.09, "unexpected utilization {util}");

    // Final position is closed on day 2; margin_used back to zero.
    assert_eq!(res.equity_curve[2].margin_used, Decimal::ZERO);
    // Short 1 lot on d0 @ 3500 -> settle 3510 (-3000), d1 settle 3480 (+9000), close d2 @ 3480 (0).
    // Check total realized PnL is positive (~6000 minus tiny commissions).
    assert!(res.metrics.final_equity > d("1005000"));
    let _ = id(STOCK);
}

#[test]
fn expiry_delivery_and_force_close_events_fire_correctly() {
    let d0 = day("2024-03-14");
    let d1 = day("2024-03-15");
    let dates = vec![d0, d1];
    let contracts = vec![if_contract("IF2403.CCFX", "2023-07-24", "2024-03-15")];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2403.CCFX",
                d0,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "IF2403.CCFX",
                d1,
                "3500",
                "3500",
                "3450",
                "3450",
                ("3150", "3850"),
            ),
        ],
    );
    let dominant = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d0,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d1,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _sec) = futures_store(&dates, &contracts, &bars, &dominant);

    struct HoldToExpiry;
    impl Strategy for HoldToExpiry {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "expiry".into(),
                version: "1.0.0".into(),
                description: "expiry delivery".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("IF2403.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("200000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("200000"),
    }];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut HoldToExpiry,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let deliveries: Vec<_> = res
        .settlement_events
        .iter()
        .filter_map(|e| match e {
            SettlementEvent::FutureDelivery(ev) => Some(ev),
            _ => None,
        })
        .collect();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].settle_price, d("3450"));
    assert_eq!(res.equity_curve[1].margin_used, Decimal::ZERO);
    // Long 1 lot 3500 -> 3450 = -15,000 minus open & delivery commissions.
    assert!(res.metrics.final_equity < d("185000") && res.metrics.final_equity > d("184900"));

    // Force-close test: huge adverse move breaches 8% maintenance margin on a 150k account.
    let f0 = day("2024-04-01");
    let f1 = day("2024-04-02");
    let fdates = vec![f0, f1];
    let fcontracts = vec![if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21")];
    let mut fbars = BTreeMap::new();
    fbars.insert(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                f0,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            // Drop 300 points * 300 = -90,000 on 150,000 equity -> 60,000 < 8% * 960,000 (76,800)!
            fbar(
                "IF2406.CCFX",
                f1,
                "3500",
                "3400",
                "3200",
                "3200",
                ("3150", "3850"),
            ),
        ],
    );
    let fdom = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: f0,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: f1,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
    ];
    let (_fdir, fstore, _) = futures_store(&fdates, &fcontracts, &fbars, &fdom);
    struct ForceLong;
    impl Strategy for ForceLong {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "fc".into(),
                version: "1.0.0".into(),
                description: "force close".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("IF2406.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }
    let mut fcfg = BacktestConfig::new(f0, f1);
    fcfg.benchmark = None;
    fcfg.initial_cash = d("150000");
    fcfg.future_slippage_ticks = 1;
    fcfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("150000"),
    }];
    let fres = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &fstore,
        fcfg,
        &mut ForceLong,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let fcs: Vec<_> = fres
        .settlement_events
        .iter()
        .filter_map(|e| match e {
            SettlementEvent::FutureForceClose(ev) => Some(ev),
            _ => None,
        })
        .collect();
    assert_eq!(fcs.len(), 1);
    assert_eq!(fcs[0].close_price, d("3199.8"));
    assert_eq!(fres.equity_curve[1].margin_used, Decimal::ZERO);
    assert!(
        fres.logs
            .iter()
            .any(|l| l.message.contains("future force close"))
    );
}

#[test]
fn futures_edge_cases_limits_close_today_yesterday_and_market_views() {
    let d0 = day("2024-05-06");
    let d1 = day("2024-05-07");
    let dates = vec![d0, d1];
    let contracts = vec![if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21")];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3500",
                "3520",
                "3510",
                ("3150", "3850"),
            ),
            // Limit-up locked bar on d1 (low >= limit_up).
            FutureDailyBar {
                contract_id: "IF2406.CCFX".parse().unwrap(),
                trade_date: d1,
                pre_close: d("3520"),
                pre_settle: d("3510"),
                open: d("3861"),
                high: d("3861"),
                low: d("3861"),
                close: d("3861"),
                settle: d("3861"),
                volume: 500,
                amount: d("579150000"),
                open_interest: 4000,
                limit_up: d("3861"),
                limit_down: d("3159"),
            },
        ],
    );
    let dominant = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d0,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d1,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &dominant);

    struct EdgeStrat;
    impl Strategy for EdgeStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "edge".into(),
                version: "1.0.0".into(),
                description: "edge cases".into(),
            }
        }
        fn init(
            &mut self,
            ctx: &mut qsuite_strategy_sdk::InitContext<'_>,
            _: Self::Params,
        ) -> StrategyResult<()> {
            assert_eq!(ctx.subportfolios().len(), 1);
            assert!(ctx.future_info(Symbol::from_str("IF2406.CCFX")).is_some());
            assert_eq!(
                ctx.dominant_future(SdkFutureProduct::If),
                Some(Symbol::from_str("IF2406.CCFX"))
            );
            assert!(ctx.dominant_future(SdkFutureProduct::Im).is_none());
            Ok(())
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            match ctx.trade_day_index() {
                0 => {
                    // Open 2 long, close 1 today explicitly (10x fee), reject Auto/mismatched side/out-of-limit.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(sym, PositionSide::Long, 2, OrderType::Market),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close_today(
                            sym,
                            PositionSide::Long,
                            1,
                            OrderType::Limit {
                                price: qsuite_strategy_sdk::Price::cny_raw(3490 * 10_000),
                            },
                        ),
                    )?;
                    // Intraday limit buy that never fills (open 3500 > 3400, low 3500 > 3400).
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            sym,
                            PositionSide::Long,
                            1,
                            OrderType::Limit {
                                price: qsuite_strategy_sdk::Price::cny_raw(3400 * 10_000),
                            },
                        ),
                    )?;
                    // Out-of-limit price.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            sym,
                            PositionSide::Long,
                            1,
                            OrderType::Limit {
                                price: qsuite_strategy_sdk::Price::cny_raw(4500 * 10_000),
                            },
                        ),
                    )?;
                    // Auto effect rejected as SubPortfolioMismatch.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::new(
                            sym,
                            Side::Buy,
                            qsuite_strategy_sdk::Qty::shares(1),
                            OrderType::Market,
                        ),
                    )?;
                    // Wrong side for Long Open (Sell instead of Buy).
                    let mut wrong =
                        OrderRequest::future_open(sym, PositionSide::Long, 1, OrderType::Market);
                    wrong.side = Side::Sell;
                    ctx.submit_order_in(0, &wrong)?;
                }
                1 => {
                    // Limit-up locked buy rejected.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(sym, PositionSide::Long, 1, OrderType::Market),
                    )?;
                    // Close yesterday succeeds.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close_yesterday(
                            sym,
                            PositionSide::Long,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    assert_eq!(ctx.future_history(sym, 5).len(), 1);
                    assert_eq!(ctx.future_history(sym, 0).len(), 0);
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            let b = ctx.future_bar(sym).unwrap();
            assert!(b.open_opt().is_some());
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            let b = ctx.future_bar(sym).unwrap();
            assert!(b.settle_opt().is_some());
            assert!(!ctx.future_history(sym, 5).is_empty());
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("500000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("500000"),
    }];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut EdgeStrat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    assert_eq!(res.metrics.reject_stats.price_out_of_limit, 1);
    assert_eq!(res.metrics.reject_stats.subportfolio_mismatch, 2);
    assert_eq!(res.metrics.reject_stats.limit_up_blocked, 1);

    // Direct FutureAccount unit checks for split_close_qty & insufficient margin open fill.
    let mut fa = crate::FutureAccount::new(d("100000")).unwrap();
    assert!(crate::FutureAccount::new(d("-1")).is_err());
    let sym = Symbol::from_str("IF2406.CCFX");
    assert_eq!(
        fa.closeable_qty(
            sym,
            PositionSide::Long,
            qsuite_strategy_sdk::PositionEffect::Open
        ),
        0
    );
    assert!(
        fa.apply_open_fill(crate::futures_account::FutureOpenFill {
            symbol: sym,
            contract: &contracts[0],
            side: PositionSide::Long,
            qty: 1,
            price: d("3500"),
            margin: d("126000"),
            commission: d("24"),
            slippage_cost: Decimal::ZERO,
            pre_settle: d("3500"),
        })
        .is_err()
    );
    fa.apply_open_fill(crate::futures_account::FutureOpenFill {
        symbol: sym,
        contract: &contracts[0],
        side: PositionSide::Long,
        qty: 2,
        price: d("3500"),
        margin: d("50000"),
        commission: d("10"),
        slippage_cost: Decimal::ZERO,
        pre_settle: d("3500"),
    })
    .unwrap();
    assert_eq!(
        fa.split_close_qty(
            sym,
            PositionSide::Long,
            qsuite_strategy_sdk::PositionEffect::Open,
            1
        ),
        None
    );
    assert_eq!(
        fa.split_close_qty(
            sym,
            PositionSide::Long,
            qsuite_strategy_sdk::PositionEffect::CloseYesterday,
            1
        ),
        None
    );
    assert_eq!(
        fa.split_close_qty(
            sym,
            PositionSide::Long,
            qsuite_strategy_sdk::PositionEffect::CloseToday,
            1
        ),
        Some((0, 1))
    );
    assert_eq!(
        fa.subportfolio_view(0).long_notional.raw(),
        2 * 3500 * 300 * 10_000
    );
    assert_eq!(fa.position_views(0).len(), 1);
}

#[test]
fn expiry_delivery_falls_back_to_pre_settle_when_delist_bar_missing() {
    let d0 = day("2019-01-17");
    let d1 = day("2019-01-18");
    let d2 = day("2019-01-21");
    let dates = vec![d0, d1, d2];
    let contracts = vec![
        if_contract("IC1901.CCFX", "2018-11-19", "2019-01-18"),
        if_contract("IC1902.CCFX", "2018-12-24", "2019-02-15"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2019,
        vec![
            fbar(
                "IC1901.CCFX",
                d0,
                "4300",
                "4314.4",
                "4307.4",
                "4314.4",
                ("3870", "4730"),
            ),
            // Intentionally omit IC1901.CCFX bar on delist_date (d1).
            fbar(
                "IC1902.CCFX",
                d0,
                "4300",
                "4300",
                "4300",
                "4300",
                ("3870", "4730"),
            ),
            fbar(
                "IC1902.CCFX",
                d1,
                "4300",
                "4300",
                "4320",
                "4320",
                ("3870", "4730"),
            ),
            fbar(
                "IC1902.CCFX",
                d2,
                "4320",
                "4320",
                "4310",
                "4310",
                ("3888", "4752"),
            ),
        ],
    );
    let dominant = vec![
        FutureDominant {
            product: FutureProduct::Ic,
            trade_date: d0,
            dominant_contract_id: "IC1901.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Ic,
            trade_date: d1,
            dominant_contract_id: "IC1902.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Ic,
            trade_date: d2,
            dominant_contract_id: "IC1902.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &dominant);

    struct MissingDelistBarStrat;
    impl Strategy for MissingDelistBarStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "missing_delist_bar".into(),
                version: "1.0.0".into(),
                description: "fallback expiry delivery".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            match ctx.trade_day_index() {
                0 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            Symbol::from_str("IC1901.CCFX"),
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                2 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            Symbol::from_str("IC1902.CCFX"),
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                _ => {}
            }
            Ok(())
        }
    }

    // 150,000 allows 1 lot IC (~103,545.6 margin) but NOT 2 lots, proving zombie margin was freed.
    let mut cfg = BacktestConfig::new(d0, d2);
    cfg.benchmark = None;
    cfg.initial_cash = d("150000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("150000"),
    }];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg.clone(),
        &mut MissingDelistBarStrat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    let deliveries: Vec<_> = res
        .settlement_events
        .iter()
        .filter_map(|e| match e {
            SettlementEvent::FutureDelivery(ev) => Some(ev),
            _ => None,
        })
        .collect();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].date, d1);
    assert_eq!(deliveries[0].symbol, Symbol::from_str("IC1901.CCFX"));
    assert_eq!(deliveries[0].settle_price, d("4314.4"));
    assert!(deliveries[0].missing_bar);

    assert!(res.logs.iter().any(|l| {
        l.level == qsuite_strategy_sdk::LogLevel::Warn
            && l.message.contains("IC1901.CCFX")
            && l.message.contains("4314.4")
    }));

    assert_eq!(res.equity_curve[1].margin_used, Decimal::ZERO);
    assert_eq!(res.equity_curve[1].position_count, 0);
    for row in &res.equity_curve {
        assert_eq!(
            row.cash + row.margin_used + row.market_value,
            row.total_equity
        );
    }

    assert_eq!(res.metrics.reject_stats.insufficient_margin, 0);
    assert_eq!(res.metrics.reject_stats.not_listed_or_delisted, 0);
    assert!(res.equity_curve[2].margin_used > Decimal::ZERO);
    assert_eq!(res.equity_curve[2].position_count, 1);

    // Direct FutureAccount test: fallback to last_price when pre_settle == 0 and delist bar missing.
    let mut market = crate::MarketView::load(&store, d0, d2, 0).unwrap();
    market
        .set_day_phase(d1, qsuite_strategy_sdk::TradingPhase::OnBarClose)
        .unwrap();
    let mut fa = crate::FutureAccount::new(d("150000")).unwrap();
    let ic1901 = Symbol::from_str("IC1901.CCFX");
    fa.apply_open_fill(crate::futures_account::FutureOpenFill {
        symbol: ic1901,
        contract: &contracts[0],
        side: PositionSide::Short,
        qty: 1,
        price: d("4300"),
        margin: d("103200"),
        commission: d("19.78"),
        slippage_cost: Decimal::ZERO,
        pre_settle: Decimal::ZERO,
    })
    .unwrap();
    let (events, closed) = fa.settle_eod(0, &market, &cfg, d1).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(events.len(), 1);
    match &events[0] {
        SettlementEvent::FutureDelivery(ev) => {
            assert_eq!(ev.settle_price, d("4300"));
            assert!(ev.missing_bar);
        }
        other => panic!("expected FutureDelivery, got {other:?}"),
    }
    assert_eq!(fa.margin_used, Decimal::ZERO);
    assert!(fa.positions.is_empty());
}

#[test]
fn dominant_future_switches_to_next_contract_on_delist_date_open() {
    let d0 = day("2024-03-14");
    let d1 = day("2024-03-15");
    let dates = vec![d0, d1];
    let contracts = vec![
        if_contract("IF2403.CCFX", "2023-07-24", "2024-03-15"),
        if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2403.CCFX",
                d0,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d0,
                "3480",
                "3480",
                "3480",
                "3480",
                ("3132", "3828"),
            ),
            fbar(
                "IF2403.CCFX",
                d1,
                "3500",
                "3500",
                "3510",
                "3510",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3480",
                "3480",
                "3490",
                "3490",
                ("3132", "3828"),
            ),
        ],
    );
    let dominant = vec![
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d0,
            dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::If,
            trade_date: d1,
            dominant_contract_id: "IF2406.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &dominant);

    #[derive(Default)]
    struct RollStrat {
        dom_d0_pre: Option<Symbol>,
        dom_d0_open: Option<Symbol>,
        dom_d1_pre: Option<Symbol>,
        dom_d1_open: Option<Symbol>,
    }
    impl Strategy for RollStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "roll_on_delist".into(),
                version: "1.0.0".into(),
                description: "dominant rollover on delist date".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let dom = ctx.dominant_future(SdkFutureProduct::If);
            match ctx.trade_day_index() {
                0 => {
                    self.dom_d0_pre = dom;
                    if let Some(sym) = dom {
                        ctx.submit_order_in(
                            0,
                            &OrderRequest::future_open(
                                sym,
                                PositionSide::Short,
                                1,
                                OrderType::Market,
                            ),
                        )?;
                    }
                }
                1 => {
                    self.dom_d1_pre = dom;
                    // Roll at open from expiring IF2403 to new dominant IF2406.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            Symbol::from_str("IF2403.CCFX"),
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    if let Some(sym) = dom {
                        ctx.submit_order_in(
                            0,
                            &OrderRequest::future_open(
                                sym,
                                PositionSide::Short,
                                1,
                                OrderType::Market,
                            ),
                        )?;
                    }
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            match ctx.trade_day_index() {
                0 => self.dom_d0_open = ctx.dominant_future(SdkFutureProduct::If),
                1 => self.dom_d1_open = ctx.dominant_future(SdkFutureProduct::If),
                _ => {}
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("500000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("500000"),
    }];
    let mut strat = RollStrat::default();
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    assert_eq!(strat.dom_d0_pre, Some(Symbol::from_str("IF2403.CCFX")));
    assert_eq!(strat.dom_d0_open, Some(Symbol::from_str("IF2403.CCFX")));
    assert_eq!(strat.dom_d1_pre, Some(Symbol::from_str("IF2406.CCFX")));
    assert_eq!(strat.dom_d1_open, Some(Symbol::from_str("IF2406.CCFX")));
    assert!(
        !res.settlement_events
            .iter()
            .any(|e| matches!(e, SettlementEvent::FutureDelivery(_)))
    );
    assert_eq!(res.equity_curve[1].position_count, 1);
}

#[test]
fn dual_subportfolio_stock_plus_futures_computes_capacity_wan_and_routes_rebalance() {
    let first = day("2024-01-02").days_since_epoch();
    let dates: Vec<_> = (0..22)
        .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
        .collect();
    let contracts = vec![if_contract("IF2403.CCFX", "2023-07-24", "2024-03-15")];
    let mut fbars = BTreeMap::new();
    for (idx, &dt) in dates.iter().enumerate() {
        let px = 3500 + idx as i64;
        let ps = (px - 1).to_string();
        let cur = px.to_string();
        fbars.entry(dt.year()).or_insert_with(Vec::new).push(fbar(
            "IF2403.CCFX",
            dt,
            &ps,
            &cur,
            &cur,
            &cur,
            ("3000", "4000"),
        ));
    }
    let dominant = vec![FutureDominant {
        product: FutureProduct::If,
        trade_date: dates[0],
        dominant_contract_id: "IF2403.CCFX".parse().unwrap(),
    }];
    let (_dir, store, sec) = futures_store(&dates, &contracts, &fbars, &dominant);
    let stock_sym = Symbol::from_str(&sec.security_id.to_string());

    struct HedgeStrat {
        stock_sym: Symbol,
        rebalance_budget: Option<Money>,
    }
    impl Strategy for HedgeStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "stock-fut-attrib".into(),
                version: "1.0.0".into(),
                description: "stock rebalance with IF hedge".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 20 {
                let exec =
                    qsuite_strategy_sdk::ThreePassExecutor::new().with_max_total_weight_bps(9_000);
                let rep = exec.execute(ctx, &BTreeMap::from([(self.stock_sym, 9_000)]))?;
                self.rebalance_budget = Some(rep.buy_budget);
                ctx.submit_order_in(
                    1,
                    &OrderRequest::future_open(
                        Symbol::from_str("IF2403.CCFX"),
                        PositionSide::Short,
                        1,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(dates[0], *dates.last().unwrap());
    cfg.benchmark = None;
    cfg.holdings_attribution = true;
    cfg.initial_cash = d("1000000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("400000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("600000"),
        },
    ];
    let mut strat = HedgeStrat {
        stock_sym,
        rebalance_budget: None,
    };
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    // #183: ThreePassExecutor used Stock subportfolio's 400k cash, not the combined 1M.
    assert_eq!(strat.rebalance_budget, Some(Money::cny_yuan(400_000)));
    // #184: Futures fills are excluded from stock turnover capacity calculation.
    let attr = res.holdings_attribution.expect("holdings_attribution");
    assert!(attr.capacity_wan.is_some());
}

#[test]
fn treasury_bond_futures_mtm_dominant_and_null_underlying_index() {
    let d0 = day("2024-05-06");
    let d1 = day("2024-05-07");
    let dates = [d0, d1];
    let contracts = [
        if_contract("TS2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("TF2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("T2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("TL2406.CCFX", "2023-09-11", "2024-06-14"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "TS2406.CCFX",
                d0,
                "101.8000",
                "101.8100",
                "101.8200",
                "101.8160",
                ("101.2920", "102.3080"),
            ),
            fbar(
                "T2406.CCFX",
                d0,
                "104.0000",
                "104.0000",
                "104.0800",
                "104.0550",
                ("101.9200", "106.0800"),
            ),
            fbar(
                "TS2406.CCFX",
                d1,
                "101.8160",
                "101.8200",
                "101.8400",
                "101.8360",
                ("101.3080", "102.3240"),
            ),
            fbar(
                "T2406.CCFX",
                d1,
                "104.0550",
                "104.0600",
                "104.1200",
                "104.1050",
                ("101.9750", "106.1350"),
            ),
        ],
    );
    let dominant = [
        FutureDominant {
            product: FutureProduct::Ts,
            trade_date: d0,
            dominant_contract_id: "TS2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::Ts,
            trade_date: d1,
            dominant_contract_id: "TS2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::T,
            trade_date: d0,
            dominant_contract_id: "T2406.CCFX".parse().unwrap(),
        },
        FutureDominant {
            product: FutureProduct::T,
            trade_date: d1,
            dominant_contract_id: "T2406.CCFX".parse().unwrap(),
        },
    ];
    let (_dir, store, _sec) = futures_store(&dates, &contracts, &bars, &dominant);

    struct TreasuryStrat {
        saw_null_underlying: bool,
    }
    impl Strategy for TreasuryStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "treasury_mtm".into(),
                version: "1.0.0".into(),
                description: "10Y + 2Y treasury bond futures MTM".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                let dom_t = ctx.dominant_future(SdkFutureProduct::T).unwrap();
                let dom_ts = ctx.dominant_future(SdkFutureProduct::Ts).unwrap();
                assert!(ctx.dominant_future(SdkFutureProduct::Tf).is_none());
                assert!(ctx.dominant_future(SdkFutureProduct::Tl).is_none());
                assert_eq!(dom_t, Symbol::from_str("T2406.CCFX"));
                assert_eq!(dom_ts, Symbol::from_str("TS2406.CCFX"));
                let info_t = ctx.future_info(dom_t).unwrap();
                let info_ts = ctx.future_info(dom_ts).unwrap();
                let info_tf = ctx.future_info(Symbol::from_str("TF2406.CCFX")).unwrap();
                let info_tl = ctx.future_info(Symbol::from_str("TL2406.CCFX")).unwrap();
                assert_eq!(info_tf.product, SdkFutureProduct::Tf);
                assert_eq!(info_tl.product, SdkFutureProduct::Tl);
                assert_eq!(info_t.multiplier, 10_000);
                assert_eq!(info_ts.multiplier, 20_000);
                assert!(info_t.underlying_index.is_none());
                assert_eq!(info_t.underlying_index_opt(), None);
                assert_eq!(info_ts.underlying_index_opt(), None);
                assert_eq!(info_tf.underlying_index_opt(), None);
                assert_eq!(info_tl.underlying_index_opt(), None);
                self.saw_null_underlying = true;
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(dom_t, PositionSide::Long, 1, OrderType::Market),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("500000");
    cfg.future_margin_rate = d("0.12"); // Legacy scalar applies ONLY to equity index futures.
    cfg.future_maintenance_margin_rate = d("0.08");
    cfg.future_open_commission_rate = d("0.000023");
    cfg.future_close_yesterday_commission_rate = d("0.000023");
    cfg.future_close_today_commission_rate = d("0.00023");
    cfg.future_slippage_ticks = 1; // +0.005 on 104.0000 -> fill at 104.0050
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::CFFEX_FUTURES,
        initial_cash: d("500000"),
    }];
    let mut strat = TreasuryStrat {
        saw_null_underlying: false,
    };
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    assert!(strat.saw_null_underlying);
    // Open T at 104.0050 with default treasury fee 3.0000 CNY/lot and default 3.5% margin;
    // D0 EOD settle = 104.0550 (+0.0500 * 10,000 = +500 CNY -> 500,497 CNY);
    // D1 EOD settle = 104.1050 (+0.0500 * 10,000 = +500 CNY -> 500,997 CNY).
    assert_eq!(res.fills[0].commission, d("3.0000"));
    assert_eq!(res.equity_curve[0].margin_used, d("36419.2500"));
    assert_eq!(res.equity_curve[0].total_equity, d("500497.0000"));
    assert_eq!(res.equity_curve[1].margin_used, d("36436.7500"));
    assert_eq!(res.equity_curve[1].total_equity, d("500997.0000"));
}

#[test]
fn unified_cffex_subportfolio_mixed_margins_per_lot_fees_and_isolation() {
    let d0 = day("2024-05-06");
    let d1 = day("2024-05-07");
    let d2 = day("2024-05-08");
    let dates = [d0, d1, d2];
    let contracts = [
        if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21"),
        if_contract("TS2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("TF2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("T2406.CCFX", "2023-09-11", "2024-06-14"),
        if_contract("TL2406.CCFX", "2023-09-11", "2024-06-14"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "TS2406.CCFX",
                d0,
                "100",
                "100",
                "100",
                "100",
                ("99.5", "100.5"),
            ),
            fbar(
                "TF2406.CCFX",
                d0,
                "100",
                "100",
                "100",
                "100",
                ("98.8", "101.2"),
            ),
            fbar(
                "T2406.CCFX",
                d0,
                "100",
                "100",
                "100",
                "100",
                ("98.0", "102.0"),
            ),
            fbar(
                "TL2406.CCFX",
                d0,
                "100",
                "100",
                "100",
                "100",
                ("96.5", "103.5"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "TS2406.CCFX",
                d1,
                "100",
                "100",
                "100.1",
                "100",
                ("99.5", "100.5"),
            ),
            fbar(
                "TF2406.CCFX",
                d1,
                "100",
                "100",
                "100",
                "100",
                ("98.8", "101.2"),
            ),
            fbar(
                "T2406.CCFX",
                d1,
                "100",
                "100",
                "100.1",
                "100",
                ("98.0", "102.0"),
            ),
            fbar(
                "TL2406.CCFX",
                d1,
                "100",
                "100",
                "100",
                "100",
                ("96.5", "103.5"),
            ),
            fbar(
                "IF2406.CCFX",
                d2,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "TS2406.CCFX",
                d2,
                "100",
                "100",
                "100",
                "100",
                ("99.5", "100.5"),
            ),
            fbar(
                "TF2406.CCFX",
                d2,
                "100",
                "100",
                "100",
                "100",
                ("98.8", "101.2"),
            ),
            fbar(
                "T2406.CCFX",
                d2,
                "100",
                "100",
                "100",
                "100",
                ("98.0", "102.0"),
            ),
            fbar(
                "TL2406.CCFX",
                d2,
                "100",
                "100",
                "100",
                "100",
                ("96.5", "103.5"),
            ),
        ],
    );
    let (_dir, store, _sec) = futures_store(&dates, &contracts, &bars, &[]);

    struct MixedStrat;
    impl Strategy for MixedStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "mixed_cffex".into(),
                version: "1.0.0".into(),
                description: "unified equity index + treasury subportfolio".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            match ctx.trade_day_index() {
                0 => {
                    for sym in [
                        "IF2406.CCFX",
                        "TS2406.CCFX",
                        "TF2406.CCFX",
                        "T2406.CCFX",
                        "TL2406.CCFX",
                    ] {
                        ctx.submit_order_in(
                            0,
                            &OrderRequest::future_open(
                                Symbol::from_str(sym),
                                PositionSide::Long,
                                1,
                                OrderType::Market,
                            ),
                        )?;
                    }
                }
                1 => {
                    // Use intraday touch limit (100.1000 > open 100.0000) so closes execute in Batch 2
                    // AFTER Batch 1 opens fill.
                    let touch_close = OrderType::Limit {
                        price: qsuite_strategy_sdk::Price::cny_raw(1_001_000),
                    };
                    // Open 1 more T today, then close 1 with CloseToday (0 fee).
                    let t_sym = Symbol::from_str("T2406.CCFX");
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(t_sym, PositionSide::Long, 1, OrderType::Market),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close_today(
                            t_sym,
                            PositionSide::Long,
                            1,
                            touch_close,
                        ),
                    )?;
                    // Open 1 TS today (now 1 yesterday + 1 today), then FIFO Close 2 lots -> 1*3 + 1*0 = 3 CNY.
                    let ts_sym = Symbol::from_str("TS2406.CCFX");
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            ts_sym,
                            PositionSide::Long,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(ts_sym, PositionSide::Long, 2, touch_close),
                    )?;
                    // Close yesterday TF -> 3 CNY.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close_yesterday(
                            Symbol::from_str("TF2406.CCFX"),
                            PositionSide::Long,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                _ => {}
            }
            Ok(())
        }
    }

    // Override legacy scalar future_margin_rate to 0.20: must affect ONLY IF, never TS/TF/T/TL.
    let mut cfg = BacktestConfig::new(d0, d2);
    cfg.benchmark = None;
    cfg.initial_cash = d("1000000");
    cfg.future_margin_rate = d("0.20");
    cfg.future_maintenance_margin_rate = d("0.15");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::CFFEX_FUTURES,
        initial_cash: d("1000000"),
    }];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut MixedStrat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    // Day 0 margin:
    // IF: 3500 * 300 * 0.20 = 210,000
    // TS: 100 * 20,000 * 0.010 = 20,000
    // TF: 100 * 10,000 * 0.020 = 20,000
    // T : 100 * 10,000 * 0.035 = 35,000
    // TL: 100 * 10,000 * 0.045 = 45,000
    // Sum = 330,000
    assert_eq!(res.equity_curve[0].margin_used, d("330000.0000"));
    assert_eq!(res.equity_curve[0].position_count, 5);

    // Day 0 commissions: IF 1,050,000 * 0.000023 = 24.15 + 4 * 3 = 36.15.
    let d0_comm: Decimal = res
        .fills
        .iter()
        .filter(|f| f.trade_date == d0)
        .map(|f| f.commission)
        .sum();
    assert_eq!(d0_comm, d("36.1500"));

    // Day 1 fills: open T (3), close_today T (0), open TS (3), close TS 2 lots FIFO (3 + 0 = 3),
    // close_yesterday TF (3) -> total 12.0000.
    let d1_fills: Vec<_> = res.fills.iter().filter(|f| f.trade_date == d1).collect();
    let d1_t_close = d1_fills
        .iter()
        .find(|f| f.symbol == Symbol::from_str("T2406.CCFX") && f.side == Side::Sell)
        .unwrap();
    assert_eq!(d1_t_close.commission, d("0.0000"));
    let d1_ts_close = d1_fills
        .iter()
        .find(|f| f.symbol == Symbol::from_str("TS2406.CCFX") && f.side == Side::Sell)
        .unwrap();
    assert_eq!(d1_ts_close.commission, d("3.0000"));
    let d1_tf_close = d1_fills
        .iter()
        .find(|f| f.symbol == Symbol::from_str("TF2406.CCFX") && f.side == Side::Sell)
        .unwrap();
    assert_eq!(d1_tf_close.commission, d("3.0000"));

    // Equity conservation across all days.
    for row in &res.equity_curve {
        assert_eq!(
            row.cash + row.margin_used + row.market_value,
            row.total_equity
        );
    }
    assert_eq!(res.metrics.final_equity, d("1004951.8500"));
}

#[test]
fn mixed_force_close_prioritizes_higher_margin_used_and_treasury_expiry_fee() {
    // TS notional = 2,000,000 (maint 0.5% = 10,000, init 1.0% = 20,000)
    // IF notional = 1,050,000 (maint 8.0% = 84,000, init 12.0% = 126,000)
    // Unified maint = 94,000. When IF drops 200 pts (-60,000) on 150,000 account -> equity 90,000 < 94,000.
    // IF has LOWER notional than TS, but HIGHER margin_used -> IF MUST be liquidated first, TS stays open!
    let d0 = day("2024-06-13");
    let d1 = day("2024-06-14");
    let dates = [d0, d1];
    let contracts = [
        if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21"),
        if_contract("TS2406.CCFX", "2023-09-11", "2024-06-21"),
    ];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3500",
                "3500",
                "3500",
                ("3150", "3850"),
            ),
            fbar(
                "TS2406.CCFX",
                d0,
                "100",
                "100",
                "100",
                "100",
                ("99.5", "100.5"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3500",
                "3400",
                "3250",
                "3250",
                ("3150", "3850"),
            ),
            fbar(
                "TS2406.CCFX",
                d1,
                "100",
                "100",
                "100",
                "100",
                ("99.5", "100.5"),
            ),
        ],
    );
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &[]);

    struct MixedForceStrat;
    impl Strategy for MixedForceStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "mixed_fc".into(),
                version: "1.0.0".into(),
                description: "mixed force close ordering".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("IF2406.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("TS2406.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("150000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::CFFEX_FUTURES,
        initial_cash: d("150000"),
    }];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut MixedForceStrat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let fcs: Vec<_> = res
        .settlement_events
        .iter()
        .filter_map(|e| match e {
            SettlementEvent::FutureForceClose(ev) => Some(ev),
            _ => None,
        })
        .collect();
    assert_eq!(fcs.len(), 1);
    assert_eq!(fcs[0].symbol, Symbol::from_str("IF2406.CCFX"));
    assert_eq!(res.equity_curve[1].position_count, 1);
    assert_eq!(res.equity_curve[1].margin_used, d("20000.0000"));

    // Treasury expiry delivery charges 3.0000 CNY/lot.
    let e0 = day("2024-06-13");
    let e1 = day("2024-06-14");
    let econtracts = [if_contract("T2406.CCFX", "2023-09-11", "2024-06-14")];
    let mut ebars = BTreeMap::new();
    ebars.insert(
        2024,
        vec![
            fbar(
                "T2406.CCFX",
                e0,
                "104",
                "104",
                "104",
                "104",
                ("101.92", "106.08"),
            ),
            fbar(
                "T2406.CCFX",
                e1,
                "104",
                "104",
                "104.5",
                "104.5",
                ("101.92", "106.08"),
            ),
        ],
    );
    let (_edir, estore, _) = futures_store(&[e0, e1], &econtracts, &ebars, &[]);
    struct HoldT;
    impl Strategy for HoldT {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "hold_t".into(),
                version: "1.0.0".into(),
                description: "treasury expiry".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("T2406.CCFX"),
                        PositionSide::Long,
                        2,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }
    let mut ecfg = BacktestConfig::new(e0, e1);
    ecfg.benchmark = None;
    ecfg.initial_cash = d("200000");
    ecfg.future_slippage_ticks = 0;
    ecfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::CFFEX_FUTURES,
        initial_cash: d("200000"),
    }];
    let eres = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &estore,
        ecfg,
        &mut HoldT,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let deliveries: Vec<_> = eres
        .settlement_events
        .iter()
        .filter_map(|e| match e {
            SettlementEvent::FutureDelivery(ev) => Some(ev),
            _ => None,
        })
        .collect();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].commission, d("6.0000"));
    assert_eq!(eres.equity_curve[1].margin_used, Decimal::ZERO);
    // +0.5 * 10,000 * 2 = +10,000 gross; open 6 + delivery 6 = 12 fee -> 209,988.
    assert_eq!(eres.metrics.final_equity, d("209988.0000"));
}

#[test]
fn future_product_overrides_custom_per_lot_and_cross_mode_by_notional() {
    let d0 = day("2024-05-06");
    let d1 = day("2024-05-07");
    let dates = [d0, d1];
    let contracts = [if_contract("T2406.CCFX", "2023-09-11", "2024-06-14")];
    let mut bars = BTreeMap::new();
    bars.insert(
        2024,
        vec![
            fbar("T2406.CCFX", d0, "100", "100", "100", "100", ("98", "102")),
            fbar("T2406.CCFX", d1, "100", "100", "100", "100", ("98", "102")),
        ],
    );
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &[]);

    struct OpenT;
    impl Strategy for OpenT {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "ov_t".into(),
                version: "1.0.0".into(),
                description: "override T".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("T2406.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("200000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::CFFEX_FUTURES,
        initial_cash: d("200000"),
    }];
    cfg.future_product_overrides.insert(
        FutureProduct::T,
        crate::FutureProductRuleOverride {
            margin_rate: Some(d("0.04")),
            maintenance_margin_rate: Some(d("0.025")),
            commission_mode: Some(crate::FutureCommissionMode::ByNotional),
            open_commission: Some(d("0.00001")),
            close_yesterday_commission: Some(d("0.00001")),
            close_today_commission: Some(Decimal::ZERO),
        },
    );
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut OpenT,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    // 100 * 10,000 * 0.04 = 40,000 margin; 1,000,000 * 0.00001 = 10 CNY fee.
    assert_eq!(res.equity_curve[0].margin_used, d("40000.0000"));
    assert_eq!(res.fills[0].commission, d("10.0000"));
    assert_eq!(res.fills[0].realized_pnl, None);
}

#[test]
fn futures_realized_pnl_closes_nav_for_long_short_scale_in_partial_close_and_reversal() {
    use qsuite_backtest_types::BacktestRunInput;

    let d0 = day("2024-03-04");
    let d1 = day("2024-03-05");
    let d2 = day("2024-03-06");
    let d3 = day("2024-03-07");
    let d4 = day("2024-03-08");
    let dates = [d0, d1, d2, d3, d4];
    let mut contracts = [
        if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21"), // multiplier = 300
        if_contract("IC2406.CCFX", "2023-10-23", "2024-06-21"), // multiplier = 200
    ];
    contracts.sort_by_key(|c| c.contract_id);
    let mut day_bars = vec![
        // IC (mult=200): short 1@5200 -> add short 2@5170 -> close 1@5140 -> close 2@5110
        fbar(
            "IC2406.CCFX",
            d0,
            "5210",
            "5200",
            "5185",
            "5190",
            ("4689", "5731"),
        ),
        fbar(
            "IC2406.CCFX",
            d1,
            "5190",
            "5170",
            "5160",
            "5162",
            ("4671", "5709"),
        ),
        fbar(
            "IC2406.CCFX",
            d2,
            "5162",
            "5140",
            "5130",
            "5135",
            ("4646", "5678"),
        ),
        fbar(
            "IC2406.CCFX",
            d3,
            "5135",
            "5110",
            "5120",
            "5118",
            ("4622", "5648"),
        ),
        fbar(
            "IC2406.CCFX",
            d4,
            "5118",
            "5110",
            "5110",
            "5110",
            ("4606", "5630"),
        ),
        // IF (mult=300): long scale-in 1@3500 + 2@3530 -> partial close 1@3560 -> reverse (close 2@3540 + open short 1@3540) -> close short 1@3510
        fbar(
            "IF2406.CCFX",
            d0,
            "3490",
            "3500",
            "3520",
            "3515",
            ("3141", "3839"),
        ),
        fbar(
            "IF2406.CCFX",
            d1,
            "3515",
            "3530",
            "3545",
            "3542",
            ("3164", "3866"),
        ),
        fbar(
            "IF2406.CCFX",
            d2,
            "3542",
            "3560",
            "3555",
            "3550",
            ("3188", "3896"),
        ),
        fbar(
            "IF2406.CCFX",
            d3,
            "3550",
            "3540",
            "3525",
            "3528",
            ("3195", "3905"),
        ),
        fbar(
            "IF2406.CCFX",
            d4,
            "3528",
            "3510",
            "3505",
            "3508",
            ("3175", "3880"),
        ),
    ];
    day_bars.sort_by_key(|b| (b.trade_date, b.contract_id));
    let mut bars = BTreeMap::new();
    bars.insert(2024, day_bars);
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &[]);

    #[derive(Default)]
    struct MultiFutStrat {
        fill_views: Vec<(Symbol, Side, Money)>,
    }
    impl Strategy for MultiFutStrat {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "multi_fut_pnl".into(),
                version: "1.0.0".into(),
                description: "long+short futures realized_pnl exact NAV closure".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let if_sym = Symbol::from_str("IF2406.CCFX");
            let ic_sym = Symbol::from_str("IC2406.CCFX");
            match ctx.trade_day_index() {
                0 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            if_sym,
                            PositionSide::Long,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            ic_sym,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                1 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            if_sym,
                            PositionSide::Long,
                            2,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            ic_sym,
                            PositionSide::Short,
                            2,
                            OrderType::Market,
                        ),
                    )?;
                }
                2 => {
                    // Partial close 1 of 3 lots (tests fractional 1/3 pro-rata amortization).
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            if_sym,
                            PositionSide::Long,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            ic_sym,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                3 => {
                    // Two-leg reversal on IF: close remaining 2 Long, open 1 Short on the same day.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            if_sym,
                            PositionSide::Long,
                            2,
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_open(
                            if_sym,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                    // Close remaining 2 Short IC.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            ic_sym,
                            PositionSide::Short,
                            2,
                            OrderType::Market,
                        ),
                    )?;
                }
                4 => {
                    // Close Short IF.
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::future_close(
                            if_sym,
                            PositionSide::Short,
                            1,
                            OrderType::Market,
                        ),
                    )?;
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            for f in ctx.today_fills() {
                self.fill_views.push((f.symbol, f.side, f.realized_pnl));
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d4);
    cfg.benchmark = None;
    cfg.initial_cash = d("5000000");
    cfg.future_slippage_ticks = 1;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("5000000"),
    }];
    let mut strat = MultiFutStrat::default();
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    assert_eq!(res.fills.len(), 10);
    assert_eq!(strat.fill_views.len(), 10);
    assert_eq!(res.equity_curve[4].margin_used, Decimal::ZERO);

    // Verify open fills have None & Money::NONE, close fills have Some(...) matching FillView.
    let mut open_count = 0usize;
    let mut close_count = 0usize;
    for (fill, &(_, _, view_pnl)) in res.fills.iter().zip(&strat.fill_views) {
        let ord = res
            .orders
            .iter()
            .find(|o| o.order_id == fill.order_id)
            .unwrap();
        if ord.position_effect == qsuite_strategy_sdk::PositionEffect::Open {
            open_count += 1;
            assert_eq!(fill.realized_pnl, None);
            assert!(view_pnl.is_none());
        } else {
            close_count += 1;
            let pnl = fill
                .realized_pnl
                .expect("future close fill must carry realized_pnl");
            assert!(!view_pnl.is_none());
            assert_eq!(Decimal::new(view_pnl.raw(), 4), pnl);
        }
    }
    assert_eq!(open_count, 5);
    assert_eq!(close_count, 5);

    // Exact分厘 closure: Σ trade.realized_pnl == final_equity - initial_cash (zero drift).
    let sum_realized: Decimal = res.fills.iter().filter_map(|f| f.realized_pnl).sum();
    let nav_delta = res.metrics.final_equity - res.config.initial_cash;
    assert_eq!(sum_realized, nav_delta);

    // BacktestRunInput preserves exact Option<Decimal> values.
    let wire = BacktestRunInput::from(&res);
    let wire_sum: Decimal = wire.trades.iter().filter_map(|t| t.realized_pnl).sum();
    assert_eq!(wire_sum, nav_delta);

    // Breakeven futures close (zero fee, zero slippage, close == open) emits Some(0) != None.
    let mut zero_cfg = BacktestConfig::new(d0, d1);
    zero_cfg.benchmark = None;
    zero_cfg.initial_cash = d("1000000");
    zero_cfg.future_slippage_ticks = 0;
    zero_cfg.future_open_commission_rate = Decimal::ZERO;
    zero_cfg.future_close_yesterday_commission_rate = Decimal::ZERO;
    zero_cfg.future_close_today_commission_rate = Decimal::ZERO;
    zero_cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("1000000"),
    }];
    let flat_bars = BTreeMap::from([(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3500",
                "3510",
                "3520",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3520",
                "3500",
                "3500",
                "3500",
                ("3168", "3872"),
            ),
        ],
    )]);
    let (_d2, flat_store, _) = futures_store(
        &[d0, d1],
        &[if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21")],
        &flat_bars,
        &[],
    );
    struct FlatClose;
    impl Strategy for FlatClose {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "flat_fut".into(),
                version: "1".into(),
                description: "breakeven future close".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(sym, PositionSide::Long, 1, OrderType::Market),
                )?;
            } else {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_close(sym, PositionSide::Long, 1, OrderType::Market),
                )?;
            }
            Ok(())
        }
    }
    let flat_res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &flat_store,
        zero_cfg,
        &mut FlatClose,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    // Despite day0 settle=3520 (+6000 MTM) and day1 close=3500 (-6000 MTM), cumulative open-to-close PnL is exactly 0!
    assert_eq!(flat_res.fills[0].realized_pnl, None);
    assert_eq!(flat_res.fills[1].realized_pnl, Some(d("0.0000")));
    assert_eq!(flat_res.metrics.final_equity, d("1000000.0000"));
}

#[test]
fn mixed_stock_and_futures_hedge_realized_pnl_closes_total_nav() {
    use qsuite_backtest_types::BacktestRunInput;

    let d0 = day("2024-03-04");
    let d1 = day("2024-03-05");
    let d2 = day("2024-03-06");
    let dates = [d0, d1, d2];
    let contracts = [if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21")];
    let bars = BTreeMap::from([(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3500",
                "3515",
                "3510",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3510",
                "3520",
                "3495",
                "3490",
                ("3159", "3861"),
            ),
            fbar(
                "IF2406.CCFX",
                d2,
                "3490",
                "3470",
                "3480",
                "3475",
                ("3141", "3839"),
            ),
        ],
    )]);
    let sec = stock();
    let mut stock_bars = vec![
        bar(&sec, d0, "10.00", "10.20"),
        bar(&sec, d1, "10.50", "10.40"),
        bar(&sec, d2, "10.80", "10.90"),
    ];
    for b in &mut stock_bars {
        b.volume = 100_000;
        b.amount = b.close * Decimal::from(b.volume);
    }
    let (_tmp, store) = fixture(&dates, vec![sec], stock_bars, Vec::new());
    store.publish_future_contract(&contracts).unwrap();
    store.publish_future_daily_bar(&bars).unwrap();
    store.publish_future_dominant(&[]).unwrap();

    struct HedgeClosure;
    impl Strategy for HedgeClosure {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "hedge_closure".into(),
                version: "1".into(),
                description: "mixed stock + futures NAV closure".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let stk = Symbol::from_str(STOCK);
            let fut = Symbol::from_str("IF2406.CCFX");
            match ctx.trade_day_index() {
                0 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::new(
                            stk,
                            Side::Buy,
                            qsuite_strategy_sdk::Qty::shares(5000),
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_open(fut, PositionSide::Short, 2, OrderType::Market),
                    )?;
                }
                1 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::new(
                            stk,
                            Side::Sell,
                            qsuite_strategy_sdk::Qty::shares(2000),
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_close(fut, PositionSide::Short, 1, OrderType::Market),
                    )?;
                }
                2 => {
                    ctx.submit_order_in(
                        0,
                        &OrderRequest::new(
                            stk,
                            Side::Sell,
                            qsuite_strategy_sdk::Qty::shares(3000),
                            OrderType::Market,
                        ),
                    )?;
                    ctx.submit_order_in(
                        1,
                        &OrderRequest::future_close(fut, PositionSide::Short, 1, OrderType::Market),
                    )?;
                }
                _ => {}
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d2);
    cfg.benchmark = None;
    cfg.initial_cash = d("2000000");
    cfg.commission_rate = d("0.00025");
    cfg.min_commission = d("5");
    cfg.transfer_fee_rate = d("0.00001");
    cfg.slippage_bps = d("5");
    cfg.future_slippage_ticks = 1;
    cfg.subportfolios = vec![
        SubPortfolioConfig {
            kind: SubPortfolioKind::Stock,
            initial_cash: d("1000000"),
        },
        SubPortfolioConfig {
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: d("1000000"),
        },
    ];
    let res = BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut HedgeClosure,
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let wire = BacktestRunInput::from(&res);
    assert_eq!(wire.trades.len(), 6);
    assert_eq!(
        wire.trades
            .iter()
            .filter(|t| t.realized_pnl.is_none())
            .count(),
        2
    );
    assert_eq!(
        wire.trades
            .iter()
            .filter(|t| t.realized_pnl.is_some())
            .count(),
        4
    );
    let total_trade_pnl: Decimal = wire.trades.iter().filter_map(|t| t.realized_pnl).sum();
    assert_eq!(
        total_trade_pnl,
        res.metrics.final_equity - res.config.initial_cash
    );
}

#[test]
fn future_position_pre_settle_semantics_pre_open_vs_after_close() {
    let d0 = day("2024-03-04");
    let d1 = day("2024-03-05");
    let dates = [d0, d1];
    let contracts = [if_contract("IF2406.CCFX", "2023-10-23", "2024-06-21")];
    // Distinct pre_settle, open, close, and settle on every day to verify exact reference price.
    let bars = BTreeMap::from([(
        2024,
        vec![
            fbar(
                "IF2406.CCFX",
                d0,
                "3500",
                "3505",
                "3520",
                "3516",
                ("3150", "3850"),
            ),
            fbar(
                "IF2406.CCFX",
                d1,
                "3516",
                "3518",
                "3540",
                "3535",
                ("3164", "3868"),
            ),
        ],
    )]);
    let (_dir, store, _) = futures_store(&dates, &contracts, &bars, &[]);

    type PhaseSnapshot = (usize, &'static str, i64, i64, i64, i64, i64, i64, i64, i64);

    #[derive(Default)]
    struct PhaseObserver {
        // (day_idx, phase, pos.pre_settle, pos.last_price, pos.yesterday_qty, pos.today_qty, pos.unrealized_pnl, bar.pre_settle, bar.close, bar.settle)
        records: Vec<PhaseSnapshot>,
    }
    impl PhaseObserver {
        fn capture_post_close(
            &mut self,
            phase: &'static str,
            day_idx: usize,
            pos: qsuite_strategy_sdk::FuturePositionView,
            fb: qsuite_strategy_sdk::FutureBarView,
        ) {
            self.records.push((
                day_idx,
                phase,
                pos.pre_settle.raw(),
                pos.last_price.raw(),
                pos.yesterday_qty.raw(),
                pos.today_qty.raw(),
                pos.unrealized_pnl.raw(),
                fb.pre_settle.raw(),
                fb.close.raw(),
                fb.settle.raw(),
            ));
        }
    }
    impl Strategy for PhaseObserver {
        type Params = qsuite_strategy_sdk::NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "pre_settle_obs".into(),
                version: "1".into(),
                description: "observe FuturePositionView::pre_settle across phases".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 0 {
                ctx.submit_order_in(
                    0,
                    &OrderRequest::future_open(
                        Symbol::from_str("IF2406.CCFX"),
                        PositionSide::Long,
                        1,
                        OrderType::Market,
                    ),
                )?;
            } else {
                let sym = Symbol::from_str("IF2406.CCFX");
                let pos = ctx.future_position(0, sym, PositionSide::Long).unwrap();
                let fb = ctx.future_bar(sym).unwrap();
                self.records.push((
                    ctx.trade_day_index(),
                    "before",
                    pos.pre_settle.raw(),
                    pos.last_price.raw(),
                    pos.yesterday_qty.raw(),
                    pos.today_qty.raw(),
                    pos.unrealized_pnl.raw(),
                    fb.pre_settle().raw(),
                    qsuite_strategy_sdk::PRICE_NONE,
                    qsuite_strategy_sdk::PRICE_NONE,
                ));
            }
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            if ctx.trade_day_index() == 1 {
                let sym = Symbol::from_str("IF2406.CCFX");
                let pos = ctx.future_position(0, sym, PositionSide::Long).unwrap();
                let fb = ctx.future_bar(sym).unwrap();
                self.records.push((
                    ctx.trade_day_index(),
                    "open",
                    pos.pre_settle.raw(),
                    pos.last_price.raw(),
                    pos.yesterday_qty.raw(),
                    pos.today_qty.raw(),
                    pos.unrealized_pnl.raw(),
                    fb.pre_settle().raw(),
                    qsuite_strategy_sdk::PRICE_NONE,
                    qsuite_strategy_sdk::PRICE_NONE,
                ));
            }
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            if let Some(pos) = ctx.future_position(0, sym, PositionSide::Long) {
                let fb = ctx.future_bar(sym).ok_or("missing bar")?;
                let y = ctx.future_bar(sym).ok_or("missing bar")?.pre_settle;
                assert_eq!(y, fb.pre_settle);
                self.capture_post_close("close", ctx.trade_day_index(), pos, fb);
            }
            Ok(())
        }
        fn on_after_trading(
            &mut self,
            ctx: &mut qsuite_strategy_sdk::AfterTradingContext<'_>,
        ) -> StrategyResult<()> {
            let sym = Symbol::from_str("IF2406.CCFX");
            if let Some(pos) = ctx.future_position(0, sym, PositionSide::Long) {
                let fb = ctx.future_bar(sym).ok_or("missing bar")?;
                let y = ctx.future_bar(sym).ok_or("missing bar")?.pre_settle;
                assert_eq!(y, fb.pre_settle);
                self.capture_post_close("after", ctx.trade_day_index(), pos, fb);
            }
            Ok(())
        }
    }

    let mut cfg = BacktestConfig::new(d0, d1);
    cfg.benchmark = None;
    cfg.initial_cash = d("1000000");
    cfg.future_slippage_ticks = 0;
    cfg.subportfolios = vec![SubPortfolioConfig {
        kind: SubPortfolioKind::IndexFutures,
        initial_cash: d("1000000"),
    }];
    let mut obs = PhaseObserver::default();
    BacktestEngine::run_with_log_writer::<_, Vec<u8>>(
        &store,
        cfg,
        &mut obs,
        &BTreeMap::new(),
        None,
    )
    .unwrap();

    let px = |v: i64| v * 10_000;
    let none = qsuite_strategy_sdk::PRICE_NONE;
    assert_eq!(
        obs.records,
        vec![
            // Day 0 post-EOD: pos.pre_settle == pos.last_price == today's settle (3516), while bar.pre_settle == 3500 & bar.close == 3520.
            (
                0,
                "close",
                px(3516),
                px(3516),
                1,
                0,
                0,
                px(3500),
                px(3520),
                px(3516)
            ),
            (
                0,
                "after",
                px(3516),
                px(3516),
                1,
                0,
                0,
                px(3500),
                px(3520),
                px(3516)
            ),
            // Day 1 pre-open & open: pos.pre_settle == yesterday's settle (3516), matching bar.pre_settle (3516).
            (
                1,
                "before",
                px(3516),
                px(3516),
                1,
                0,
                0,
                px(3516),
                none,
                none
            ),
            (1, "open", px(3516), px(3516), 1, 0, 0, px(3516), none, none),
            // Day 1 post-EOD: pos.pre_settle rolled forward to day 1 settle (3535), while bar.pre_settle remains 3516 & bar.close == 3540.
            (
                1,
                "close",
                px(3535),
                px(3535),
                1,
                0,
                0,
                px(3516),
                px(3540),
                px(3535)
            ),
            (
                1,
                "after",
                px(3535),
                px(3535),
                1,
                0,
                0,
                px(3516),
                px(3540),
                px(3535)
            ),
        ]
    );
}
