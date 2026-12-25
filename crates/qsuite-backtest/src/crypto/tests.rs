use std::collections::BTreeMap;

use qsuite_core::{
    BarInterval, CryptoExchange, CryptoFundingRate, CryptoInstrument, CryptoInstrumentId,
    CryptoKline, CryptoMarkIndexKline, CryptoProductKind, CryptoTradeStatus,
};
use qsuite_store::{CryptoDataStore, CryptoSnapshotInput};
use qsuite_strategy_sdk::{
    BarCloseContext, BarOpenContext, BaseContext, BeforeTradingContext, InitContext, LiquidityRole,
    NoParams, OrderRequest, OrderStatus, OrderType, OwnershipType, Price, Qty, SecurityFilter,
    Side, Strategy, StrategyMeta, StrategyResult, Symbol, TradingContext, TradingPhase,
};
use rust_decimal::Decimal;
use tempfile::TempDir;

use crate::crypto::{CryptoBacktestConfig, CryptoBacktestEngine, crypto_symbol};

const BASE_MS: i64 = 1_704_067_200_000; // 2024-01-01T00:00:00Z
const H1_MS: i64 = 3_600_000;
const M1_MS: i64 = 60_000;

fn d(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

fn btc_spot() -> CryptoInstrument {
    CryptoInstrument {
        instrument_id: CryptoInstrumentId::new(
            "BTCUSDT",
            CryptoProductKind::Spot,
            CryptoExchange::Binance,
        )
        .unwrap(),
        product_kind: CryptoProductKind::Spot,
        exchange: CryptoExchange::Binance,
        symbol: "BTCUSDT".into(),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        list_time_ms: BASE_MS - H1_MS * 100,
        delist_time_ms: None,
        tick_size: d("0.01"),
        min_order_qty: d("0.001"),
        order_qty_step: d("0.001"),
        default_maker_fee_rate: d("0.001"),
        default_taker_fee_rate: d("0.001"),
        maintenance_margin_rate: Decimal::ZERO,
    }
}

fn btc_perp() -> CryptoInstrument {
    CryptoInstrument {
        instrument_id: CryptoInstrumentId::new(
            "BTCUSDT",
            CryptoProductKind::UsdtPerp,
            CryptoExchange::Binance,
        )
        .unwrap(),
        product_kind: CryptoProductKind::UsdtPerp,
        exchange: CryptoExchange::Binance,
        symbol: "BTCUSDT".into(),
        base_asset: "BTC".into(),
        quote_asset: "USDT".into(),
        list_time_ms: BASE_MS - H1_MS * 100,
        delist_time_ms: None,
        tick_size: d("0.01"),
        min_order_qty: d("0.001"),
        order_qty_step: d("0.001"),
        default_maker_fee_rate: d("0.0002"),
        default_taker_fee_rate: d("0.0005"),
        maintenance_margin_rate: d("0.005"),
    }
}

fn kline(id: CryptoInstrumentId, t: i64, o: &str, h: &str, l: &str, c: &str) -> CryptoKline {
    CryptoKline {
        instrument_id: id,
        open_time_ms: t,
        open: d(o),
        high: d(h),
        low: d(l),
        close: d(c),
        volume: d("100"),
        quote_amount: d("100") * d(c),
        trade_count: 100,
        taker_buy_volume: d("50"),
        taker_buy_quote_amount: d("50") * d(c),
        trade_status: CryptoTradeStatus::Trading,
    }
}

fn mark_bar(
    id: CryptoInstrumentId,
    t: i64,
    o: &str,
    h: &str,
    l: &str,
    c: &str,
) -> CryptoMarkIndexKline {
    CryptoMarkIndexKline {
        instrument_id: id,
        open_time_ms: t,
        mark_open: d(o),
        mark_high: d(h),
        mark_low: d(l),
        mark_close: d(c),
        index_open: Some(d(o)),
        index_high: Some(d(h)),
        index_low: Some(d(l)),
        index_close: Some(d(c)),
    }
}

fn publish(
    mut h1_klines: Vec<CryptoKline>,
    mut h1_marks: Vec<CryptoMarkIndexKline>,
    mut m1_klines: Vec<CryptoKline>,
    mut m1_marks: Vec<CryptoMarkIndexKline>,
    mut funding_rates: Vec<CryptoFundingRate>,
) -> (TempDir, CryptoDataStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = CryptoDataStore::new(dir.path().join("crypto"));
    let mut instruments = vec![btc_spot(), btc_perp()];
    instruments.sort_by_key(|i| i.instrument_id);
    h1_klines.sort_by_key(|k| (k.instrument_id, k.open_time_ms));
    h1_marks.sort_by_key(|k| (k.instrument_id, k.open_time_ms));
    m1_klines.sort_by_key(|k| (k.instrument_id, k.open_time_ms));
    m1_marks.sort_by_key(|k| (k.instrument_id, k.open_time_ms));
    funding_rates.sort_by_key(|f| (f.instrument_id, f.funding_time_ms));
    let mut klines = BTreeMap::new();
    klines.insert(BarInterval::H1, BTreeMap::from([(2024, h1_klines)]));
    if !m1_klines.is_empty() {
        klines.insert(BarInterval::M1, BTreeMap::from([(2024, m1_klines)]));
    }
    let mut mark_index = BTreeMap::new();
    if !h1_marks.is_empty() {
        mark_index.insert(BarInterval::H1, BTreeMap::from([(2024, h1_marks)]));
    }
    if !m1_marks.is_empty() {
        mark_index.insert(BarInterval::M1, BTreeMap::from([(2024, m1_marks)]));
    }
    store
        .publish_snapshot(&CryptoSnapshotInput {
            symbols: vec!["BTCUSDT".into()],
            cutoff_time_ms: BASE_MS + 10 * H1_MS,
            instruments,
            funding_rates,
            klines,
            mark_index,
            oi_metrics: BTreeMap::new(),
        })
        .unwrap();
    (dir, store)
}

#[test]
fn multi_leg_visibility_and_spot_perp_carry_arb_funding_and_margin_constraints() {
    let spot = btc_spot().instrument_id;
    let perp = btc_perp().instrument_id;
    let h1_k = (0..4)
        .flat_map(|i| {
            let t = BASE_MS + i * H1_MS;
            [
                kline(spot, t, "10000", "10000", "10000", "10000"),
                kline(perp, t, "10000", "10000", "10000", "10000"),
            ]
        })
        .collect();
    let h1_m = (0..4)
        .map(|i| {
            mark_bar(
                perp,
                BASE_MS + i * H1_MS,
                "10000",
                "10000",
                "10000",
                "10000",
            )
        })
        .collect();
    let funding = vec![CryptoFundingRate {
        instrument_id: perp,
        funding_time_ms: BASE_MS + 2 * H1_MS,
        funding_rate: d("0.001"), // 0.1%
        mark_price: Some(d("10000")),
    }];
    let (_dir, store) = publish(h1_k, h1_m, vec![], vec![], funding);

    #[derive(Default)]
    struct CarryStrat {
        spot_sym: Option<Symbol>,
        perp_sym: Option<Symbol>,
        saw_both: bool,
        saw_spot_only: bool,
        saw_perp_only: bool,
    }
    impl Strategy for CarryStrat {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "carry".into(),
                version: "1".into(),
                description: "test".into(),
            }
        }
        fn init_raw(
            &mut self,
            ctx: &mut InitContext<'_>,
            _: &BTreeMap<String, String>,
        ) -> StrategyResult<()> {
            let spot_sym = crypto_symbol(btc_spot().instrument_id);
            let perp_sym = crypto_symbol(btc_perp().instrument_id);
            self.spot_sym = Some(spot_sym);
            self.perp_sym = Some(perp_sym);
            self.saw_both = ctx.all_securities(&SecurityFilter::crypto_all()).len() == 2;
            self.saw_spot_only =
                ctx.all_securities(&SecurityFilter::crypto_spot_only()) == [spot_sym];
            self.saw_perp_only =
                ctx.all_securities(&SecurityFilter::crypto_perp_only()) == [perp_sym];
            assert_eq!(ctx.ownership(spot_sym), None);
            assert_eq!(ctx.ownership(perp_sym), None);
            assert!(
                ctx.all_securities(
                    &SecurityFilter::crypto_all().with_ownership_mask(OwnershipType::MASK_SOE)
                )
                .is_empty()
            );
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let spot_sym = self.spot_sym.unwrap();
            let perp_sym = self.perp_sym.unwrap();
            if ctx.trade_day_index() == 0 {
                assert!(
                    ctx.all_bars(
                        &SecurityFilter::crypto_all().with_ownership_mask(OwnershipType::MASK_ALL)
                    )
                    .is_empty()
                );
                // Buy 5 BTC spot ($50,000) + short 5 BTC perp ($50,000 notional @ 1x => $50,000 IM)
                ctx.submit_order(&OrderRequest::new(
                    spot_sym,
                    Side::Buy,
                    Qty::from_decimal_str("5", 8).unwrap(),
                    OrderType::Market,
                ))?;
                ctx.submit_order(&OrderRequest::new(
                    perp_sym,
                    Side::Sell,
                    Qty::from_decimal_str("5", 8).unwrap(),
                    OrderType::Market,
                ))?;
            } else if ctx.trade_day_index() == 1 {
                // Attempt to spend remaining $50,000 cash on spot while holding short perp -> rejected!
                ctx.submit_order(&OrderRequest::new(
                    spot_sym,
                    Side::Buy,
                    Qty::from_decimal_str("5", 8).unwrap(),
                    OrderType::Market,
                ))?;
            }
            Ok(())
        }
    }

    let mut cfg = CryptoBacktestConfig::new(BarInterval::H1, BASE_MS, BASE_MS + 3 * H1_MS);
    cfg.initial_cash = d("100000");
    cfg.spot_taker_fee_rate = Decimal::ZERO;
    cfg.perp_taker_fee_rate = Decimal::ZERO;
    cfg.max_leverage = 1;
    let mut strat = CarryStrat::default();
    let res = CryptoBacktestEngine::run_with_log_writer(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None::<&mut std::io::Sink>,
    )
    .unwrap();
    assert!(strat.saw_both && strat.saw_spot_only && strat.saw_perp_only);
    // Short 5 BTC @ $10,000 * 0.001 = +$50 funding received!
    assert_eq!(res.metrics.total_funding_pnl, d("50"));
    assert_eq!(res.metrics.reject_stats.insufficient_cash, 1);
    assert_eq!(res.metrics.final_equity, d("100050"));
}

#[test]
fn order_types_stop_market_post_only_reduce_only_and_currency_mismatch() {
    let spot = btc_spot().instrument_id;
    let perp = btc_perp().instrument_id;
    let h1_k = vec![
        kline(spot, BASE_MS, "100", "100", "100", "100"),
        kline(perp, BASE_MS, "100", "110", "90", "105"),
        kline(spot, BASE_MS + H1_MS, "100", "100", "100", "100"),
        kline(perp, BASE_MS + H1_MS, "105", "115", "95", "110"),
    ];
    let h1_m = vec![
        mark_bar(perp, BASE_MS, "100", "110", "90", "105"),
        mark_bar(perp, BASE_MS + H1_MS, "105", "115", "95", "110"),
    ];
    let (_dir, store) = publish(h1_k, h1_m, vec![], vec![], vec![]);

    #[derive(Default)]
    struct OrderStrat;
    impl Strategy for OrderStrat {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "orders".into(),
                version: "1".into(),
                description: "test".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let perp = crypto_symbol(btc_perp().instrument_id);
            if ctx.trade_day_index() == 0 {
                // 1. CurrencyMismatch: CNY price on USDT perp
                ctx.submit_order(&OrderRequest::new(
                    perp,
                    Side::Buy,
                    Qty::from_decimal_str("1", 8).unwrap(),
                    OrderType::Limit {
                        price: Price::cny_str("95").unwrap(),
                    },
                ))?;
                // 2. PostOnly crossing open (buy limit 101 >= open 100) -> PostOnlyRejected
                ctx.submit_order(
                    &OrderRequest::new(
                        perp,
                        Side::Buy,
                        Qty::from_decimal_str("1", 8).unwrap(),
                        OrderType::Limit {
                            price: Price::usdt_str("101").unwrap(),
                        },
                    )
                    .with_post_only(true),
                )?;
                // 3. ReduceOnly with no open position -> ReduceOnlyRejected
                ctx.submit_order(
                    &OrderRequest::new(
                        perp,
                        Side::Sell,
                        Qty::from_decimal_str("1", 8).unwrap(),
                        OrderType::Market,
                    )
                    .with_reduce_only(true),
                )?;
                // 4. Passive PostOnly buy limit @ 95 (low=90 touches) -> Maker fill!
                ctx.submit_order(
                    &OrderRequest::new(
                        perp,
                        Side::Buy,
                        Qty::from_decimal_str("1", 8).unwrap(),
                        OrderType::Limit {
                            price: Price::usdt_str("95").unwrap(),
                        },
                    )
                    .with_post_only(true),
                )?;
                // 5. Breakout StopMarket buy @ 108 (high=110 triggers) -> Taker fill!
                ctx.submit_order(&OrderRequest::new(
                    perp,
                    Side::Buy,
                    Qty::from_decimal_str("1", 8).unwrap(),
                    OrderType::StopMarket {
                        trigger_price: Price::usdt_str("108").unwrap(),
                    },
                ))?;
            } else {
                // Close 10 BTC with reduce_only when only 2 BTC long -> clipped to 2 BTC!
                ctx.submit_order(
                    &OrderRequest::new(
                        perp,
                        Side::Sell,
                        Qty::from_decimal_str("10", 8).unwrap(),
                        OrderType::Market,
                    )
                    .with_reduce_only(true),
                )?;
            }
            Ok(())
        }
    }

    let mut cfg = CryptoBacktestConfig::new(BarInterval::H1, BASE_MS, BASE_MS + H1_MS);
    cfg.initial_cash = d("10000");
    let res = CryptoBacktestEngine::run_with_log_writer(
        &store,
        cfg,
        &mut OrderStrat,
        &BTreeMap::new(),
        None::<&mut std::io::Sink>,
    )
    .unwrap();
    assert_eq!(res.metrics.reject_stats.currency_mismatch, 1);
    assert_eq!(res.metrics.reject_stats.post_only_rejected, 1);
    assert_eq!(res.metrics.reject_stats.reduce_only_rejected, 1);
    assert!(
        res.fills
            .iter()
            .any(|f| f.liquidity_role == LiquidityRole::Maker && f.price == d("95"))
    );
    assert!(
        res.fills
            .iter()
            .any(|f| f.liquidity_role == LiquidityRole::Taker && f.price == d("108"))
    );
    let close_order = res.orders.last().unwrap();
    assert_eq!(close_order.status, OrderStatus::PartiallyFilled);
    assert_eq!(close_order.filled_qty, d("2"));
    assert!(res.final_positions.is_empty());
}

#[test]
fn liquidation_mark_low_conservative_order_and_intrabar_1m_disambiguation() {
    let spot = btc_spot().instrument_id;
    let perp = btc_perp().instrument_id;
    // Bar 0: enter 10x long @ 100 (10 BTC notional = $1000, equity = $100).
    // Bar 1 (1h): open=100, high=120 (favorable TP limit @ 115), low=85 (triggers liquidation!), close=110.
    let h1_k = vec![
        kline(spot, BASE_MS, "100", "100", "100", "100"),
        kline(perp, BASE_MS, "100", "100", "100", "100"),
        kline(spot, BASE_MS + H1_MS, "100", "100", "100", "100"),
        kline(perp, BASE_MS + H1_MS, "100", "120", "85", "110"),
    ];
    let h1_m = vec![
        mark_bar(perp, BASE_MS, "100", "100", "100", "100"),
        mark_bar(perp, BASE_MS + H1_MS, "100", "120", "85", "110"),
    ];
    // 1m bars for Bar 1: TP hits at minute 0 (high=118, low=100), crash happens at minute 1 (low=85)!
    let m1_k = vec![
        kline(perp, BASE_MS + H1_MS, "100", "118", "100", "115"),
        kline(perp, BASE_MS + H1_MS + M1_MS, "115", "115", "85", "110"),
    ];
    let m1_m = vec![
        mark_bar(perp, BASE_MS + H1_MS, "100", "118", "100", "115"),
        mark_bar(perp, BASE_MS + H1_MS + M1_MS, "115", "115", "85", "110"),
    ];
    let (_dir, store) = publish(h1_k, h1_m, m1_k, m1_m, vec![]);

    #[derive(Default)]
    struct LiqStrat;
    impl Strategy for LiqStrat {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "liq".into(),
                version: "1".into(),
                description: "test".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let perp = crypto_symbol(btc_perp().instrument_id);
            if ctx.trade_day_index() == 0 {
                ctx.submit_order(&OrderRequest::new(
                    perp,
                    Side::Buy,
                    Qty::from_decimal_str("10", 8).unwrap(),
                    OrderType::Market,
                ))?;
            } else {
                // Favorable take-profit sell limit @ 115
                ctx.submit_order(
                    &OrderRequest::new(
                        perp,
                        Side::Sell,
                        Qty::from_decimal_str("10", 8).unwrap(),
                        OrderType::Limit {
                            price: Price::usdt_str("115").unwrap(),
                        },
                    )
                    .with_reduce_only(true),
                )?;
            }
            Ok(())
        }
    }

    // Default conservative mode: liquidation fires BEFORE favorable TP limit @ 115!
    let mut cfg = CryptoBacktestConfig::new(BarInterval::H1, BASE_MS, BASE_MS + H1_MS);
    cfg.initial_cash = d("100");
    cfg.max_leverage = 10;
    cfg.perp_taker_fee_rate = Decimal::ZERO;
    cfg.perp_maker_fee_rate = Decimal::ZERO;
    let res_cons = CryptoBacktestEngine::run_with_log_writer(
        &store,
        cfg.clone(),
        &mut LiqStrat,
        &BTreeMap::new(),
        None::<&mut std::io::Sink>,
    )
    .unwrap();
    assert_eq!(res_cons.metrics.liquidation_count, 1);
    assert!(
        res_cons
            .fills
            .iter()
            .any(|f| f.liquidity_role == LiquidityRole::Liquidation)
    );

    // High-precision intrabar_1m mode: TP @ 115 fills at minute 0 BEFORE minute 1 crash!
    cfg.intrabar_1m = true;
    let res_1m = CryptoBacktestEngine::run_with_log_writer(
        &store,
        cfg,
        &mut LiqStrat,
        &BTreeMap::new(),
        None::<&mut std::io::Sink>,
    )
    .unwrap();
    assert_eq!(res_1m.metrics.liquidation_count, 0);
    assert_eq!(res_1m.metrics.final_equity, d("250")); // $100 + 10*(115-100)
}

#[test]
fn halted_bar_skips_matching_and_phase_views_hide_future_fields() {
    let spot = btc_spot().instrument_id;
    let perp = btc_perp().instrument_id;
    let mut halted = kline(perp, BASE_MS, "100", "120", "80", "110");
    halted.trade_status = CryptoTradeStatus::Halted;
    let (_dir, store) = publish(
        vec![kline(spot, BASE_MS, "100", "120", "80", "110"), halted],
        vec![mark_bar(perp, BASE_MS, "100", "120", "80", "110")],
        vec![],
        vec![],
        vec![],
    );

    #[derive(Default)]
    struct PhaseStrat {
        before_ok: bool,
        open_ok: bool,
        close_ok: bool,
    }
    impl Strategy for PhaseStrat {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "phase".into(),
                version: "1".into(),
                description: "test".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let b = ctx
                .as_raw_mut()
                .bar(crypto_symbol(btc_perp().instrument_id))
                .unwrap();
            self.before_ok = b.open_opt().is_none()
                && b.high_opt().is_none()
                && b.low_opt().is_none()
                && b.close_opt().is_none()
                && b.volume_opt().is_none();
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let perp = crypto_symbol(btc_perp().instrument_id);
            let b = ctx.as_raw_mut().bar(perp).unwrap();
            self.open_ok = b.open_opt().is_some()
                && b.high_opt().is_none()
                && b.low_opt().is_none()
                && b.close_opt().is_none()
                && b.volume_opt().is_none();
            assert_eq!(ctx.trading_phase(), TradingPhase::OnBarOpen);
            ctx.submit_order(&OrderRequest::new(
                perp,
                Side::Buy,
                Qty::from_decimal_str("1", 8).unwrap(),
                OrderType::Market,
            ))?;
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            let perp = crypto_symbol(btc_perp().instrument_id);
            let b = ctx.bar(perp).unwrap();
            self.close_ok = b.high_opt().is_some()
                && b.low_opt().is_some()
                && b.close_opt().is_some()
                && b.volume_opt().is_some();
            // Exercise crypto StrategyContext futures/subportfolio stubs.
            assert!(ctx.subportfolios().is_empty());
            assert!(ctx.positions_in(1).is_empty());
            assert!(ctx.future_positions(0).is_empty());
            assert!(
                ctx.future_position(0, perp, qsuite_strategy_sdk::PositionSide::Long)
                    .is_none()
            );
            assert!(ctx.future_info(perp).is_none());
            assert!(
                ctx.dominant_future(qsuite_strategy_sdk::FutureProduct::If)
                    .is_none()
            );
            assert!(ctx.future_bar(perp).is_none());
            assert!(ctx.future_history(perp, 5).is_empty());
            assert!(
                ctx.transfer_cash(0, 1, qsuite_strategy_sdk::Money::cny_yuan(100))
                    .is_err()
            );
            Ok(())
        }
    }

    let cfg = CryptoBacktestConfig::new(BarInterval::H1, BASE_MS, BASE_MS);
    let mut strat = PhaseStrat::default();
    let res = CryptoBacktestEngine::run_with_log_writer(
        &store,
        cfg,
        &mut strat,
        &BTreeMap::new(),
        None::<&mut std::io::Sink>,
    )
    .unwrap();
    assert!(strat.before_ok && strat.open_ok && strat.close_ok);
    assert!(res.fills.is_empty());
    assert_eq!(res.orders[0].status, OrderStatus::Cancelled);
}
