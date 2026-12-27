use std::{collections::BTreeMap, fs, io};

use qsuite_backtest::{
    BacktestConfig, BacktestEngine, BacktestError, BacktestMetrics, BacktestResult, RejectStatsExt,
    StampDutyMode, export_report_dir, render_text_report,
};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, RiskStatus, SecurityInfo, SettlementCycle, TradeDate,
    TradeStatus, TradingCalendar,
};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    FillView, LogLevel, OrderRequest, OrderStatus, OrderType, OrderView, Price, Qty, RejectReason,
    Side, Strategy, StrategyContext, StrategyMeta, StrategyResult, Symbol, TradingPhase,
};
use rust_decimal::Decimal;
use tempfile::TempDir;

use TradingPhase::{AfterTrading, BeforeTrading, Finish, Init, OnBarClose, OnBarOpen};

const STOCK: &str = "600000.SH";
const OTHER: &str = "600001.SH";
const ETF: &str = "510300.SH";

fn d(value: &str) -> Decimal {
    value.parse().unwrap()
}

fn date(value: &str) -> TradeDate {
    value.parse().unwrap()
}

fn stock(code: &str) -> SecurityInfo {
    SecurityInfo::stock(
        code.parse().unwrap(),
        Board::Main,
        code,
        CALENDAR_START_DATE,
        None,
    )
    .unwrap()
}

fn etf() -> SecurityInfo {
    SecurityInfo::etf(
        ETF.parse().unwrap(),
        ETF,
        CALENDAR_START_DATE,
        None,
        SettlementCycle::TPlus0,
    )
    .unwrap()
}

fn bar(security: &SecurityInfo, trade_date: TradeDate, open: &str, close: &str) -> DailyBar {
    let (open, close) = (d(open), d(close));
    DailyBar {
        security_id: security.security_id,
        trade_date,
        pre_close: open,
        open,
        high: open.max(close),
        low: open.min(close),
        close,
        volume: 10_000,
        amount: close * d("10000"),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: false,
        limit_up: Decimal::ZERO,
        limit_down: Decimal::ZERO,
    }
}

fn bounded(mut row: DailyBar, down: &str, up: &str) -> DailyBar {
    row.has_price_limit = true;
    row.limit_up = d(up);
    row.limit_down = d(down);
    row
}

fn fixture(
    dates: &[TradeDate],
    mut securities: Vec<SecurityInfo>,
    bars: Vec<DailyBar>,
) -> (TempDir, DataStore) {
    let tmp = tempfile::tempdir().unwrap();
    let store = DataStore::new(tmp.path());
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(dates.iter().copied())
            .collect(),
    )
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    securities.sort_by_key(|security| security.security_id);
    store.publish_security_info(&securities).unwrap();
    let mut partitions = BTreeMap::<i32, Vec<DailyBar>>::new();
    for row in bars {
        partitions
            .entry(row.trade_date.year())
            .or_default()
            .push(row);
    }
    for rows in partitions.values_mut() {
        rows.sort_by_key(|row| (row.security_id, row.trade_date));
    }
    store.publish_market_tables(&[], &partitions, true).unwrap();
    (tmp, store)
}

fn config(dates: &[TradeDate]) -> BacktestConfig {
    BacktestConfig {
        benchmark: None,
        max_volume_ratio: Decimal::ZERO,
        ..BacktestConfig::new(dates[0], dates[dates.len() - 1])
    }
}

fn market(code: &str, side: Side, qty: i64) -> OrderRequest {
    OrderRequest::new(
        Symbol::from_str(code),
        side,
        Qty::shares(qty),
        OrderType::Market,
    )
}

fn limit(code: &str, side: Side, qty: i64, cents: i64) -> OrderRequest {
    OrderRequest::new(
        Symbol::from_str(code),
        side,
        Qty::shares(qty),
        OrderType::Limit {
            price: Price::cny_raw(cents * 100),
        },
    )
}

#[derive(Default)]
struct Script {
    orders: Vec<(usize, TradingPhase, OrderRequest)>,
    fail: Option<TradingPhase>,
    observations: Vec<Observation>,
    cancel_next: bool,
}

struct Observation {
    phase: TradingPhase,
    day: usize,
    open: Option<Price>,
    close: Option<Price>,
    account: qsuite_strategy_sdk::AccountView,
    today_fills: Vec<FillView>,
    today_orders: Vec<OrderView>,
    open_orders: Vec<OrderView>,
}

impl Script {
    fn callback(&mut self, ctx: &mut dyn StrategyContext) -> StrategyResult<()> {
        let phase = ctx.trading_phase();
        let day = ctx.trade_day_index();
        let bar = ctx.bar(Symbol::from_str(STOCK));
        self.observations.push(Observation {
            phase,
            day,
            open: bar.and_then(|b| b.open_opt()),
            close: bar.and_then(|b| b.close_opt()),
            account: ctx.account(),
            today_fills: ctx.today_fills().to_vec(),
            today_orders: ctx.today_orders().to_vec(),
            open_orders: ctx.open_orders().to_vec(),
        });
        for &(_, _, request) in self
            .orders
            .iter()
            .filter(|&(d, p, _)| (*d, *p) == (day, phase))
        {
            if phase == AfterTrading {
                assert_eq!(ctx.submit_order(&request), Err("InvalidPhase".into()));
            } else {
                ctx.submit_order(&request)?;
            }
        }
        if self.cancel_next && phase == AfterTrading {
            if let Some(order) = ctx.open_orders().first() {
                ctx.cancel_order(order.order_id)?;
            }
            assert_eq!(ctx.cancel_order(0), Err("unknown order".into()));
        }
        if self.fail == Some(phase) {
            return Err("strategy stopped".into());
        }
        Ok(())
    }

    fn run(&mut self, store: &DataStore, config: BacktestConfig) -> BacktestResult {
        BacktestEngine::run_with_log_writer::<_, io::Sink>(
            store,
            config,
            self,
            &BTreeMap::new(),
            None,
        )
        .unwrap()
    }

    fn saw(&self, day: usize, phase: TradingPhase) -> &Observation {
        self.observations
            .iter()
            .find(|o| (o.day, o.phase) == (day, phase))
            .unwrap()
    }
}

impl Strategy for Script {
    type Params = qsuite_strategy_sdk::NoParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "script".into(),
            version: "1".into(),
            description: "Offline fixture".into(),
        }
    }
    fn init_raw(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::InitContext<'_>,
        _: &BTreeMap<String, String>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
    fn on_before_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BeforeTradingContext<'_>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
    fn on_bar_open(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarOpenContext<'_>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
    fn on_bar_close(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::BarCloseContext<'_>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
    fn on_after_trading(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::AfterTradingContext<'_>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
    fn on_finish(
        &mut self,
        ctx: &mut qsuite_strategy_sdk::FinishContext<'_>,
    ) -> StrategyResult<()> {
        self.callback(ctx.as_raw_mut())
    }
}

#[test]
fn lifecycle_executes_open_orders_on_their_causal_day() {
    let days = [date("2024-01-05"), date("2024-01-08")];
    let security = stock(STOCK);
    let rows = vec![
        bar(&security, days[0], "10", "11"),
        bar(&security, days[1], "12", "13"),
    ];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let buy = market(STOCK, Side::Buy, 100).with_tag("alpha");
    let mut strategy = Script {
        orders: vec![
            (0, BeforeTrading, buy),
            (0, OnBarOpen, buy),
            (0, OnBarClose, buy),
            (1, OnBarClose, buy),
        ],
        ..Script::default()
    };
    let result =
        BacktestEngine::run(&store, config(&days), &mut strategy, &BTreeMap::new()).unwrap();
    let fills: Vec<_> = result
        .fills
        .iter()
        .map(|fill| (fill.order_id, fill.trade_date, fill.price))
        .collect();
    assert_eq!(
        fills,
        [
            (1, days[0], d("10")),
            (2, days[0], d("10")),
            (3, days[1], d("12"))
        ]
    );
    assert_eq!(result.orders[2].target_date, Some(days[1]));
    assert_eq!(result.orders[3].target_date, None);
    assert_eq!(result.orders[3].status, OrderStatus::Cancelled);
    assert_eq!(result.orders[0].tag, "alpha");
    let before = strategy.saw(0, BeforeTrading);
    assert_eq!((before.open, before.close), (None, None));
    let open = strategy.saw(0, OnBarOpen);
    assert_eq!((open.open, open.close), (Some(Price::cny_yuan(10)), None));
    assert_eq!(open.today_orders[0].status, OrderStatus::Pending);
    let close = strategy.saw(0, OnBarClose);
    assert_eq!(close.close, Some(Price::cny_yuan(11)));
    assert_eq!(close.today_fills.len(), 2);
    assert_eq!(close.today_orders[0].status, OrderStatus::Filled);
    assert_eq!(strategy.saw(0, AfterTrading).open_orders[0].order_id, 3);
    assert!(strategy.saw(1, Finish).open_orders.is_empty());
    assert_eq!(result.equity_curve[0].market_value, d("2200"));
    assert_eq!(result.final_positions[0].sellable_qty, Qty::shares(200));
}

#[test]
fn limit_orders_on_both_sides_use_open_touch_and_close_cancel() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let security = stock(STOCK);
    let mut second = bounded(bar(&security, days[1], "10", "10"), "8", "12");
    second.low = d("9");
    second.high = d("11");
    let rows = vec![bar(&security, days[0], "10", "10"), second];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let mut strategy = Script {
        orders: std::iter::once((0, OnBarOpen, market(STOCK, Side::Buy, 400)))
            .chain(
                [
                    (Side::Buy, 1050),
                    (Side::Buy, 900),
                    (Side::Buy, 850),
                    (Side::Buy, 799),
                    (Side::Sell, 950),
                    (Side::Sell, 1100),
                    (Side::Sell, 1150),
                    (Side::Sell, 1201),
                ]
                .map(|(side, cents)| (1, OnBarOpen, limit(STOCK, side, 100, cents))),
            )
            .collect(),
        ..Script::default()
    };
    let result = strategy.run(&store, config(&days));
    let outcomes: Vec<_> = result.orders[1..]
        .iter()
        .map(|o| (o.status, o.avg_fill_price, o.reject_reason))
        .collect();
    use OrderStatus::*;
    assert_eq!(
        outcomes,
        [
            (Filled, Some(d("10")), RejectReason::None),
            (Filled, Some(d("9")), RejectReason::None),
            (Cancelled, None, RejectReason::None),
            (Rejected, None, RejectReason::PriceOutOfLimit),
            (Filled, Some(d("10")), RejectReason::None),
            (Filled, Some(d("11")), RejectReason::None),
            (Cancelled, None, RejectReason::None),
            (Rejected, None, RejectReason::PriceOutOfLimit),
        ]
    );
    assert_eq!(result.metrics.reject_stats.price_out_of_limit, 2);
}

#[test]
fn matching_rejections_preserve_rule_precedence_and_warn() {
    let days = [date("2024-01-04"), date("2024-01-05"), date("2024-01-08")];
    let security = stock(STOCK);
    let other = stock(OTHER);
    let mut suspended = bar(&security, days[1], "9", "9");
    suspended.trade_status = TradeStatus::Suspended;
    suspended.volume = 0;
    suspended.amount = Decimal::ZERO;
    let mut zero = bar(&other, days[2], "5", "5");
    zero.volume = 0;
    zero.amount = Decimal::ZERO;
    let mut first = bar(&security, days[0], "10", "10");
    first.high = d("11");
    let rows = vec![
        first,
        suspended,
        bounded(bar(&security, days[2], "9", "9"), "9", "11"),
        bounded(bar(&other, days[1], "11", "11"), "9", "11"),
        zero,
    ];
    let (_tmp, store) = fixture(&days, vec![security, other], rows);
    let mut strategy = Script {
        orders: vec![
            (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
            (0, OnBarOpen, limit(STOCK, Side::Sell, 100, 1100)),
            (0, OnBarOpen, market(STOCK, Side::Buy, 101)),
            (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
            (0, OnBarOpen, market(OTHER, Side::Buy, 100)),
            (1, OnBarOpen, market(STOCK, Side::Buy, 101)),
            (1, OnBarOpen, market(OTHER, Side::Buy, 100)),
            (2, OnBarOpen, market(STOCK, Side::Sell, 100)),
            (2, OnBarOpen, market(OTHER, Side::Buy, 100)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            initial_cash: d("1100"),
            ..config(&days)
        },
    );
    use RejectReason::*;
    let reasons = [
        InsufficientSellableQty,
        InvalidLotSize,
        InsufficientCash,
        NotListedOrDelisted,
        Suspended,
        LimitUpBlocked,
        LimitDownBlocked,
        ZeroVolume,
    ];
    assert_eq!(
        result.orders[1..]
            .iter()
            .map(|order| order.reject_reason)
            .collect::<Vec<_>>(),
        reasons
    );
    assert_eq!(result.metrics.reject_stats.total_rejected, reasons.len());
    assert_eq!(result.logs.len(), reasons.len());
    for reason in reasons {
        assert_eq!(result.metrics.reject_stats.count(reason), 1);
        assert!(result.logs.iter().any(
            |log| log.level == LogLevel::Warn && log.message.ends_with(&format!("{reason:?}"))
        ));
    }
    assert_eq!(result.equity_curve[1].market_value, d("1000"));
    assert_eq!(result.equity_curve[2].market_value, d("900"));
}

#[test]
fn volume_budget_is_shared_and_partial_remainder_expires() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let security = stock(STOCK);
    let mut first = bar(&security, days[0], "10", "10");
    first.volume = 2_550;
    let rows = vec![first, bar(&security, days[1], "10", "10")];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let mut strategy = Script {
        orders: vec![
            (0, BeforeTrading, market(STOCK, Side::Buy, 100)),
            (0, OnBarOpen, market(STOCK, Side::Buy, 200)),
            (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            max_volume_ratio: d("0.1"),
            ..config(&days)
        },
    );
    assert_eq!(result.orders[1].status, OrderStatus::PartiallyFilled);
    assert_eq!(result.orders[1].filled_qty, 100);
    assert_eq!(result.orders[2].reject_reason, RejectReason::ZeroVolume);
    assert_eq!(result.metrics.reject_stats.partial_fill_count, 1);
    assert_eq!(result.fills.len(), 2);
    assert_eq!(result.equity_curve[0].turnover_amount, d("2000"));
    assert_eq!(result.equity_curve[1].turnover_amount, Decimal::ZERO);
    assert!(strategy.saw(0, OnBarClose).open_orders.is_empty());
    assert!(strategy.saw(1, BeforeTrading).today_orders.is_empty());
}

#[test]
fn partial_sell_participation_truncation_rounds_down_to_lot_size() {
    let days = [date("2024-01-04"), date("2024-01-05"), date("2024-01-08")];
    let stk = stock(STOCK);
    let bond_etf = SecurityInfo::etf(
        "511260.SH".parse().unwrap(),
        "511260.SH",
        CALENDAR_START_DATE,
        None,
        SettlementCycle::TPlus0,
    )
    .unwrap();
    let mut rows = vec![
        bar(&stk, days[0], "10", "10"),
        bar(&bond_etf, days[0], "100", "100"),
        bar(&stk, days[1], "10", "10"),
        bar(&bond_etf, days[1], "100", "100"),
        bar(&stk, days[2], "10", "10"),
        bar(&bond_etf, days[2], "100", "100"),
    ];
    // Day 0: large volume so buys fill completely (10_000 shares each).
    rows[0].volume = 200_000;
    rows[1].volume = 200_000;
    // Day 1: 10% participation = 4_760 -> partial sell must round down to 4_700.
    rows[2].volume = 47_600;
    rows[3].volume = 47_600;
    // Day 2: 10% participation = 90 (< 1 lot) -> partial sell rejected with ZeroVolume.
    rows[4].volume = 900;
    rows[5].volume = 900;

    let (_tmp, store) = fixture(&days, vec![stk, bond_etf], rows);
    let mut strategy = Script {
        orders: vec![
            (0, OnBarOpen, market(STOCK, Side::Buy, 10_000)),
            (0, OnBarOpen, market("511260.SH", Side::Buy, 10_000)),
            (1, OnBarOpen, market(STOCK, Side::Sell, 10_000)),
            (1, OnBarOpen, market("511260.SH", Side::Sell, 10_000)),
            (2, OnBarOpen, market(STOCK, Side::Sell, 5_300)),
            (2, OnBarOpen, market("511260.SH", Side::Sell, 5_300)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            initial_cash: d("5000000"),
            max_volume_ratio: d("0.10"),
            ..config(&days)
        },
    );
    assert_eq!(result.orders[2].status, OrderStatus::PartiallyFilled);
    assert_eq!(result.orders[2].filled_qty, 4_700);
    assert_eq!(result.orders[3].status, OrderStatus::PartiallyFilled);
    assert_eq!(result.orders[3].filled_qty, 4_700);
    assert_eq!(result.orders[4].status, OrderStatus::Rejected);
    assert_eq!(result.orders[4].reject_reason, RejectReason::ZeroVolume);
    assert_eq!(result.orders[5].status, OrderStatus::Rejected);
    assert_eq!(result.orders[5].reject_reason, RejectReason::ZeroVolume);
}

#[test]
fn stock_account_view_total_equity_does_not_double_count_unrealized_pnl() {
    let days = [date("2024-01-04"), date("2024-01-05"), date("2024-01-08")];
    let stk = stock(STOCK);
    let rows = vec![
        bar(&stk, days[0], "10", "12"), // +200 unrealized profit on 100 shares
        bar(&stk, days[1], "12", "8"),  // -200 unrealized loss on 100 shares
        bar(&stk, days[2], "8", "8"),
    ];
    let (_tmp, store) = fixture(&days, vec![stk], rows);
    let mut strategy = Script {
        orders: vec![(0, OnBarOpen, market(STOCK, Side::Buy, 100))],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            initial_cash: d("10000"),
            ..config(&days)
        },
    );
    let mut saw_profit = false;
    let mut saw_loss = false;
    for (day, row) in result.equity_curve.iter().enumerate() {
        for phase in [BeforeTrading, OnBarOpen, OnBarClose, AfterTrading] {
            let snap = strategy.saw(day, phase);
            let acc = snap.account;
            let expected =
                acc.available_cash.raw() + acc.frozen_cash.raw() + acc.market_value.raw();
            assert_eq!(acc.total_equity.raw(), expected);
            if acc.unrealized_pnl.raw() > 0 {
                saw_profit = true;
            }
            if acc.unrealized_pnl.raw() < 0 {
                saw_loss = true;
            }
        }
        let close_snap = strategy.saw(day, OnBarClose);
        let close_raw = (row.total_equity * d("10000"))
            .round()
            .to_string()
            .parse::<i64>()
            .unwrap();
        assert_eq!(close_snap.account.total_equity.raw(), close_raw);
    }
    assert!(saw_profit && saw_loss);
}

#[test]
fn opening_sales_fund_opening_buys_and_intraday_sales_do_not() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let a = stock(STOCK);
    let b = stock(OTHER);
    let rows = vec![
        bar(&a, days[0], "10", "10"),
        bar(&a, days[1], "10", "12"),
        bar(&b, days[1], "9", "9"),
    ];
    let (_tmp, store) = fixture(&days, vec![a, b], rows);
    for (sale, buy_status) in [
        (market(STOCK, Side::Sell, 100), OrderStatus::Filled),
        (limit(STOCK, Side::Sell, 100, 1200), OrderStatus::Rejected),
    ] {
        let mut strategy = Script {
            orders: vec![
                (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
                (1, OnBarOpen, market(OTHER, Side::Buy, 100)),
                (1, OnBarOpen, sale),
            ],
            ..Script::default()
        };
        let result = strategy.run(
            &store,
            BacktestConfig {
                initial_cash: d("1006"),
                ..config(&days)
            },
        );
        assert_eq!(result.orders[1].status, buy_status);
        assert_eq!(result.fills[1].order_id, 3);
    }
}

#[test]
fn stock_stamp_duty_cutoff_and_etf_fee_exemptions() {
    let days = [date("2023-08-25"), date("2023-08-27"), date("2023-08-28")];
    let a = stock(STOCK);
    let b = etf();
    let rows = days
        .iter()
        .flat_map(|&day| [bar(&a, day, "10", "10"), bar(&b, day, "10", "10")])
        .collect();
    let (_tmp, store) = fixture(&days, vec![a, b], rows);
    for (stamp_duty, before, after) in [
        (StampDutyMode::Historical, "1", "0.5"),
        (StampDutyMode::Fixed(d("0.00075")), "0.75", "0.75"),
    ] {
        let mut strategy = Script {
            orders: vec![
                (0, OnBarOpen, market(STOCK, Side::Buy, 200)),
                (0, OnBarOpen, market(ETF, Side::Buy, 100)),
                (1, OnBarOpen, market(STOCK, Side::Sell, 100)),
                (2, OnBarOpen, market(STOCK, Side::Sell, 100)),
                (2, OnBarOpen, market(ETF, Side::Sell, 100)),
            ],
            ..Script::default()
        };
        let result = strategy.run(
            &store,
            BacktestConfig {
                stamp_duty,
                etf_min_commission: d("2"),
                ..config(&days)
            },
        );
        let fees: Vec<_> = result
            .fills
            .iter()
            .map(|f| (f.commission, f.stamp_duty, f.transfer_fee))
            .collect();
        assert_eq!(
            fees,
            [
                (d("5"), d("0"), d("0.02")),
                (d("2"), d("0"), d("0")),
                (d("5"), d(before), d("0.01")),
                (d("5"), d(after), d("0.01")),
                (d("2"), d("0"), d("0")),
            ]
        );
        assert_eq!(result.metrics.total_commission, d("19"));
        assert_eq!(result.metrics.total_stamp_duty, d("1.5"));
        assert_eq!(result.metrics.final_equity, d("999979.46"));
    }
}

#[derive(Default)]
struct TrackingWriter {
    bytes: Vec<u8>,
    flushes: usize,
}

impl io::Write for TrackingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.flushes += 1;
        Ok(())
    }
}

#[test]
fn every_callback_error_is_logged_and_flushed() {
    let days = [date("2024-01-04")];
    let security = stock(STOCK);
    let rows = vec![bar(&security, days[0], "10", "10")];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    for (phase, callback) in [
        (Init, "init"),
        (BeforeTrading, "on_before_trading"),
        (OnBarOpen, "on_bar_open"),
        (OnBarClose, "on_bar_close"),
        (AfterTrading, "on_after_trading"),
        (Finish, "on_finish"),
    ] {
        let mut writer = TrackingWriter::default();
        let mut strategy = Script {
            fail: Some(phase),
            ..Script::default()
        };
        let result = BacktestEngine::run_with_log_writer(
            &store,
            config(&days),
            &mut strategy,
            &BTreeMap::new(),
            Some(&mut writer),
        );
        let expected = format!("callback {callback} failed: strategy stopped");
        assert!(
            matches!(result, Err(BacktestError::StrategyError(message)) if message == expected)
        );
        assert_eq!(
            String::from_utf8(writer.bytes).unwrap(),
            format!("[{} {phase:?} ERROR] {expected}\n", days[0])
        );
        assert_eq!(writer.flushes, 1);
    }
}

#[test]
fn after_trading_submit_and_unknown_cancel_log_errors_and_pending_can_be_cancelled() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let security = stock(STOCK);
    let rows = days
        .iter()
        .map(|&day| bar(&security, day, "10", "10"))
        .collect();
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let buy = market(STOCK, Side::Buy, 100);
    let mut strategy = Script {
        orders: vec![(0, OnBarClose, buy), (0, AfterTrading, buy)],
        cancel_next: true,
        ..Script::default()
    };
    let result = strategy.run(&store, config(&days));
    assert!(result.fills.is_empty());
    assert_eq!(result.orders[0].status, OrderStatus::Cancelled);
    assert_eq!(
        strategy.saw(1, OnBarClose).today_orders[0].status,
        OrderStatus::Cancelled
    );
    assert_eq!(
        result.logs[0].format_line(),
        "[2024-01-04 AfterTrading ERROR] submit_order 600000.SH: InvalidPhase"
    );
    assert_eq!(
        result.logs[1].format_line(),
        "[2024-01-04 AfterTrading ERROR] cancel_order 0: unknown order"
    );
}

#[test]
fn one_way_bps_affects_fills_cash_budget_and_returns() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let a = stock(STOCK);
    let bars = days.map(|day| bar(&a, day, "20", "20")).to_vec();
    let (_tmp, store) = fixture(&days, vec![a], bars);
    let run = |bps, cash| {
        Script {
            orders: vec![
                (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
                (1, OnBarOpen, market(STOCK, Side::Sell, 100)),
            ],
            ..Script::default()
        }
        .run(
            &store,
            BacktestConfig {
                initial_cash: d(cash),
                commission_rate: Decimal::ZERO,
                min_commission: Decimal::ZERO,
                stamp_duty: StampDutyMode::Fixed(Decimal::ZERO),
                transfer_fee_rate: Decimal::ZERO,
                slippage_bps: d(bps),
                risk_free_rate: d("0.02"),
                ..config(&days)
            },
        )
    };
    let base = run("0", "10000");
    let slipped = run("15", "10000");
    assert_eq!(slipped.fills[0].price, d("20.03"));
    assert_eq!(slipped.fills[1].price, d("19.97"));
    assert_eq!(slipped.metrics.total_slippage_cost, d("6"));
    assert_eq!(slipped.metrics.final_equity, d("9994"));
    assert!(slipped.metrics.cagr.unwrap() < base.metrics.cagr.unwrap());
    assert_eq!(run("0", "2000").fills.len(), 2);
    assert!(run("15", "2000").fills.is_empty());
}

#[test]
fn slippage_rounds_combined_offset_and_clamps_at_price_limits() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let a = stock(STOCK);
    let b = stock(OTHER);
    let rows = vec![
        bar(&a, days[0], "5", "5"),
        bounded(bar(&b, days[0], "10.99", "11"), "9", "11"),
        bounded(bar(&a, days[1], "4.52", "4.52"), "4.50", "5.50"),
    ];
    let (_tmp, store) = fixture(&days, vec![a, b], rows);
    let mut strategy = Script {
        orders: vec![
            (0, OnBarOpen, market(STOCK, Side::Buy, 100)),
            (0, OnBarOpen, market(OTHER, Side::Buy, 100)),
            (1, OnBarOpen, market(STOCK, Side::Sell, 100)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            slippage_bps: Decimal::from(10),
            slippage_ticks: 2,
            ..config(&days)
        },
    );
    let costs: Vec<_> = result
        .fills
        .iter()
        .map(|fill| (fill.price, fill.slippage_cost))
        .collect();
    assert_eq!(
        costs,
        [(d("5.03"), d("3")), (d("11"), d("1")), (d("4.50"), d("2"))]
    );
    assert_eq!(result.metrics.total_slippage_cost, d("6"));
}

#[test]
fn report_exports_exact_money_quoted_tags_and_metric_dates() {
    let days = [date("2024-01-04")];
    let security = stock(STOCK);
    let rows = vec![bar(&security, days[0], "10", "10")];
    let (tmp, store) = fixture(&days, vec![security], rows);
    let mut strategy = Script {
        orders: vec![(
            0,
            OnBarOpen,
            market(STOCK, Side::Buy, 100).with_tag("a,\"b\"\nnext"),
        )],
        ..Script::default()
    };
    let params = BTreeMap::from([("window".into(), "10".into())]);
    let result = BacktestEngine::run(&store, config(&days), &mut strategy, &params).unwrap();
    let dir = tmp.path().join("nested").join("report");
    export_report_dir(&result, &dir).unwrap();
    let read = |name| fs::read_to_string(dir.join(name)).unwrap();
    let summary: serde_json::Value = serde_json::from_str(&read("summary.json")).unwrap();
    assert_eq!(summary["strategy_meta"]["name"], "script");
    assert_eq!(summary["params"]["window"], "10");
    assert_eq!(summary["config"]["initial_cash"], "1000000");
    assert_eq!(summary["metrics"]["start_date"], "2024-01-04");
    assert_eq!(summary["metrics"]["yearly"][0]["year"], 2024);
    let metrics: BacktestMetrics = serde_json::from_value(summary["metrics"].clone()).unwrap();
    assert_eq!(metrics.final_equity, result.metrics.final_equity);
    assert_eq!(metrics.max_drawdown_recovery_date, None);
    assert!(read("equity.csv").contains("2024-01-04,998994.9900,1000.0000,999994.9900"));
    assert!(
        read("trades.csv").contains(
            "1,2024-01-04,600000.SH,Buy,100,10.0000,1000.0000,5.0000,0.0000,0.0100,0.0000"
        )
    );
    assert!(read("orders.csv").ends_with(",Filled,None,\"a,\"\"b\"\"\nnext\"\n"));
    assert!(
        read("positions.csv").contains("600000.SH,100,0,100,0,10.0501,10.0000,1000.0000,-5.0100")
    );
    let text = render_text_report(&result);
    for entry in [
        "script v1",
        "Trades and costs",
        "Annualized",
        "Suspended",
        "2024",
    ] {
        assert!(text.contains(entry));
    }
}

#[test]
fn closed_trade_pnl_and_yearly_metrics_use_ledger_cost_and_carry_equity() {
    let days = [date("2023-12-28"), date("2023-12-29"), date("2024-01-02")];
    let security = stock(STOCK);
    let rows = vec![
        bar(&security, days[0], "10", "10"),
        bar(&security, days[1], "14", "14"),
        bar(&security, days[2], "8", "8"),
    ];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let mut strategy = Script {
        orders: vec![
            (0, OnBarOpen, market(STOCK, Side::Buy, 200)),
            (1, OnBarOpen, market(STOCK, Side::Sell, 100)),
            (1, OnBarClose, market(STOCK, Side::Sell, 100)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            initial_cash: d("10000"),
            min_commission: Decimal::ZERO,
            commission_rate: Decimal::ZERO,
            transfer_fee_rate: Decimal::ZERO,
            stamp_duty: StampDutyMode::Fixed(Decimal::ZERO),
            ..config(&days)
        },
    );
    let m = result.metrics;
    assert_eq!(m.final_equity, d("10200"));
    assert_eq!(m.closed_trades, 2);
    assert_eq!(m.trade_win_rate.map(f64::to_bits), Some(0.5_f64.to_bits()));
    assert_eq!(
        m.profit_loss_ratio.map(f64::to_bits),
        Some(2.0_f64.to_bits())
    );
    assert_eq!(m.yearly.len(), 2);
    let prior = &m.yearly[0];
    let current = &m.yearly[1];
    assert_eq!(
        (
            prior.year,
            prior.trading_days,
            prior.total_fills,
            prior.closed_trades
        ),
        (2023, 2, 2, 1)
    );
    assert_eq!(
        (
            current.year,
            current.trading_days,
            current.total_fills,
            current.closed_trades
        ),
        (2024, 1, 1, 1)
    );
    assert_eq!(current.initial_cash, prior.final_equity);
    assert_eq!(current.initial_cash, d("10800"));
    assert_eq!(current.max_drawdown_peak_date, Some(days[1]));
    assert_eq!(current.max_drawdown_trough_date, Some(days[2]));
}

#[test]
fn odd_lot_requires_full_exit_and_volume_capped_sell_rejects_sub_lot() {
    let days = [date("2024-01-04"), date("2024-01-05"), date("2024-01-08")];
    let security = etf();
    let mut second = bar(&security, days[1], "10", "10");
    second.volume = 500;
    let rows = vec![
        bar(&security, days[0], "10", "10"),
        second,
        bar(&security, days[2], "10", "10"),
    ];
    let (_tmp, store) = fixture(&days, vec![security], rows);
    let mut strategy = Script {
        orders: vec![
            (0, OnBarOpen, market(ETF, Side::Buy, 200)),
            (1, OnBarOpen, market(ETF, Side::Sell, 200)),
            (2, OnBarOpen, market(ETF, Side::Sell, 50)),
            (2, OnBarOpen, market(ETF, Side::Sell, 200)),
        ],
        ..Script::default()
    };
    let result = strategy.run(
        &store,
        BacktestConfig {
            max_volume_ratio: d("0.1"),
            ..config(&days)
        },
    );
    assert_eq!(result.orders[1].filled_qty, 0);
    assert_eq!(result.orders[1].status, OrderStatus::Rejected);
    assert_eq!(result.orders[1].reject_reason, RejectReason::ZeroVolume);
    assert_eq!(result.orders[2].reject_reason, RejectReason::InvalidLotSize);
    assert_eq!(result.orders[3].filled_qty, 200);
    assert!(result.final_positions.is_empty());
}

#[test]
fn benchmark_from_data_store_uses_first_days_previous_close() {
    let days = [date("2024-01-04"), date("2024-01-05")];
    let security = stock(STOCK);
    let index = SecurityInfo::index(
        "000300.SH".parse().unwrap(),
        "benchmark",
        CALENDAR_START_DATE,
        None,
    )
    .unwrap();
    let index_id = index.security_id;
    let rows = days
        .iter()
        .map(|&day| bar(&security, day, "10", "10"))
        .collect();
    let (_tmp, store) = fixture(&days, vec![security, index], rows);
    let bars = days
        .into_iter()
        .zip([(100, 110), (110, 90)])
        .map(|(trade_date, (pre, close))| qsuite_core::IndexDailyBar {
            index_id,
            trade_date,
            pre_close: Decimal::from(pre),
            open: Decimal::from(close),
            high: Decimal::from(close),
            low: Decimal::from(close),
            close: Decimal::from(close),
            volume: 0,
            amount: Decimal::ZERO,
        })
        .collect::<Vec<_>>();
    let member =
        qsuite_core::IndexConstituent::new(index_id, STOCK.parse().unwrap(), days[0], None)
            .unwrap();
    store.publish_index_tables(&bars, &[member]).unwrap();
    let result = Script::default().run(
        &store,
        BacktestConfig {
            benchmark: Some(index_id),
            ..config(&days)
        },
    );
    assert_eq!(result.equity_curve[0].benchmark_close, Some(d("110")));
    assert_eq!(
        result.equity_curve[0].benchmark_nav.map(f64::to_bits),
        Some(1.1_f64.to_bits())
    );
    assert_eq!(
        result.metrics.benchmark_total_return.map(f64::to_bits),
        Some((-0.1_f64).to_bits())
    );
    assert_eq!(
        result.metrics.excess_return.map(f64::to_bits),
        Some(0.1_f64.to_bits())
    );
}

#[test]
fn tranche_rebalancer_zero_insufficient_cash_under_full_rotation_and_limits() {
    use qsuite_strategy_sdk::{
        BarOpenContext, BaseContext, NoParams, RebalancePolicy, TradingContext, TrancheBook,
        TrancheWarmupMode,
    };

    struct RotatingTrancheStrategy {
        book: TrancheBook,
    }
    impl Strategy for RotatingTrancheStrategy {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "rotating_tranche".into(),
                version: "0.1.0".into(),
                description: "full-position high-turnover rotation with limits and fees".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let day = ctx.trade_day_index();
            let mut target = BTreeMap::new();
            // Rotate 100% between two disjoint pairs every day (maximum turnover).
            if day.is_multiple_of(2) {
                target.insert(Symbol::from_str("600000.SH"), 5_000);
                target.insert(Symbol::from_str("600001.SH"), 5_000);
            } else {
                target.insert(Symbol::from_str("600002.SH"), 5_000);
                target.insert(Symbol::from_str("600003.SH"), 5_000);
            }
            self.book.push_tranche(target)?;
            let blended = self.book.target_weights_bps();
            let policy = RebalancePolicy::default()
                .with_deadband_bps(25)
                .with_max_total_weight_bps(9_900)
                .with_cost_buffer_bps(60)
                .with_tag("rot");
            let _report = ctx.rebalance_target_weights_bps(&blended, &policy)?;
            Ok(())
        }
    }

    let codes = ["600000.SH", "600001.SH", "600002.SH", "600003.SH"];
    let secs: Vec<_> = codes.iter().map(|c| stock(c)).collect();
    let days = [
        date("2024-01-02"),
        date("2024-01-03"),
        date("2024-01-04"),
        date("2024-01-05"),
        date("2024-01-08"),
        date("2024-01-09"),
    ];
    let mut rows = Vec::new();
    for (i, sec) in secs.iter().enumerate() {
        for (d_idx, &day) in days.iter().enumerate() {
            let base_px = 10 + i as i32 * 2 + (d_idx % 2) as i32;
            let open = base_px.to_string();
            let close = (base_px + 1).to_string();
            let mut r = bar(sec, day, &open, &close);
            // Force one-word limit-down on 600000.SH on day 3.
            if i == 0 && d_idx == 3 {
                r = bounded(r, &open, &format!("{}", base_px + 2));
                r.close = d(&open);
                r.high = d(&open);
                r.low = d(&open);
            }
            rows.push(r);
        }
    }
    let (_tmp, store) = fixture(&days, secs, rows);
    let mut cfg = config(&days);
    cfg.initial_cash = d("50000"); // Small enough that min_commission=5 CNY matters!
    cfg.commission_rate = d("0.0003");
    cfg.min_commission = d("5");
    cfg.slippage_bps = d("10");
    cfg.stamp_duty = StampDutyMode::Historical;
    let mut strategy = RotatingTrancheStrategy {
        book: TrancheBook::with_warmup_mode(2, TrancheWarmupMode::Immediate),
    };
    let result = BacktestEngine::run(&store, cfg, &mut strategy, &BTreeMap::new()).unwrap();
    let insufficient_cash = result
        .metrics
        .reject_stats
        .count(RejectReason::InsufficientCash);
    assert_eq!(
        insufficient_cash, 0,
        "unexpected InsufficientCash rejects: {:?}",
        result.orders
    );
    assert!(
        result.orders.iter().any(|o| o.filled_qty > 0),
        "expected filled rotation orders"
    );
}

#[test]
fn three_pass_executor_rotates_staggered_stocks_and_safe_haven_etf_zero_insufficient_cash() {
    use qsuite_strategy_sdk::{
        ABI_VERSION, BarOpenContext, BaseContext, Deadband, LockedPositions, NoParams, PoolFilter,
        SecurityType, StaggeredWeightBook, ThreePassExecutor, TopKBufferConfig, TrancheWarmupMode,
        WeightAllocator, select_topk_with_buffer,
    };

    assert_eq!(ABI_VERSION, 6);

    struct StockAndEtfStrategy {
        book: StaggeredWeightBook,
    }
    impl Strategy for StockAndEtfStrategy {
        type Params = NoParams;

        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "stock_and_etf_portfolio".into(),
                version: "0.1.0".into(),
                description: "Staggered stock sleeve + non-staggered ETF safe haven".into(),
            }
        }

        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let day = ctx.trade_day_index();
            let s0 = Symbol::from_str("600000.SH");
            let s1 = Symbol::from_str("600001.SH");
            let s2 = Symbol::from_str("600002.SH");
            let safe_etf = Symbol::from_str("510300.SH");

            let locked = LockedPositions::scan(ctx, Some(SecurityType::Stock))?;
            let slot_held = self.book.current_slot_symbols();
            let ranked = if day.is_multiple_of(2) {
                vec![s0, s1, s2]
            } else {
                vec![s2, s1, s0]
            };
            let filter = PoolFilter::default()
                .with_min_list_days(0)
                .with_exclude_star(true);
            let sel = select_topk_with_buffer(
                ctx,
                &ranked,
                &slot_held,
                &locked.locked,
                &locked.locked_sector_counts,
                &filter,
                &TopKBufferConfig::new(2, 2, 100),
            )?;
            let stock_budget = if day < 2 { 7_000 } else { 4_000 };
            let etf_budget = if day < 2 { 2_500 } else { 5_500 };
            let tranche =
                WeightAllocator::equal().allocate_bps(ctx, &sel.selected, stock_budget)?;
            self.book.push_tranche(tranche)?;
            let stocks = self.book.target_weights_bps_with_locked(
                &locked.locked,
                locked.locked_bps,
                stock_budget,
            );
            let etfs = BTreeMap::from([(safe_etf, etf_budget)]);
            let exec = ThreePassExecutor::new()
                .with_stock_deadband(Deadband::RelativePct(10))
                .with_etf_deadband(Deadband::Bps(50))
                .with_max_total_weight_bps(9_900)
                .with_cost_buffer_bps(60)
                .with_tag("stk_etf");
            let _report = exec.execute_with_etf(ctx, &stocks, &etfs, locked.locked_bps)?;
            Ok(())
        }
    }

    let s0 = stock("600000.SH");
    let s1 = stock("600001.SH");
    let s2 = stock("600002.SH");
    let safe_etf = etf();
    let secs = vec![s0.clone(), s1.clone(), s2.clone(), safe_etf.clone()];
    let days = [
        date("2024-01-02"),
        date("2024-01-03"),
        date("2024-01-04"),
        date("2024-01-05"),
    ];
    let mut rows = Vec::new();
    for (idx, sec) in secs.iter().enumerate() {
        for (d_idx, &day) in days.iter().enumerate() {
            let px = if idx == 3 {
                "4.000".to_owned()
            } else {
                format!("{}", 10 + idx + (d_idx % 2))
            };
            rows.push(bar(sec, day, &px, &px));
        }
    }
    let (_tmp, store) = fixture(&days, secs, rows);
    let mut cfg = config(&days);
    cfg.initial_cash = d("200000");
    cfg.commission_rate = d("0.0003");
    cfg.min_commission = d("5");
    cfg.slippage_bps = d("10");
    cfg.stamp_duty = StampDutyMode::Historical;
    let mut strategy = StockAndEtfStrategy {
        book: StaggeredWeightBook::with_warmup_mode(2, TrancheWarmupMode::Immediate),
    };
    let result = BacktestEngine::run(&store, cfg, &mut strategy, &BTreeMap::new()).unwrap();
    assert_eq!(
        result
            .metrics
            .reject_stats
            .count(RejectReason::InsufficientCash),
        0,
        "unexpected InsufficientCash rejects: {:?}",
        result.orders
    );
    assert!(
        result
            .orders
            .iter()
            .any(|o| o.symbol == Symbol::from_str(ETF) && o.filled_qty > 0),
        "expected safe-haven ETF fill"
    );
    assert!(
        result
            .orders
            .iter()
            .any(|o| o.symbol == Symbol::from_str(STOCK) && o.filled_qty > 0),
        "expected stock sleeve fill"
    );
}

#[test]
fn stock_realized_pnl_closes_nav_across_scale_in_partial_sell_corp_action_and_full_exit() {
    use qsuite_backtest::DividendTaxMode;
    use qsuite_backtest_types::BacktestRunInput;
    use qsuite_core::{ActionKind, CorporateAction};
    use qsuite_strategy_sdk::{
        BarCloseContext, BarOpenContext, BaseContext, Money, NoParams, TradingContext,
    };

    let days = [
        date("2024-01-02"),
        date("2024-01-03"),
        date("2024-01-04"),
        date("2024-01-05"),
        date("2024-01-08"),
    ];
    let sec = stock(STOCK);
    let rows = vec![
        bar(&sec, days[0], "10.00", "10.00"),
        bar(&sec, days[1], "12.00", "12.00"),
        // Ex-dividend 0.50/share + 10-for-10 bonus (share_multiplier = 2.0) on day 2
        bar(&sec, days[2], "5.75", "6.10"),
        bar(&sec, days[3], "6.50", "6.60"),
        bar(&sec, days[4], "7.00", "7.00"),
    ];
    let tmp = TempDir::new().unwrap();
    let store = DataStore::new(tmp.path());
    let calendar = TradingCalendar::new(
        std::iter::once(CALENDAR_START_DATE)
            .chain(days.iter().copied())
            .collect(),
    )
    .unwrap();
    store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_security_info(std::slice::from_ref(&sec))
        .unwrap();
    let actions = vec![CorporateAction {
        security_id: sec.security_id,
        ex_date: days[2],
        cash_dividend_per_unit: d("0.50"),
        share_multiplier: d("2.0"),
        rights_ratio: Decimal::ZERO,
        rights_price: Decimal::ZERO,
        cum_adj_factor: d("2.1"),
        action_kind: ActionKind::Ordinary,
    }];
    store
        .publish_market_tables(&actions, &BTreeMap::from([(2024, rows)]), true)
        .unwrap();

    #[derive(Default)]
    struct ScaleStrategy {
        seen_fill_views: Vec<(Side, Money)>,
        day3_equity: Option<Decimal>,
        day3_upnl: Option<Decimal>,
    }
    impl Strategy for ScaleStrategy {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "stock_pnl_closure".into(),
                version: "1".into(),
                description: "test stock realized_pnl closure".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            match ctx.trade_day_index() {
                0 => {
                    ctx.submit_order(&market(STOCK, Side::Buy, 200))?;
                }
                1 => {
                    ctx.submit_order(&market(STOCK, Side::Buy, 300))?;
                }
                3 => {
                    // After 2x bonus, holding 1000 shares; partially sell 300.
                    ctx.submit_order(&market(STOCK, Side::Sell, 300))?;
                }
                4 => {
                    // Close remaining 700 shares.
                    ctx.submit_order(&market(STOCK, Side::Sell, 700))?;
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            for f in ctx.today_fills() {
                self.seen_fill_views.push((f.side, f.realized_pnl));
            }
            if ctx.trade_day_index() == 3 {
                let acc = ctx.account();
                self.day3_equity = Some(Decimal::new(acc.total_equity.raw(), 4));
                self.day3_upnl = Some(Decimal::new(acc.unrealized_pnl.raw(), 4));
            }
            Ok(())
        }
    }

    let mut cfg = config(&days);
    cfg.initial_cash = d("100000");
    cfg.commission_rate = d("0.00025");
    cfg.min_commission = d("5");
    cfg.transfer_fee_rate = d("0.00001");
    cfg.slippage_bps = d("10");
    cfg.stamp_duty = StampDutyMode::Historical;
    cfg.dividend_tax = DividendTaxMode::Statutory;

    let mut strat = ScaleStrategy::default();
    let result = BacktestEngine::run(&store, cfg, &mut strat, &BTreeMap::new()).unwrap();
    assert_eq!(result.fills.len(), 4);
    assert_eq!(strat.seen_fill_views.len(), 4);

    // Buys emit None (and FillView Money::NONE); Sells emit Some(pnl) matching FillView.
    for (fill, &(side, view_pnl)) in result.fills.iter().zip(&strat.seen_fill_views) {
        assert_eq!(fill.side, side);
        match fill.side {
            Side::Buy => {
                assert_eq!(fill.realized_pnl, None);
                assert!(view_pnl.is_none());
            }
            Side::Sell => {
                let pnl = fill
                    .realized_pnl
                    .expect("sell fill must carry realized_pnl");
                assert!(!view_pnl.is_none());
                assert_eq!(Decimal::new(view_pnl.raw(), 4), pnl);
            }
        }
    }

    // Intermediate open-position closure on day 3: realized_pnl(day3 sell) + upnl(day3) == Δ NAV(day3).
    let day3_realized = result.fills[2].realized_pnl.unwrap();
    assert_eq!(
        day3_realized + strat.day3_upnl.unwrap(),
        strat.day3_equity.unwrap() - result.config.initial_cash
    );

    // Full exit exact closure on day 4: Σ trade.realized_pnl == final_equity - initial_cash.
    assert!(result.final_positions.is_empty());
    let sum_realized: Decimal = result.fills.iter().filter_map(|f| f.realized_pnl).sum();
    assert_eq!(
        sum_realized,
        result.metrics.final_equity - result.config.initial_cash
    );

    // BacktestRunInput preserves None on buys and exact Decimal on sells.
    let wire = BacktestRunInput::from(&result);
    assert_eq!(wire.trades.len(), 4);
    assert_eq!(wire.trades[0].realized_pnl, None);
    assert_eq!(wire.trades[1].realized_pnl, None);
    assert_eq!(wire.trades[2].realized_pnl, result.fills[2].realized_pnl);
    assert_eq!(wire.trades[3].realized_pnl, result.fills[3].realized_pnl);

    // Offline trades.csv includes realized_pnl column (empty on buys, 4dp on sells).
    let out = tmp.path().join("report_pnl");
    export_report_dir(&result, &out).unwrap();
    let csv = fs::read_to_string(out.join("trades.csv")).unwrap();
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines[0],
        "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost,realized_pnl"
    );
    assert!(lines[1].ends_with(','));
    assert!(lines[2].ends_with(','));
    assert!(lines[3].ends_with(&format!(",{:.4}", result.fills[2].realized_pnl.unwrap())));
    assert!(lines[4].ends_with(&format!(",{:.4}", result.fills[3].realized_pnl.unwrap())));
}

#[test]
fn breakeven_close_emits_some_zero_distinct_from_open_none() {
    use qsuite_backtest_types::BacktestRunInput;
    use qsuite_strategy_sdk::{
        BarCloseContext, BarOpenContext, BaseContext, Money, NoParams, TradingContext,
    };

    let days = [date("2024-01-02"), date("2024-01-03")];
    let sec = etf();
    let rows = vec![
        bar(&sec, days[0], "4.000", "4.000"),
        bar(&sec, days[1], "4.000", "4.000"),
    ];
    let (tmp, store) = fixture(&days, vec![sec], rows);

    #[derive(Default)]
    struct BreakevenStrat {
        views: Vec<(Side, Money)>,
    }
    impl Strategy for BreakevenStrat {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "breakeven".into(),
                version: "1".into(),
                description: "breakeven close test".into(),
            }
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            match ctx.trade_day_index() {
                0 => {
                    ctx.submit_order(&market(ETF, Side::Buy, 100))?;
                }
                1 => {
                    ctx.submit_order(&market(ETF, Side::Sell, 100))?;
                }
                _ => {}
            }
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            for f in ctx.today_fills() {
                self.views.push((f.side, f.realized_pnl));
            }
            Ok(())
        }
    }

    let mut cfg = config(&days);
    cfg.commission_rate = Decimal::ZERO;
    cfg.min_commission = Decimal::ZERO;
    cfg.etf_min_commission = Decimal::ZERO;
    cfg.transfer_fee_rate = Decimal::ZERO;
    cfg.slippage_bps = Decimal::ZERO;
    let mut strat = BreakevenStrat::default();
    let result = BacktestEngine::run(&store, cfg, &mut strat, &BTreeMap::new()).unwrap();
    assert_eq!(result.fills.len(), 2);
    assert_eq!(result.fills[0].realized_pnl, None);
    assert_eq!(result.fills[1].realized_pnl, Some(Decimal::ZERO));
    assert!(strat.views[0].1.is_none());
    assert!(!strat.views[1].1.is_none());
    assert_eq!(strat.views[1].1.raw(), 0);

    let wire = BacktestRunInput::from(&result);
    assert_eq!(wire.trades[0].realized_pnl, None);
    assert_eq!(wire.trades[1].realized_pnl, Some(Decimal::ZERO));

    let out = tmp.path().join("breakeven_report");
    export_report_dir(&result, &out).unwrap();
    let csv = fs::read_to_string(out.join("trades.csv")).unwrap();
    let lines: Vec<&str> = csv.lines().collect();
    assert!(lines[1].ends_with(','));
    assert!(lines[2].ends_with(",0.0000"));
}
