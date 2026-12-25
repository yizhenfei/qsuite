use super::*;
use std::{
    collections::{BTreeMap, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    mem::{align_of, size_of},
    ptr,
    sync::atomic::{AtomicUsize, Ordering},
};

fn symbol() -> Symbol {
    Symbol::from_str("600000.SH")
}

fn perp_symbol() -> Symbol {
    Symbol::from_str("BTCUSDT-PERP.BINANCE")
}

fn hash_of<T: Hash>(value: &T) -> u64 {
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

#[test]
fn symbol_inline_ascii_and_checked_parsing() {
    let sym = symbol();
    let mut expected = [0u8; 24];
    expected[..9].copy_from_slice(b"600000.SH");
    assert_eq!(sym.bytes, expected);
    assert_eq!(sym.len, 9);
    assert_eq!(sym.as_str(), "600000.SH");
    assert_eq!(sym.to_string(), "600000.SH");
    assert_eq!(format!("{sym:?}"), r#"Symbol("600000.SH")"#);
    assert_eq!("600000.SH".parse(), Ok(sym));
    let perp = perp_symbol();
    assert_eq!(perp.len, 20);
    assert_eq!(perp.as_str(), "BTCUSDT-PERP.BINANCE");
    assert_eq!(Symbol::parse("ABCDEFGHIJKLMNOPQRSTUVWX").unwrap().len, 24);
    for invalid in ["", "ABCDEFGHIJKLMNOPQRSTUVWXY", "股票", "SH\0", "SH A"] {
        assert_eq!(Symbol::parse(invalid), None);
        assert!(invalid.parse::<Symbol>().is_err());
    }
    assert_eq!(Symbol { len: 25, ..sym }.as_str(), "");
    assert_eq!(
        Symbol {
            bytes: [0xff; 24],
            ..sym
        }
        .as_str(),
        ""
    );
}

#[test]
fn abi_v3_fixed_point_sizes_currency_safety_and_cross_scale_math() {
    assert_eq!(ABI_VERSION, 6);
    assert_eq!(size_of::<Money>(), 16);
    assert_eq!(align_of::<Money>(), 8);
    assert_eq!(size_of::<Price>(), 16);
    assert_eq!(align_of::<Price>(), 8);
    assert_eq!(size_of::<Qty>(), 16);
    assert_eq!(align_of::<Qty>(), 8);

    // Cross-scale equality & hash consistency
    let a = Money::from_decimal_str("100.5", Currency::Usdt, 2).unwrap();
    let b = Money::usdt_str("100.5000").unwrap();
    assert_eq!(a, b);
    assert_eq!(hash_of(&a), hash_of(&b));
    assert_eq!(b.to_string(), "100.5000 USDT");
    assert_eq!(Money::NONE.to_string(), "NONE");

    // Cross-currency isolation
    let cny = Money::cny_str("100.50").unwrap();
    assert_ne!(cny, b);
    assert!(matches!(
        cny.checked_add(b),
        Err(SdkError::CurrencyMismatch {
            lhs: Currency::Cny,
            rhs: Currency::Usdt
        })
    ));
    assert!(matches!(
        cny.checked_sub(b),
        Err(SdkError::CurrencyMismatch { .. })
    ));
    assert!(matches!(
        cny.checked_cmp(b),
        Err(SdkError::CurrencyMismatch { .. })
    ));

    // Price rounding & cross-currency tick rejection
    let px = Price::usdt_str("104250.56").unwrap();
    let tick = Price::usdt_str("0.1").unwrap();
    assert_eq!(
        px.round_to_tick(tick).unwrap(),
        Price::usdt_str("104250.6").unwrap()
    );
    assert!(matches!(
        px.round_to_tick(Price::cny_str("0.01").unwrap()),
        Err(SdkError::CurrencyMismatch { .. })
    ));

    // notional & affordable_qty
    let qty = Qty::from_decimal_str("0.025", 8).unwrap();
    assert_eq!(qty.to_string(), "0.02500000");
    let notional = px.notional(qty).unwrap();
    assert_eq!(notional.currency, Currency::Usdt);
    assert_eq!(notional, Money::usdt_str("2606.2640").unwrap());

    let budget = Money::usdt_str("5000").unwrap();
    let step = Qty::from_decimal_str("0.001", 8).unwrap();
    let affordable = budget
        .affordable_qty(Price::usdt_str("100000").unwrap(), step)
        .unwrap();
    assert_eq!(affordable, Qty::from_decimal_str("0.050", 8).unwrap());
    assert!(matches!(
        Money::cny_str("5000")
            .unwrap()
            .affordable_qty(Price::usdt_str("100000").unwrap(), step),
        Err(SdkError::CurrencyMismatch { .. })
    ));

    // StopMarket & flags
    let req = OrderRequest::new(
        perp_symbol(),
        Side::Sell,
        qty,
        OrderType::StopMarket { trigger_price: px },
    )
    .with_reduce_only(true)
    .with_post_only(false)
    .with_tag("sl");
    assert_eq!(req.order_kind, OrderKind::StopMarket);
    assert_eq!(req.limit_price, px);
    assert!(req.reduce_only);
    assert!(!req.post_only);
    assert_eq!(req.tag_str(), "sl");
}

#[test]
fn date_epoch_and_calendar_validation() {
    assert_eq!(DateInt::from_ymd(1970, 1, 1), Some(DateInt(0)));
    assert_eq!(DateInt::from_ymd(1969, 12, 31), Some(DateInt(-1)));
    assert_eq!(DateInt::from_ymd(1970, 1, 2), Some(DateInt(1)));
    let leap = DateInt::from_ymd(2000, 2, 29).unwrap();
    assert_eq!(leap.0, 11_016);
    assert_eq!(leap.to_ymd(), (2000, 2, 29));
    assert_eq!(leap.format_iso(), "2000-02-29");
    for (year, month, day) in [(1900, 2, 29), (2024, 4, 31), (2024, 0, 1), (2024, 1, 0)] {
        assert_eq!(DateInt::from_ymd(year, month, day), None);
    }
}

#[test]
fn date_ymd_roundtrip_across_eras_and_offset_limits() {
    for offset in [
        i32::MIN + 1,
        -865_626,
        -719_469,
        -719_468,
        -1,
        0,
        1,
        19_782,
        i32::MAX,
    ] {
        let date = DateInt(offset);
        let (year, month, day) = date.to_ymd();
        assert_eq!(DateInt::from_ymd(year, month, day), Some(date));
    }
    assert!(DateInt::from_ymd(i32::MAX, 12, 31).is_none());
    assert_eq!(
        DateInt::from_ymd(-1, 1, 1).unwrap().format_iso(),
        "-0001-01-01"
    );
    assert!(DateInt(DATE_NONE).is_none());
    assert_eq!(DateInt(DATE_NONE).format_iso(), "");
}

#[test]
fn fixed_point_conversions_and_tick_rounding() {
    assert_eq!(Price::cny_yuan(12).raw(), 120_000);
    assert_eq!(Money::cny_yuan(-7).raw(), -70_000);
    assert_eq!(
        Price::cny_raw(123_400).to_f64().to_bits(),
        12.34_f64.to_bits()
    );
    assert!(Money::cny_yuan(i64::MAX).is_none());

    let tick = Price::cny_raw(100);
    for (raw, expected) in [
        (0, 0),
        (100, 100),
        (149, 100),
        (150, 200),
        (-149, -100),
        (-150, -200),
    ] {
        assert_eq!(
            Price::cny_raw(raw).round_to_tick(tick).unwrap(),
            Price::cny_raw(expected)
        );
    }
    assert_eq!(
        Price::cny_raw(7).round_to_tick(Price::cny_raw(3)).unwrap(),
        Price::cny_raw(6)
    );
    assert_eq!(
        Price::cny_raw(8).round_to_tick(Price::cny_raw(3)).unwrap(),
        Price::cny_raw(9)
    );
    assert!(Price::NONE.round_to_tick(tick).is_err());
    assert!(
        Price::cny_raw(100)
            .round_to_tick(Price::cny_raw(0))
            .is_err()
    );
    assert!(
        Price::cny_raw(i64::MAX)
            .round_to_tick(Price::cny_raw(10))
            .is_err()
    );
}

#[test]
fn buy_quantity_obeys_minimum_and_step() {
    let s = Qty::shares;
    assert_eq!(round_buy_qty(s(99), s(100), s(100)), s(0));
    assert_eq!(round_buy_qty(s(100), s(100), s(100)), s(100));
    assert_eq!(round_buy_qty(s(299), s(100), s(100)), s(200));
    assert_eq!(round_buy_qty(s(199), s(200), s(1)), s(0));
    assert_eq!(round_buy_qty(s(203), s(200), s(1)), s(203));
    assert_eq!(round_buy_qty(s(23), s(12), s(5)), s(22));
    assert_eq!(round_buy_qty(s(-10), s(100), s(100)), s(0));
    assert_eq!(round_buy_qty(s(100), s(100), s(0)), s(0));
    assert_eq!(round_buy_qty(s(i64::MAX), s(1), s(i64::MAX)), s(1));
    // Fractional crypto quantities
    assert_eq!(
        round_buy_qty(
            Qty::from_decimal_str("0.0257", 8).unwrap(),
            Qty::from_decimal_str("0.001", 8).unwrap(),
            Qty::from_decimal_str("0.001", 8).unwrap(),
        ),
        Qty::from_decimal_str("0.025", 8).unwrap()
    );
}

struct TestContext {
    universe: [Symbol; 1],
    security: Option<SecurityInfoView>,
    bars: [BarView; 1],
    positions: [PositionView; 1],
    history: [HistoryBar; 1],
    orders: Vec<OrderView>,
    fills: Vec<FillView>,
    factors: [FactorView; 1],
    equity: Money,
    reject_submit: bool,
    requests: Vec<OrderRequest>,
    cancelled: Vec<OrderId>,
    logs: Vec<(LogLevel, String)>,
}

impl Default for TestContext {
    fn default() -> Self {
        let symbol = symbol();
        Self {
            universe: [symbol],
            security: Some(SecurityInfoView {
                symbol,
                security_type: SecurityType::Stock,
                exchange: Exchange::Sse,
                board: Board::Main,
                quote_currency: Currency::Cny,
                list_date: DateInt(0),
                delist_date: DateInt(DATE_NONE),
                tick_size: Price::cny_raw(100),
                min_order_qty: Qty::shares(100),
                order_qty_step: Qty::shares(100),
                settlement_cycle: SettlementCycle::T1,
                fee_type: FeeType::Stock,
            }),
            bars: [BarView {
                unit_nav: Price::NONE,
                symbol,
                trade_date: DateInt(10),
                time_ms: 864_000_000,
                pre_close: Price::cny_yuan(4),
                open: Price::cny_yuan(8),
                high: Price::NONE,
                low: Price::NONE,
                close: Price::cny_yuan(10),
                volume: Qty::NONE,
                amount: Money::NONE,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Price::NONE,
                limit_down: Price::NONE,
            }],
            positions: [PositionView {
                symbol,
                total_qty: Qty::ZERO,
                sellable_qty: Qty::ZERO,
                today_bought_qty: Qty::ZERO,
                frozen_sell_qty: Qty::ZERO,
                avg_cost: Price::NONE,
                last_price: Price::NONE,
                market_value: Money::zero(Currency::Cny, 4),
                unrealized_pnl: Money::zero(Currency::Cny, 4),
            }],
            history: [HistoryBar {
                unit_nav: Price::NONE,
                trade_date: DateInt(9),
                time_ms: 777_600_000,
                pre_close: Price::cny_yuan(3),
                open: Price::cny_yuan(3),
                high: Price::cny_yuan(4),
                low: Price::cny_yuan(3),
                close: Price::cny_yuan(4),
                volume: Qty::shares(100),
                amount: Money::cny_yuan(400),
                trade_status: TradeStatus::Trading,
            }],
            orders: Vec::new(),
            fills: Vec::new(),
            factors: [FactorView {
                symbol,
                value: 0.75,
            }],
            equity: Money::cny_yuan(10_000),
            reject_submit: false,
            requests: Vec::new(),
            cancelled: Vec::new(),
            logs: Vec::new(),
        }
    }
}

impl StrategyContext for TestContext {
    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
        self.factors(name)
            .iter()
            .find(|entry| entry.symbol == symbol)
            .map(|entry| entry.value)
    }
    fn factors(&self, name: &str) -> &[FactorView] {
        if name == "动量" { &self.factors } else { &[] }
    }
    fn current_date(&self) -> DateInt {
        DateInt(10)
    }
    fn current_time_ms(&self) -> i64 {
        864_000_000
    }
    fn bar_interval(&self) -> BarIntervalView {
        BarIntervalView::D1
    }
    fn trading_phase(&self) -> TradingPhase {
        TradingPhase::OnBarClose
    }
    fn trade_day_index(&self) -> usize {
        5
    }
    fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
        (offset == 1).then_some(DateInt(9))
    }
    fn is_month_start(&self) -> bool {
        false
    }
    fn is_month_end(&self) -> bool {
        true
    }
    fn is_week_start(&self) -> bool {
        false
    }
    fn is_week_end(&self) -> bool {
        true
    }
    fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
        self.security.filter(|info| info.symbol == symbol)
    }
    fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
        if filter.security_type_mask & SecurityType::Stock as u8 != 0 {
            &self.universe
        } else {
            &[]
        }
    }
    fn index_constituents(&self, _: Symbol) -> &[Symbol] {
        &self.universe
    }
    fn industry(&self, _: Symbol) -> Option<IndustryView> {
        None
    }
    fn ownership(&self, symbol: Symbol) -> Option<OwnershipType> {
        (symbol == self.universe[0]).then_some(OwnershipType::CentralSoe)
    }
    fn share_capital(&self, _: Symbol) -> Option<ShareCapitalView> {
        None
    }
    fn bar(&self, symbol: Symbol) -> Option<BarView> {
        self.bars.iter().find(|bar| bar.symbol == symbol).copied()
    }
    fn all_bars(&self, _: &SecurityFilter) -> &[BarView] {
        &self.bars
    }
    fn history(&self, symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar] {
        if symbol == self.universe[0] && count == 1 && adj == AdjustMode::Raw {
            &self.history
        } else {
            &[]
        }
    }
    fn crypto_quote(&self, _: Symbol) -> Option<CryptoQuoteView> {
        None
    }
    fn index_bar(&self, _: Symbol) -> Option<IndexBarView> {
        None
    }
    fn index_history(&self, _: Symbol, _: usize) -> &[IndexBarView] {
        &[]
    }
    fn account(&self) -> AccountView {
        AccountView {
            initial_cash: self.equity,
            available_cash: self.equity,
            frozen_cash: Money::zero(Currency::Cny, 4),
            market_value: Money::zero(Currency::Cny, 4),
            total_equity: self.equity,
            realized_pnl: Money::zero(Currency::Cny, 4),
            unrealized_pnl: Money::zero(Currency::Cny, 4),
            margin_used: Money::zero(Currency::Cny, 4),
            available_margin: self.equity,
            effective_leverage_bps: 0,
            cumulative_funding: Money::zero(Currency::Cny, 4),
        }
    }
    fn position(&self, symbol: Symbol) -> Option<PositionView> {
        self.positions
            .iter()
            .find(|position| position.symbol == symbol)
            .copied()
    }
    fn positions(&self) -> &[PositionView] {
        &self.positions
    }
    fn subportfolios(&self) -> &[SubPortfolioView] {
        &[]
    }
    fn positions_in(&self, pindex: usize) -> &[PositionView] {
        if pindex == 0 { &self.positions } else { &[] }
    }
    fn future_positions(&self, _: usize) -> &[FuturePositionView] {
        &[]
    }
    fn future_position(&self, _: usize, _: Symbol, _: PositionSide) -> Option<FuturePositionView> {
        None
    }
    fn future_info(&self, _: Symbol) -> Option<FutureInfoView> {
        None
    }
    fn dominant_future(&self, _: FutureProduct) -> Option<Symbol> {
        None
    }
    fn future_bar(&self, _: Symbol) -> Option<FutureBarView> {
        None
    }
    fn future_history(&self, _: Symbol, _: usize) -> &[FutureBarView] {
        &[]
    }
    fn open_orders(&self) -> &[OrderView] {
        &self.orders
    }
    fn today_orders(&self) -> &[OrderView] {
        &self.orders
    }
    fn today_fills(&self) -> &[FillView] {
        &self.fills
    }
    fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
        if self.reject_submit {
            return Err("order rejected".into());
        }
        self.requests.push(*req);
        Ok(42)
    }
    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()> {
        if order_id == 0 {
            return Err("unknown order".into());
        }
        self.cancelled.push(order_id);
        Ok(())
    }
    fn transfer_cash(&mut self, _: usize, _: usize, _: Money) -> StrategyResult<()> {
        Err("not supported".into())
    }
    fn log(&mut self, level: LogLevel, message: &str) {
        self.logs.push((level, message.to_owned()));
    }
}

fn pending(symbol: Symbol, side: Side, qty: i64, filled: i64) -> OrderView {
    OrderView {
        order_id: 1,
        symbol,
        side,
        order_kind: OrderKind::Market,
        limit_price: Price::NONE,
        order_qty: Qty::shares(qty),
        filled_qty: Qty::shares(filled),
        avg_fill_price: Price::NONE,
        status: OrderStatus::PartiallyFilled,
        reject_reason: RejectReason::None as u8,
        reduce_only: false,
        post_only: false,
        subportfolio_index: 0,
        position_side: PositionSide::Long,
        position_effect: PositionEffect::Auto,
        tag: [0; 32],
        tag_len: 0,
    }
}

#[test]
fn target_qty_accounts_for_open_orders_rounds_buys_and_allows_odd_lot_exit() {
    let mut ctx = TestContext::default();
    let sym = symbol();
    ctx.positions[0].total_qty = Qty::shares(215);
    ctx.orders = vec![
        pending(sym, Side::Buy, 200, 100),
        pending(sym, Side::Sell, 100, 60),
        pending(Symbol::from_str("000001.SZ"), Side::Buy, 200, 100),
    ];
    assert_eq!(
        ctx.order_target_qty(sym, Qty::shares(275), OrderType::Market),
        Ok(None)
    );
    assert_eq!(
        ctx.order_target_qty(sym, Qty::shares(374), OrderType::Market),
        Ok(None)
    );
    let kind = OrderType::Limit {
        price: Price::cny_yuan(10),
    };
    assert_eq!(
        ctx.order_target_qty(sym, Qty::shares(550), kind),
        Ok(Some(42))
    );
    assert_eq!(
        ctx.requests,
        [OrderRequest::new(sym, Side::Buy, Qty::shares(200), kind)]
    );
    ctx.orders.clear();
    assert_eq!(
        ctx.order_target_qty(sym, Qty::shares(150), OrderType::Market),
        Ok(None)
    );
    assert_eq!(
        ctx.order_target_qty(sym, Qty::shares(100), OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(
        ctx.requests[1],
        OrderRequest::new(sym, Side::Sell, Qty::shares(100), OrderType::Market)
    );
    assert_eq!(
        ctx.order_target_qty(sym, Qty::ZERO, OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(
        ctx.requests[2],
        OrderRequest::new(sym, Side::Sell, Qty::shares(215), OrderType::Market)
    );
    assert!(ctx.logs.is_empty());
}

#[test]
fn signed_perp_target_weight_bps_handles_short_and_flip() {
    let mut ctx = TestContext::default();
    let sym = perp_symbol();
    ctx.universe = [sym];
    ctx.security = Some(SecurityInfoView {
        symbol: sym,
        security_type: SecurityType::CryptoPerp,
        exchange: Exchange::Binance,
        board: Board::CryptoPerp,
        quote_currency: Currency::Usdt,
        list_date: DateInt(0),
        delist_date: DateInt(DATE_NONE),
        tick_size: Price::usdt_str("0.01").unwrap(),
        min_order_qty: Qty::from_decimal_str("0.001", 8).unwrap(),
        order_qty_step: Qty::from_decimal_str("0.001", 8).unwrap(),
        settlement_cycle: SettlementCycle::T0,
        fee_type: FeeType::CryptoPerp,
    });
    ctx.bars[0].symbol = sym;
    ctx.bars[0].close = Price::usdt_str("100000").unwrap();
    ctx.equity = Money::usdt_str("10000").unwrap();
    ctx.positions[0].symbol = sym;
    ctx.positions[0].total_qty = Qty::from_decimal_str("0.05", 8).unwrap();

    // Target -100% notional => -0.10 BTC from +0.05 BTC => sell 0.15 BTC
    assert_eq!(
        ctx.order_target_weight_bps(sym, -10_000, OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(ctx.requests[0].side, Side::Sell);
    assert_eq!(
        ctx.requests[0].qty,
        Qty::from_decimal_str("0.15", 8).unwrap()
    );
}

#[test]
fn target_value_uses_close_then_open_then_previous_close() {
    let mut ctx = TestContext::default();
    for expected in [400, 500, 1000] {
        assert_eq!(
            ctx.order_target_value(symbol(), Money::cny_yuan(4_005), OrderType::Market),
            Ok(Some(42))
        );
        assert_eq!(ctx.requests.last().unwrap().qty, Qty::shares(expected));
        if ctx.bars[0].close.is_none() {
            ctx.bars[0].open = Price::NONE;
        } else {
            ctx.bars[0].close = Price::NONE;
        }
    }
    ctx.bars[0].pre_close = Price::NONE;
    ctx.positions[0].total_qty = Qty::shares(15);
    assert_eq!(
        ctx.order_target_value(symbol(), Money::zero(Currency::Cny, 4), OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(ctx.requests.last().unwrap().qty, Qty::shares(15));
    assert_eq!(ctx.requests.last().unwrap().side, Side::Sell);
}

#[test]
fn target_weight_uses_fixed_point_equity_with_wide_intermediate() {
    let mut ctx = TestContext::default();
    let sym = symbol();
    assert_eq!(
        ctx.order_target_weight_bps(sym, 0, OrderType::Market),
        Ok(None)
    );
    assert_eq!(
        ctx.order_target_weight_bps(sym, 2_500, OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(ctx.requests[0].qty, Qty::shares(200));
    ctx.equity = Money::cny_raw(i64::MAX);
    ctx.bars[0].close = Price::cny_raw(i64::MAX / 100);
    assert_eq!(
        ctx.order_target_weight_bps(sym, 10_000, OrderType::Market),
        Ok(Some(42))
    );
    assert_eq!(ctx.requests[1].qty, Qty::shares(100));
}

#[test]
fn every_target_failure_logs_the_operation_symbol_and_reason_once() {
    let mut ctx = TestContext {
        reject_submit: true,
        ..TestContext::default()
    };
    let sym = symbol();
    let kind = OrderType::Market;
    let results = [
        (
            "order_target_qty",
            ctx.order_target_qty(sym, Qty::shares(-1), kind),
            "negative target quantity",
        ),
        (
            "order_target_qty",
            ctx.order_target_qty(sym, Qty::shares(100), kind),
            "order rejected",
        ),
        (
            "order_target_value",
            ctx.order_target_value(sym, Money::cny_raw(-1), kind),
            "negative target value",
        ),
        (
            "order_target_value",
            ctx.order_target_value(sym, Money::cny_yuan(1_000), kind),
            "order rejected",
        ),
        (
            "order_target_weight_bps",
            ctx.order_target_weight_bps(sym, 10_001, kind),
            "weight outside",
        ),
        (
            "order_target_weight_bps",
            ctx.order_target_weight_bps(sym, 10_000, kind),
            "order rejected",
        ),
    ];
    assert_eq!(ctx.logs.len(), results.len());
    for ((op, result, reason), (level, message)) in results.into_iter().zip(&ctx.logs) {
        assert!(result.unwrap_err().contains(reason));
        assert_eq!(*level, LogLevel::Error);
        assert!(message.starts_with(&format!("{op} {sym}: ")));
        assert!(message.contains(reason));
    }

    ctx.logs.clear();
    ctx.security = None;
    assert!(ctx.order_target_qty(sym, Qty::shares(100), kind).is_err());
    ctx.bars[0].close = Price::NONE;
    ctx.bars[0].open = Price::NONE;
    ctx.bars[0].pre_close = Price::NONE;
    assert!(
        ctx.order_target_value(sym, Money::cny_raw(1), kind)
            .is_err()
    );
    ctx.equity = Money::cny_raw(-1);
    assert!(ctx.order_target_weight_bps(sym, 1_000, kind).is_err());
    ctx.orders.push(pending(sym, Side::Sell, i64::MAX, 0));
    assert!(
        ctx.order_target_qty(sym, Qty::shares(i64::MAX), kind)
            .is_err()
    );
    assert_eq!(
        ctx.logs
            .iter()
            .map(|(_, message)| message.as_str())
            .collect::<Vec<_>>(),
        [
            "order_target_qty 600000.SH: missing security info",
            "order_target_value 600000.SH: missing or invalid reference price",
            "order_target_weight_bps 600000.SH: invalid total equity",
            "order_target_qty 600000.SH: fixed-point overflow",
        ]
    );
}

#[test]
fn log_shorthands_work_on_trait_objects() {
    let mut host = TestContext::default();
    let ctx: &mut dyn StrategyContext = &mut host;
    ctx.debug("debug");
    ctx.info("info");
    ctx.warn("warn");
    ctx.error("error");
    assert_eq!(
        host.logs,
        [
            (LogLevel::Debug, "debug".into()),
            (LogLevel::Info, "info".into()),
            (LogLevel::Warn, "warn".into()),
            (LogLevel::Error, "error".into()),
        ]
    );
}

macro_rules! host_return {
    (optional ($($input:ty),*) $output:ty) => { bool };
    (slice ($($input:ty),*) $output:ty) => { FfiSlice<$output> };
    ($mode:ident ($($input:ty),*) $output:ty) => { $output };
}

macro_rules! host_test_query {
    ($name:ident($($arg:ident: $input:ty),*) -> optional $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input,)* out: *mut $output) -> bool {
            let host = unsafe { &*ctx.cast::<TestContext>() };
            if let Some(result) = host.$name($($arg),*) {
                unsafe { out.write(result) };
                true
            } else {
                false
            }
        }
    };
    ($name:ident($($arg:ident: $input:ty),*) -> $mode:ident $output:ty) => {
        unsafe extern "C" fn $name(ctx: *mut c_void, $($arg: $input),*) -> host_return!($mode ($($input),*) $output) {
            let host = unsafe { &*ctx.cast::<TestContext>() };
            host_test_query!(@map $mode host.$name($($arg),*))
        }
    };
    (@map value $expr:expr) => { $expr };
    (@map date $expr:expr) => { $expr.unwrap_or(DateInt(DATE_NONE)) };
    (@map slice $expr:expr) => {{
        let items = $expr;
        if items.is_empty() { FfiSlice::empty() } else { FfiSlice::from_slice(items) }
    }};
}

macro_rules! define_test_host {
    ($($name:ident($($arg:ident: $input:ty),*) -> $mode:ident $output:ty;)*) => {
        $(host_test_query!($name($($arg: $input),*) -> $mode $output);)*
        static VTABLE: HostVTable = HostVTable {
            $($name,)* submit_order, cancel_order, transfer_cash, log, factor, factors,
        };
    };
}
context_queries!(define_test_host);

unsafe extern "C" fn transfer_cash(
    ctx: *mut c_void,
    from: usize,
    to: usize,
    amount: Money,
    err: &mut FfiErrorOut,
) -> i32 {
    match unsafe { &mut *ctx.cast::<TestContext>() }.transfer_cash(from, to, amount) {
        Ok(()) => 0,
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn factor(
    handle: HostContextHandle,
    name: FfiStr,
    symbol: Symbol,
    out: *mut f64,
) -> bool {
    let host = unsafe { &*handle.ctx.cast::<TestContext>() };
    if let Some(value) = host.factor(unsafe { name.as_str() }, symbol) {
        unsafe { out.write(value) };
        true
    } else {
        false
    }
}

unsafe extern "C" fn factors(handle: HostContextHandle, name: FfiStr) -> FfiSlice<FactorView> {
    let host = unsafe { &*handle.ctx.cast::<TestContext>() };
    FfiSlice::from_slice(host.factors(unsafe { name.as_str() }))
}

unsafe extern "C" fn submit_order(
    ctx: *mut c_void,
    req: &OrderRequest,
    id: &mut OrderId,
    err: &mut FfiErrorOut,
) -> i32 {
    match unsafe { &mut *ctx.cast::<TestContext>() }.submit_order(req) {
        Ok(result) => {
            *id = result;
            0
        }
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn cancel_order(ctx: *mut c_void, id: OrderId, err: &mut FfiErrorOut) -> i32 {
    match unsafe { &mut *ctx.cast::<TestContext>() }.cancel_order(id) {
        Ok(()) => 0,
        Err(message) => {
            err.write_str(&message);
            1
        }
    }
}

unsafe extern "C" fn log(ctx: *mut c_void, level: LogLevel, text: FfiStr) {
    unsafe { &mut *ctx.cast::<TestContext>() }.log(level, unsafe { text.as_str() });
}

fn error_buffer() -> FfiErrorOut {
    FfiErrorOut {
        buf: [0; 512],
        len: 0,
    }
}

#[test]
fn ffi_context_roundtrips_queries_trades_and_logs() {
    let mut host = TestContext::default();
    let sym = symbol();
    host.orders.push(pending(sym, Side::Buy, 250, 150));
    host.fills.push(FillView {
        order_id: 1,
        trade_date: DateInt(10),
        time_ms: 864_000_000,
        symbol: sym,
        side: Side::Buy,
        qty: Qty::shares(150),
        price: Price::cny_yuan(10),
        amount: Money::cny_yuan(1_500),
        commission: Money::zero(Currency::Cny, 4),
        stamp_duty: Money::zero(Currency::Cny, 4),
        transfer_fee: Money::zero(Currency::Cny, 4),
        liquidity_role: LiquidityRole::Unknown,
        realized_pnl: Money::NONE,
    });

    let mut handle = HostContextHandle {
        ctx: ptr::from_mut(&mut host).cast(),
        vtable: &VTABLE,
    };
    let native = unsafe { &*handle.ctx.cast::<TestContext>() };
    let history_ptr = native.history.as_ptr();
    let order_ptr = native.orders.as_ptr();
    let fill_ptr = native.fills.as_ptr();
    let factor_ptr = native.factors.as_ptr();
    let mut ctx = unsafe { FfiContext::new(&mut handle) };
    assert_eq!(ctx.current_date(), DateInt(10));
    assert_eq!(ctx.current_time_ms(), 864_000_000);
    assert_eq!(ctx.bar_interval(), BarIntervalView::D1);
    assert_eq!(ctx.trading_phase(), TradingPhase::OnBarClose);
    assert_eq!(ctx.trade_day_index(), 5);
    assert_eq!(ctx.prev_trade_date(1), Some(DateInt(9)));
    assert_eq!(ctx.prev_trade_date(2), None);
    assert!(!ctx.is_month_start());
    assert!(ctx.is_month_end());
    assert!(!ctx.is_week_start());
    assert!(ctx.is_week_end());
    assert_eq!(
        ctx.security_info(sym).unwrap().min_order_qty,
        Qty::shares(100)
    );
    assert_eq!(ctx.all_securities(&SecurityFilter::stocks_only()), [sym]);
    assert!(ctx.all_securities(&SecurityFilter::etfs_only()).is_empty());
    assert_eq!(ctx.index_constituents(sym), [sym]);
    assert!(ctx.industry(sym).is_none());
    assert_eq!(ctx.ownership(sym), Some(OwnershipType::CentralSoe));
    assert_eq!(ctx.ownership(Symbol::from_str("000001.SZ")), None);
    assert!(ctx.share_capital(sym).is_none());
    assert_eq!(
        ctx.bar(sym),
        ctx.all_bars(&SecurityFilter::default()).first().copied()
    );
    assert_eq!(ctx.bar(sym).unwrap().volume_opt(), None);
    let history = ctx.history(sym, 1, AdjustMode::Raw);
    assert_eq!(ctx.history(sym, 1, AdjustMode::Forward), []);
    assert_eq!(history.as_ptr(), history_ptr);
    assert!(ctx.crypto_quote(sym).is_none());
    assert!(ctx.index_bar(sym).is_none());
    assert!(ctx.index_history(sym, 1).is_empty());
    assert_eq!(ctx.account().total_equity, Money::cny_yuan(10_000));
    assert_eq!(ctx.position(sym), ctx.positions().first().copied());
    assert_eq!(ctx.open_orders().as_ptr(), order_ptr);
    assert_eq!(ctx.today_orders().as_ptr(), order_ptr);
    assert_eq!(ctx.today_fills().as_ptr(), fill_ptr);
    assert_eq!(ctx.factor("动量", sym), Some(0.75));
    assert_eq!(ctx.factors("动量").as_ptr(), factor_ptr);
    assert_eq!(ctx.factor("missing", sym), None);
    assert!(ctx.factors("missing").is_empty());
    let req =
        OrderRequest::new(sym, Side::Sell, Qty::shares(50), OrderType::Market).with_tag("调仓");
    assert_eq!(ctx.submit_order(&req), Ok(42));
    assert_eq!(ctx.cancel_order(42), Ok(()));
    assert_eq!(ctx.cancel_order(0), Err("unknown order".into()));
    ctx.warn("撤单");
    assert_eq!(host.requests, [req]);
    assert_eq!(host.cancelled, [42]);
    assert_eq!(host.logs, [(LogLevel::Warn, "撤单".into())]);
}

#[derive(Debug, StrategyParams)]
struct TestParams {
    #[param(default = "600000.SH", desc = "标的")]
    target: Symbol,
    #[param(default = 20, range = 1..=500, desc = "持仓数量")]
    top_k: usize,
    #[param(default = 0.05, range = 0.0..=1.0, desc = "单票上限")]
    max_weight: f64,
    #[param(default = "open", choices = ["open", "close"], desc = "成交价格口径")]
    exec_mode: String,
    #[param(default = false, desc = "启用防守")]
    hedge: bool,
}

#[derive(Default)]
struct TestStrategy {
    initialized: bool,
    params: TestParams,
}

impl Strategy for TestStrategy {
    type Params = TestParams;

    fn metadata(&self) -> StrategyMeta {
        StrategyMeta {
            name: "测试".into(),
            version: "0.1.0".into(),
            description: "标".repeat(100),
        }
    }
    fn init(&mut self, ctx: &mut InitContext<'_>, params: Self::Params) -> StrategyResult<()> {
        self.initialized = params.target == symbol();
        self.params = params;
        ctx.info("initialized");
        Ok(())
    }
    fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
        if !self.initialized {
            return Err("missing parameters".into());
        }
        ctx.order_target_qty(symbol(), Qty::shares(200), OrderType::Market)?;
        Ok(())
    }
    fn on_bar_close(&mut self, _: &mut BarCloseContext<'_>) -> StrategyResult<()> {
        Err("strategy error".into())
    }
    fn on_after_trading(&mut self, _: &mut AfterTradingContext<'_>) -> StrategyResult<()> {
        panic!("strategy panic");
    }
    fn on_finish(&mut self, _: &mut FinishContext<'_>) -> StrategyResult<()> {
        struct PanickingPayload;
        impl Drop for PanickingPayload {
            fn drop(&mut self) {
                panic!("panic in payload destructor");
            }
        }
        std::panic::panic_any(PanickingPayload);
    }
}

crate::export_strategy!(TestStrategy);

#[test]
fn layout_hash_is_deterministic_and_tracks_field_order() {
    #[repr(C)]
    struct First {
        a: u64,
        b: u64,
    }
    #[repr(C)]
    struct Second {
        b: u64,
        a: u64,
    }
    const FIRST: u64 = struct_layout!(First; a: u64, b: u64);
    const SECOND: u64 = struct_layout!(Second; b: u64, a: u64);
    assert_ne!(FIRST, SECOND);
    assert_eq!(hash_bytes(FNV_OFFSET, b"hello"), 0xa430d84680aabd0b);
    assert_ne!(qbt_plugin_entry().layout_hash, 0);
    assert_eq!(qbt_plugin_entry().layout_hash, LAYOUT_HASH);
    assert_eq!(
        make_plugin_descriptor::<TestStrategy>().layout_hash,
        LAYOUT_HASH
    );
}

#[test]
fn export_strategy_dispatches_metadata_init_and_callbacks() {
    let entry: extern "C" fn() -> PluginDescriptor = qbt_plugin_entry;
    let plugin = entry();
    assert_eq!(plugin.abi_version, ABI_VERSION);
    assert_eq!(plugin.layout_hash, LAYOUT_HASH);

    let state = (plugin.create)();
    assert!(!state.is_null());
    let mut meta = MaybeUninit::<FfiMetaOut>::uninit();
    unsafe { (plugin.metadata)(state, meta.as_mut_ptr()) };
    let meta = unsafe { meta.assume_init() };
    assert_eq!(&meta.name[..meta.name_len], "测试".as_bytes());
    assert_eq!(&meta.version[..meta.version_len], b"0.1.0");
    assert_eq!(
        str::from_utf8(&meta.description[..meta.description_len]).unwrap(),
        "标".repeat(85)
    );

    let mut host = TestContext::default();
    let mut handle = HostContextHandle {
        ctx: ptr::from_mut(&mut host).cast(),
        vtable: &VTABLE,
    };
    let param = FfiParam {
        key: FfiStr::from_str("target"),
        value: FfiStr::from_str("600000.SH"),
    };
    unsafe extern "C" fn capture_specs(out: *mut std::ffi::c_void, s: FfiStr) {
        unsafe {
            *out.cast::<String>() = s.as_str().to_owned();
        }
    }
    let mut specs_json = String::new();
    assert_eq!(
        unsafe {
            (plugin.param_specs)(state, capture_specs, ptr::from_mut(&mut specs_json).cast())
        },
        0
    );
    assert!(specs_json.contains("\"key\":\"top_k\""), "{specs_json}");
    assert!(specs_json.contains("\"range\":\"1..=500\""), "{specs_json}");
    assert!(
        specs_json.contains("\"choices\":[\"open\",\"close\"]"),
        "{specs_json}"
    );
    let mut err = error_buffer();
    assert_eq!(
        unsafe { (plugin.on_bar_open)(state, &mut handle, &mut err) },
        1
    );
    assert_eq!(err.as_str(), "missing parameters");
    assert_eq!(
        unsafe { (plugin.init)(state, &mut handle, &param, 1, &mut err) },
        0
    );
    assert_eq!(err.as_str(), "");
    assert_eq!(
        unsafe { (plugin.on_before_trading)(state, &mut handle, &mut err) },
        0
    );
    assert_eq!(
        unsafe { (plugin.on_bar_open)(state, &mut handle, &mut err) },
        0
    );
    assert_eq!(host.logs, [(LogLevel::Info, "initialized".into())]);
    assert_eq!(host.requests[0].qty, Qty::shares(200));
    unsafe { (plugin.destroy)(state) };
}

#[test]
fn ffi_callbacks_distinguish_errors_and_panics() {
    let plugin = qbt_plugin_entry();
    let state = (plugin.create)();
    let mut host = TestContext::default();
    let mut handle = HostContextHandle {
        ctx: ptr::from_mut(&mut host).cast(),
        vtable: &VTABLE,
    };
    let mut err = MaybeUninit::<FfiErrorOut>::uninit();

    assert_eq!(
        unsafe { (plugin.init)(state, &mut handle, ptr::null(), 0, err.as_mut_ptr()) },
        0
    );
    let mut err = unsafe { err.assume_init() };
    assert_eq!(err.as_str(), "");
    assert_eq!(
        unsafe { (plugin.on_bar_close)(state, &mut handle, &mut err) },
        1
    );
    assert_eq!(err.as_str(), "strategy error");
    assert_eq!(
        unsafe { (plugin.on_after_trading)(state, &mut handle, &mut err) },
        2
    );
    assert_eq!(err.as_str(), "strategy panic");
    assert_eq!(
        unsafe { (plugin.on_finish)(state, &mut handle, &mut err) },
        2
    );
    assert_eq!(err.as_str(), "strategy panicked");
    unsafe { (plugin.destroy)(state) };
}

#[test]
fn ffi_guards_construction_metadata_and_destruction_panics() {
    struct PanicsOnCreate;
    impl Default for PanicsOnCreate {
        fn default() -> Self {
            panic!("create panic");
        }
    }
    impl Strategy for PanicsOnCreate {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            unreachable!();
        }
    }
    assert!((make_plugin_descriptor::<PanicsOnCreate>().create)().is_null());

    static DROPS: AtomicUsize = AtomicUsize::new(0);
    #[derive(Default)]
    struct PanicsOnMetadataAndDrop;
    impl Strategy for PanicsOnMetadataAndDrop {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            panic!("metadata panic");
        }
    }
    impl Drop for PanicsOnMetadataAndDrop {
        fn drop(&mut self) {
            DROPS.fetch_add(1, Ordering::Relaxed);
            panic!("destroy panic");
        }
    }
    let plugin = make_plugin_descriptor::<PanicsOnMetadataAndDrop>();
    let state = (plugin.create)();
    assert!(!state.is_null());
    let mut meta = MaybeUninit::<FfiMetaOut>::uninit();
    unsafe { (plugin.metadata)(state, meta.as_mut_ptr()) };
    let meta = unsafe { meta.assume_init() };
    assert_eq!(
        (meta.name_len, meta.version_len, meta.description_len),
        (0, 0, 0)
    );
    unsafe { (plugin.destroy)(state) };
    assert_eq!(DROPS.load(Ordering::Relaxed), 1);
}

#[test]
fn ffi_error_buffer_truncates_at_utf8_boundary_and_clears() {
    let mut err = error_buffer();
    let message = "标".repeat(200);
    err.write_str(&message);
    assert_eq!(err.len, 510);
    assert_eq!(err.as_str(), &message[..510]);
    err.write_str("");
    assert_eq!(err.as_str(), "");
}

#[test]
fn strategy_params_derive_validates_defaults_ranges_choices_and_reserved_keys() {
    let mut map = BTreeMap::new();
    let defaults = TestParams::from_map(&map).unwrap();
    assert_eq!(defaults.target, symbol());
    assert_eq!(defaults.top_k, 20);
    assert_eq!(defaults.exec_mode, "open");
    assert!(!defaults.hedge);

    // Engine-reserved safe_haven keys are allowed even when not declared on the struct.
    map.insert("safe_haven_etf".into(), "511260.SH".into());
    map.insert("safe_haven_income".into(), "price_only".into());
    assert!(TestParams::from_map(&map).is_ok());

    map.insert("unknown_key".into(), "1".into());
    assert!(
        TestParams::from_map(&map)
            .unwrap_err()
            .contains("unknown parameter")
    );
    map.remove("unknown_key");

    map.insert("top_k".into(), "0".into());
    assert!(TestParams::from_map(&map).unwrap_err().contains("top_k"));
    map.insert("top_k".into(), "501".into());
    assert!(TestParams::from_map(&map).unwrap_err().contains("top_k"));
    map.insert("top_k".into(), "500".into());

    map.insert("max_weight".into(), "NaN".into());
    assert!(
        TestParams::from_map(&map)
            .unwrap_err()
            .contains("max_weight")
    );
    map.insert("max_weight".into(), "1.5".into());
    assert!(
        TestParams::from_map(&map)
            .unwrap_err()
            .contains("max_weight")
    );
    map.insert("max_weight".into(), "0.25".into());

    map.insert("exec_mode".into(), "vwap".into());
    assert!(
        TestParams::from_map(&map)
            .unwrap_err()
            .contains("exec_mode")
    );
    map.insert("exec_mode".into(), "close".into());

    map.insert("hedge".into(), "yes".into());
    assert!(TestParams::from_map(&map).unwrap_err().contains("hedge"));
    map.insert("hedge".into(), "true".into());

    let parsed = TestParams::from_map(&map).unwrap();
    assert_eq!(parsed.top_k, 500);
    assert_eq!(parsed.max_weight.to_bits(), 0.25_f64.to_bits());
    assert_eq!(parsed.exec_mode, "close");
    assert!(parsed.hedge);

    let specs = TestParams::param_specs();
    assert_eq!(specs.len(), 5);
    assert_eq!(specs[1].key, "top_k");
    assert_eq!(specs[1].range.as_deref(), Some("1..=500"));
    assert_eq!(
        specs[3].choices.as_deref(),
        Some(&["open".into(), "close".into()][..])
    );
}

#[test]
fn mock_context_smoke_tracks_slots_and_masks_pre_open_views() {
    #[derive(Default)]
    struct SmokeStrategy {
        saw_pre_open_cap: bool,
    }
    impl Strategy for SmokeStrategy {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "smoke".into(),
                version: "1.0.0".into(),
                description: "smoke".into(),
            }
        }
        fn on_before_trading(&mut self, ctx: &mut BeforeTradingContext<'_>) -> StrategyResult<()> {
            let rows = ctx.factors("signal");
            assert!(!rows.is_empty());
            let sym = rows[0].symbol;
            if let Some(cap) = ctx.share_capital(sym) {
                self.saw_pre_open_cap = cap.prev_circulating_market_cap_opt().is_some();
            }
            if let Some(bar) = ctx.bar(sym) {
                assert!(bar.pre_close_opt().is_some());
            }
            assert!(ctx.all_bars(&SecurityFilter::stocks_only()).len() == 3);
            ctx.order_target_weight_bps(sym, 5000, OrderType::Market)?;
            Ok(())
        }
        fn on_bar_open(&mut self, ctx: &mut BarOpenContext<'_>) -> StrategyResult<()> {
            let bar = ctx.bar(symbol()).unwrap();
            assert!(bar.open_opt().is_some());
            Ok(())
        }
        fn on_bar_close(&mut self, ctx: &mut BarCloseContext<'_>) -> StrategyResult<()> {
            let bar = ctx.bar(symbol()).unwrap();
            assert!(bar.close_opt().is_some());
            let cap = ctx.share_capital(symbol()).unwrap();
            assert!(!cap.circulating_market_cap.is_none());
            Ok(())
        }
    }
    let summary = crate::mock::run_smoke::<SmokeStrategy>("cn_a", &["signal"]).unwrap();
    assert_eq!(summary.days, 3);
    assert_eq!(summary.queried_slots, vec!["signal"]);
    assert!(summary.orders_submitted >= 1);
}

#[test]
fn mock_context_crypto_builders_and_all_phase_contexts_work() {
    #[derive(Debug, StrategyParams)]
    struct AllTypesParams {
        #[param(default = -5, range = -10..10, desc = "i32")]
        p_i32: i32,
        #[param(default = -100, range = -1000..=1000, desc = "i64")]
        p_i64: i64,
        #[param(default = 3, range = 1..5, desc = "u32")]
        p_u32: u32,
        #[param(default = 42, range = 0..=100, desc = "u64")]
        p_u64: u64,
        #[param(default = -2, range = -5..=5, desc = "isize")]
        p_isize: isize,
        #[param(default = 7, range = 1..=20, desc = "usize")]
        p_usize: usize,
        #[param(default = 0.25, range = 0.0..1.0, desc = "f64")]
        p_f64: f64,
        #[param(default = true, desc = "bool")]
        p_bool: bool,
        #[param(default = "BTCUSDT.BINANCE", desc = "sym")]
        p_sym: Symbol,
        #[param(default = "alpha", choices = ["alpha", "beta"], desc = "mode")]
        p_str: String,
    }
    let all_defaults = AllTypesParams::from_map(&BTreeMap::new()).unwrap();
    assert_eq!(all_defaults.p_i32, -5);
    assert_eq!(all_defaults.p_i64, -100);
    assert_eq!(all_defaults.p_u32, 3);
    assert_eq!(all_defaults.p_u64, 42);
    assert_eq!(all_defaults.p_isize, -2);
    assert_eq!(all_defaults.p_usize, 7);
    assert_eq!(all_defaults.p_f64.to_bits(), 0.25_f64.to_bits());
    assert!(all_defaults.p_bool);
    assert_eq!(all_defaults.p_sym, Symbol::from_str("BTCUSDT.BINANCE"));
    assert_eq!(all_defaults.p_str, "alpha");
    // Exclusive range upper bound rejects exact match.
    let mut bad = BTreeMap::new();
    bad.insert("p_i32".into(), "10".into());
    assert!(AllTypesParams::from_map(&bad).is_err());
    bad.insert("p_i32".into(), "0".into());
    bad.insert("p_u32".into(), "5".into());
    assert!(AllTypesParams::from_map(&bad).is_err());
    bad.insert("p_u32".into(), "2".into());
    bad.insert("p_f64".into(), "1.0".into());
    assert!(AllTypesParams::from_map(&bad).is_err());

    // Cover encode_param_specs_json escaping & optional metadata.
    let encoded = encode_param_specs_json(&[
        ParamSpec {
            key: "k\"\\".into(),
            default_value: "a\nb\rc\td\x01".into(),
            description: "desc".into(),
            value_type: Some("string".into()),
            range: Some("1..=2".into()),
            choices: Some(vec!["x".into(), "y".into()]),
        },
        ParamSpec {
            key: "k2".into(),
            default_value: "v2".into(),
            description: "d2".into(),
            value_type: None,
            range: None,
            choices: None,
        },
    ]);
    assert!(encoded.contains("\\\"\\\\"));
    assert!(encoded.contains("\\n"));
    assert!(encoded.contains("\\r"));
    assert!(encoded.contains("\\t"));
    assert!(encoded.contains("\\u0001"));
    assert!(encoded.contains("\"choices\":[\"x\",\"y\"]"));

    // Cover MockContext crypto synthetic + all phase context wrappers + restricted views.
    let mut ctx = crate::mock::MockContext::synthetic("crypto", &["sig"]);
    ctx.set_day_phase(0, TradingPhase::OnBarClose);
    let perp = Symbol::from_str("BTCUSDT-PERP.BINANCE");
    let spot = Symbol::from_str("BTCUSDT.BINANCE");
    let idx = Symbol::from_str("000300.SH");
    let bar_day0 = ctx.bar(perp).unwrap();
    let sc = ShareCapitalView {
        symbol: perp,
        total_shares: Qty::shares(100),
        circulating_shares: Qty::shares(80),
        total_market_cap: Money::cny_yuan(1_000),
        circulating_market_cap: Money::cny_yuan(800),
        prev_total_market_cap: Money::cny_yuan(900),
        prev_circulating_market_cap: Money::cny_yuan(700),
    };
    ctx.set_share_capital(sc);
    ctx.set_bar(0, bar_day0);
    ctx.set_factor("sig", perp, 0.99);
    ctx.set_cash(Money::usdt_raw(50_000 * 10_000));
    assert!(ctx.crypto_quote(perp).is_some());
    assert!(ctx.crypto_quote(spot).is_none());
    assert!(ctx.index_history(idx, 5).is_empty());
    assert!(ctx.history(idx, 5, AdjustMode::Raw).is_empty());
    assert_eq!(ctx.factor("sig", perp), Some(0.99));
    assert!(ctx.factor("missing", perp).is_none());

    // Restricted bar views & BarViewSlice methods.
    let pre = PreOpenBarView::from(bar_day0);
    assert_eq!(pre.symbol(), perp);
    assert_eq!(pre.trade_date(), bar_day0.trade_date);
    assert_eq!(pre.time_ms(), bar_day0.time_ms);
    assert_eq!(pre.pre_close(), bar_day0.pre_close);
    assert_eq!(pre.pre_close_opt(), bar_day0.pre_close_opt());
    assert_eq!(pre.trade_status(), TradeStatus::Trading);
    assert_eq!(pre.risk_status(), RiskStatus::Normal);
    assert!(!pre.has_price_limit());
    assert_eq!(pre.limit_up(), Price::NONE);
    assert_eq!(pre.limit_up_opt(), None);
    assert_eq!(pre.limit_down(), Price::NONE);
    assert_eq!(pre.limit_down_opt(), None);
    assert_eq!(BarStatusView::symbol(&bar_day0), perp);
    assert_eq!(BarStatusView::trade_date(&bar_day0), bar_day0.trade_date);
    assert_eq!(BarStatusView::time_ms(&bar_day0), bar_day0.time_ms);
    assert_eq!(BarStatusView::pre_close(&bar_day0), bar_day0.pre_close);
    assert_eq!(
        BarStatusView::pre_close_opt(&bar_day0),
        bar_day0.pre_close_opt()
    );
    assert_eq!(BarStatusView::trade_status(&bar_day0), TradeStatus::Trading);
    assert_eq!(BarStatusView::risk_status(&bar_day0), RiskStatus::Normal);
    assert!(!BarStatusView::has_price_limit(&bar_day0));
    assert_eq!(BarStatusView::limit_up(&bar_day0), Price::NONE);
    assert_eq!(BarStatusView::limit_up_opt(&bar_day0), None);
    assert_eq!(BarStatusView::limit_down(&bar_day0), Price::NONE);
    assert_eq!(BarStatusView::limit_down_opt(&bar_day0), None);

    let open_v = BarOpenView::from(bar_day0);
    assert_eq!(open_v.symbol(), perp);
    assert_eq!(open_v.trade_date(), bar_day0.trade_date);
    assert_eq!(open_v.time_ms(), bar_day0.time_ms);
    assert_eq!(open_v.pre_close(), bar_day0.pre_close);
    assert_eq!(open_v.pre_close_opt(), bar_day0.pre_close_opt());
    assert_eq!(open_v.open(), bar_day0.open);
    assert_eq!(open_v.open_opt(), bar_day0.open_opt());
    assert_eq!(open_v.trade_status(), TradeStatus::Trading);
    assert_eq!(open_v.risk_status(), RiskStatus::Normal);
    assert!(!open_v.has_price_limit());
    assert_eq!(open_v.limit_up(), Price::NONE);
    assert_eq!(open_v.limit_up_opt(), None);
    assert_eq!(open_v.limit_down(), Price::NONE);
    assert_eq!(open_v.limit_down_opt(), None);

    let pre_sc = PreOpenShareCapitalView::from_view(sc);
    assert_eq!(pre_sc.symbol(), perp);
    assert_eq!(pre_sc.total_shares(), Qty::shares(100));
    assert_eq!(pre_sc.circulating_shares(), Qty::shares(80));
    assert_eq!(pre_sc.prev_total_market_cap(), Money::cny_yuan(900));
    assert_eq!(pre_sc.prev_circulating_market_cap(), Money::cny_yuan(700));
    assert_eq!(
        pre_sc.prev_total_market_cap_opt(),
        Some(Money::cny_yuan(900))
    );
    assert_eq!(
        pre_sc.prev_circulating_market_cap_opt(),
        Some(Money::cny_yuan(700))
    );
    let empty_sc = PreOpenShareCapitalView::from_view(ShareCapitalView {
        symbol: perp,
        total_shares: Qty::ZERO,
        circulating_shares: Qty::ZERO,
        total_market_cap: Money::NONE,
        circulating_market_cap: Money::NONE,
        prev_total_market_cap: Money::NONE,
        prev_circulating_market_cap: Money::NONE,
    });
    assert_eq!(empty_sc.prev_total_market_cap_opt(), None);
    assert_eq!(empty_sc.prev_circulating_market_cap_opt(), None);
    let empty_ib = IndexBarView {
        symbol: idx,
        trade_date: bar_day0.trade_date,
        pre_close: Price::NONE,
        open: Price::NONE,
        high: Price::NONE,
        low: Price::NONE,
        close: Price::NONE,
        volume: Qty::NONE,
        amount: Money::NONE,
    };
    assert_eq!(
        PreOpenIndexBarView::from_view(empty_ib).pre_close_opt(),
        None
    );
    assert_eq!(IndexBarOpenView::from_view(empty_ib).pre_close_opt(), None);
    assert_eq!(IndexBarOpenView::from_view(empty_ib).open_opt(), None);

    let ib = IndexBarView {
        symbol: idx,
        trade_date: bar_day0.trade_date,
        pre_close: Price::cny_yuan(3_500),
        open: Price::cny_yuan(3_510),
        high: Price::cny_yuan(3_550),
        low: Price::cny_yuan(3_490),
        close: Price::cny_yuan(3_540),
        volume: Qty::shares(1_000),
        amount: Money::cny_yuan(50_000),
    };
    let pre_ib = PreOpenIndexBarView::from_view(ib);
    assert_eq!(pre_ib.symbol(), idx);
    assert_eq!(pre_ib.trade_date(), bar_day0.trade_date);
    assert_eq!(pre_ib.pre_close(), Price::cny_yuan(3_500));
    assert_eq!(pre_ib.pre_close_opt(), Some(Price::cny_yuan(3_500)));
    let open_ib = IndexBarOpenView::from_view(ib);
    assert_eq!(open_ib.symbol(), idx);
    assert_eq!(open_ib.trade_date(), bar_day0.trade_date);
    assert_eq!(open_ib.pre_close(), Price::cny_yuan(3_500));
    assert_eq!(open_ib.pre_close_opt(), Some(Price::cny_yuan(3_500)));
    assert_eq!(open_ib.open(), Price::cny_yuan(3_510));
    assert_eq!(open_ib.open_opt(), Some(Price::cny_yuan(3_510)));

    let raw_slice = [bar_day0];
    let slice = BarViewSlice::<PreOpenBarView>::new(&raw_slice);
    assert_eq!(slice.len(), 1);
    assert!(!slice.is_empty());
    assert_eq!(slice.get(0).unwrap().symbol(), perp);
    assert_eq!(slice.iter().count(), 1);
    assert_eq!(slice.into_iter().count(), 1);

    // Exercise InitContext + BeforeTradingContext + BarOpenContext + BarCloseContext + AfterTradingContext + FinishContext.
    ctx.set_day_phase(0, TradingPhase::Init);
    {
        let mut ic = InitContext::new(&mut ctx);
        assert_eq!(ic.current_date(), bar_day0.trade_date);
        assert_eq!(ic.current_time_ms(), bar_day0.time_ms);
        assert_eq!(ic.bar_interval(), BarIntervalView::H1);
        assert_eq!(ic.trading_phase(), TradingPhase::Init);
        assert_eq!(ic.trade_day_index(), 0);
        assert_eq!(ic.prev_trade_date(0), Some(bar_day0.trade_date));
        assert!(ic.is_month_start());
        assert!(!ic.is_month_end());
        assert!(ic.is_week_start());
        assert!(!ic.is_week_end());
        assert!(ic.security_info(perp).is_some());
        assert_eq!(ic.all_securities(&SecurityFilter::all_tradable()).len(), 3);
        assert_eq!(ic.index_constituents(idx).len(), 3);
        assert!(ic.industry(perp).is_none());
        assert!(ic.ownership(perp).is_none());
        assert!(!ic.account().total_equity.is_none());
        ic.info("init");
        ic.debug("d");
        ic.warn("w");
        ic.error("e");
    }

    ctx.set_day_phase(0, TradingPhase::BeforeTrading);
    {
        let mut bc = BeforeTradingContext::new(&mut ctx);
        assert_eq!(bc.bar_interval(), BarIntervalView::H1);
        assert_eq!(bc.trading_phase(), TradingPhase::BeforeTrading);
        assert_eq!(bc.trade_day_index(), 0);
        assert!(bc.prev_trade_date(1).is_none());
        assert!(bc.is_month_start());
        assert!(!bc.is_month_end());
        assert!(bc.is_week_start());
        assert!(!bc.is_week_end());
        assert!(bc.security_info(perp).is_some());
        assert_eq!(bc.all_securities(&SecurityFilter::all_tradable()).len(), 3);
        assert_eq!(bc.index_constituents(idx).len(), 3);
        assert!(bc.industry(perp).is_none());
        assert!(bc.ownership(perp).is_none());
        assert!(bc.history(perp, 5, AdjustMode::Raw).is_empty());
        assert!(bc.crypto_quote(perp).is_some());
        assert!(bc.index_history(idx, 5).is_empty());
        assert!(bc.position(perp).is_none());
        assert!(bc.positions().is_empty());
        assert!(bc.open_orders().is_empty());
        assert!(bc.today_orders().is_empty());
        assert!(bc.today_fills().is_empty());
        assert_eq!(bc.factor("sig", perp), Some(0.99));
        let oid = bc
            .submit_order(&OrderRequest::new(
                perp,
                Side::Buy,
                Qty::shares(1),
                OrderType::Market,
            ))
            .unwrap();
        bc.cancel_order(oid).unwrap();
        bc.order_target_qty(perp, Qty::ZERO, OrderType::Market)
            .unwrap();
        bc.order_target_value(
            perp,
            Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
            OrderType::Market,
        )
        .unwrap();
        bc.order_target_weight_bps(perp, 0, OrderType::Market)
            .unwrap();
        assert!(bc.bar(perp).is_some());
        assert!(bc.share_capital(perp).is_some());
        assert!(bc.index_bar(idx).is_none());
        bc.log(LogLevel::Info, "bt");
    }

    ctx.set_day_phase(0, TradingPhase::OnBarOpen);
    {
        let mut oc = BarOpenContext::new(&mut ctx);
        assert_eq!(oc.all_bars(&SecurityFilter::all_tradable()).len(), 3);
        assert!(oc.bar(perp).is_some());
        assert!(oc.share_capital(perp).is_some());
        assert!(oc.index_bar(idx).is_none());
        assert_eq!(oc.current_time_ms(), bar_day0.time_ms);
        assert_eq!(oc.bar_interval(), BarIntervalView::H1);
        assert!(!oc.account().total_equity.is_none());
        oc.as_raw_mut().log(LogLevel::Debug, "raw");
    }

    ctx.set_day_phase(2, TradingPhase::OnBarClose);
    {
        let mut cc = BarCloseContext::new(&mut ctx);
        assert!(cc.is_month_end());
        assert!(cc.is_week_end());
        assert_eq!(cc.history(perp, 5, AdjustMode::Raw).len(), 3);
        assert!(cc.share_capital(perp).is_some());
        assert_eq!(cc.all_bars(&SecurityFilter::all_tradable()).len(), 3);
        assert!(cc.bar(perp).is_some());
        assert!(cc.index_bar(idx).is_none());
        cc.log(LogLevel::Info, "close");
    }

    ctx.set_day_phase(2, TradingPhase::AfterTrading);
    {
        let mut ac = AfterTradingContext::new(&mut ctx);
        assert!(ac.bar(perp).is_some());
        assert_eq!(ac.all_bars(&SecurityFilter::all_tradable()).len(), 3);
        assert!(ac.share_capital(perp).is_some());
        assert!(ac.index_bar(idx).is_none());
        ac.log(LogLevel::Info, "after");
    }

    ctx.set_day_phase(2, TradingPhase::Finish);
    {
        let mut fc = FinishContext::new(&mut ctx);
        assert_eq!(fc.trading_phase(), TradingPhase::Finish);
        fc.log(LogLevel::Info, "finish");
    }
    assert!(!ctx.submitted_orders().is_empty());
    assert!(!ctx.cancelled_orders().is_empty());
    assert!(!ctx.logs().is_empty());

    // Crypto smoke run covers full lifecycle.
    #[derive(Default)]
    struct CryptoSmoke;
    impl Strategy for CryptoSmoke {
        type Params = NoParams;
        fn metadata(&self) -> StrategyMeta {
            StrategyMeta {
                name: "crypto_smoke".into(),
                version: "1.0.0".into(),
                description: "smoke".into(),
            }
        }
    }
    let cs = crate::mock::run_smoke::<CryptoSmoke>("crypto", &["sig"]).unwrap();
    assert_eq!(cs.days, 3);
    assert!(cs.param_specs.is_empty());
}

#[test]
fn abi_v5_future_orders_mock_subportfolios_and_phase_masks() {
    let if_sym = Symbol::from_str("IF2403.CCFX");
    let idx_sym = Symbol::from_str("000300.SH");

    let open_long = OrderRequest::future_open(if_sym, PositionSide::Long, 2, OrderType::Market)
        .with_subportfolio(1);
    assert_eq!(open_long.side, Side::Buy);
    assert_eq!(open_long.position_side, PositionSide::Long);
    assert_eq!(open_long.position_effect, PositionEffect::Open);
    assert_eq!(open_long.subportfolio_index, 1);

    let open_short = OrderRequest::future_open(if_sym, PositionSide::Short, 3, OrderType::Market);
    assert_eq!(open_short.side, Side::Sell);
    assert_eq!(open_short.position_effect, PositionEffect::Open);

    let close_short = OrderRequest::future_close(if_sym, PositionSide::Short, 1, OrderType::Market);
    assert_eq!(close_short.side, Side::Buy);
    assert_eq!(close_short.position_effect, PositionEffect::Close);

    let close_t =
        OrderRequest::future_close_today(if_sym, PositionSide::Long, 1, OrderType::Market);
    assert_eq!(close_t.side, Side::Sell);
    assert_eq!(close_t.position_effect, PositionEffect::CloseToday);

    let close_y =
        OrderRequest::future_close_yesterday(if_sym, PositionSide::Short, 1, OrderType::Market);
    assert_eq!(close_y.side, Side::Buy);
    assert_eq!(close_y.position_effect, PositionEffect::CloseYesterday);

    let mut ctx = crate::mock::MockContext::synthetic("cn_a", &[])
        .with_futures_subportfolio(Money::cny_yuan(200_000));
    assert_eq!(ctx.subportfolios().len(), 2);
    assert_eq!(ctx.subportfolios()[1].kind, SubPortfolioKind::IndexFutures);
    assert_eq!(ctx.account().total_equity, Money::cny_yuan(1_200_000));

    let d0 = DateInt::from_ymd(2024, 1, 2).unwrap();
    let d1 = DateInt::from_ymd(2024, 1, 3).unwrap();
    let mk_fbar = |d: DateInt, px: i64| FutureBarView {
        symbol: if_sym,
        trade_date: d,
        pre_close: Price::cny_raw(px * 10_000),
        pre_settle: Price::cny_raw(px * 10_000),
        open: Price::cny_raw((px + 10) * 10_000),
        high: Price::cny_raw((px + 30) * 10_000),
        low: Price::cny_raw((px - 20) * 10_000),
        close: Price::cny_raw((px + 15) * 10_000),
        settle: Price::cny_raw((px + 12) * 10_000),
        volume: Qty::shares(10_000),
        amount: Money::cny_yuan(1_000_000_000),
        open_interest: Qty::shares(50_000),
        limit_up: Price::cny_raw((px + 300) * 10_000),
        limit_down: Price::cny_raw((px - 300) * 10_000),
    };
    ctx.add_future(
        FutureInfoView {
            symbol: if_sym,
            product: FutureProduct::If,
            underlying_index: idx_sym,
            multiplier: 300,
            tick_size: Price::cny_raw(2_000),
            list_date: d0,
            delist_date: DateInt::from_ymd(2024, 3, 15).unwrap(),
            last_delivery_date: DateInt::from_ymd(2024, 3, 15).unwrap(),
        },
        vec![mk_fbar(d0, 3500), mk_fbar(d1, 3512)],
    );
    ctx.set_future_position(
        1,
        FuturePositionView {
            subportfolio_index: 1,
            symbol: if_sym,
            side: PositionSide::Short,
            total_qty: Qty::shares(2),
            yesterday_qty: Qty::shares(2),
            today_qty: Qty::shares(0),
            multiplier: 300,
            avg_open_price: Price::cny_raw(3500 * 10_000),
            pre_settle: Price::cny_raw(3500 * 10_000),
            last_price: Price::cny_raw(3500 * 10_000),
            notional_value: Money::cny_yuan(2_100_000),
            margin_used: Money::cny_yuan(252_000),
            unrealized_pnl: Money::zero(Currency::Cny, 4),
        },
    );

    ctx.set_day_phase(0, TradingPhase::BeforeTrading);
    {
        let mut bc = BeforeTradingContext::new(&mut ctx);
        assert_eq!(bc.dominant_future(FutureProduct::If), Some(if_sym));
        let pre = bc.future_bar(if_sym).unwrap();
        assert_eq!(pre.pre_settle(), Price::cny_raw(3500 * 10_000));
        assert_eq!(bc.future_history(if_sym, 5).len(), 0);
        // Transfer between subportfolios.
        assert!(bc.transfer_cash(0, 0, Money::cny_yuan(1)).is_err());
        assert!(bc.transfer_cash(0, 1, Money::cny_yuan(0)).is_err());
        assert!(bc.transfer_cash(0, 5, Money::cny_yuan(1)).is_err());
        assert!(bc.transfer_cash(0, 1, Money::cny_yuan(5_000_000)).is_err());
        bc.transfer_cash(0, 1, Money::cny_yuan(50_000)).unwrap();
        assert_eq!(
            bc.subportfolios()[0].available_cash,
            Money::cny_yuan(950_000)
        );
        assert_eq!(
            bc.subportfolios()[1].available_cash,
            Money::cny_yuan(250_000)
        );
        // Exercise every PreOpenFutureBarView accessor.
        assert_eq!(pre.symbol(), if_sym);
        assert_eq!(pre.trade_date(), d0);
        assert_eq!(pre.pre_close(), Price::cny_raw(3500 * 10_000));
        assert_eq!(pre.pre_close_opt(), Some(Price::cny_raw(3500 * 10_000)));
        assert_eq!(pre.pre_settle_opt(), Some(Price::cny_raw(3500 * 10_000)));
        assert_eq!(pre.limit_up(), Price::cny_raw(3800 * 10_000));
        assert_eq!(pre.limit_up_opt(), Some(Price::cny_raw(3800 * 10_000)));
        assert_eq!(pre.limit_down(), Price::cny_raw(3200 * 10_000));
        assert_eq!(pre.limit_down_opt(), Some(Price::cny_raw(3200 * 10_000)));
        // Negative target_lots & out-of-range pindex rejected.
        assert!(
            bc.order_future_target_lots(1, if_sym, PositionSide::Short, -1, OrderType::Market)
                .is_err()
        );
        assert!(
            bc.order_future_target_lots(300, if_sym, PositionSide::Short, 1, OrderType::Market)
                .is_err()
        );
        // Zero delta when already holding 2 short.
        assert_eq!(
            bc.order_future_target_lots(1, if_sym, PositionSide::Short, 2, OrderType::Market)
                .unwrap(),
            None
        );
        // Close 1 lot via target lots (from 2 short down to 1 short).
        let oid = bc
            .order_future_target_lots(1, if_sym, PositionSide::Short, 1, OrderType::Market)
            .unwrap();
        assert_eq!(oid, Some(1));
        // Open 2 long lots via target lots (from 0 long to 2 long).
        let oid2 = bc
            .order_future_target_lots(1, if_sym, PositionSide::Long, 2, OrderType::Market)
            .unwrap();
        assert_eq!(oid2, Some(2));
        // Exercise submit_order_in error path for pindex > 255.
        assert!(bc.submit_order_in(300, &open_long).is_err());
    }
    assert_eq!(
        ctx.submitted_orders()[0].position_effect,
        PositionEffect::Close
    );
    assert_eq!(ctx.submitted_orders()[0].side, Side::Buy);
    assert_eq!(ctx.submitted_orders()[0].qty, Qty::shares(1));
    assert_eq!(
        ctx.submitted_orders()[1].position_effect,
        PositionEffect::Open
    );
    assert_eq!(ctx.submitted_orders()[1].side, Side::Buy);
    assert_eq!(ctx.submitted_orders()[1].qty, Qty::shares(2));

    // Pending open orders adjust projected lots in order_future_target_lots.
    ctx.set_open_orders(vec![
        OrderView {
            order_id: 99,
            symbol: if_sym,
            side: Side::Buy,
            order_kind: OrderKind::Market,
            limit_price: Price::NONE,
            order_qty: Qty::shares(2),
            filled_qty: Qty::shares(0),
            avg_fill_price: Price::NONE,
            status: OrderStatus::Pending,
            reject_reason: RejectReason::None as u8,
            reduce_only: false,
            post_only: false,
            subportfolio_index: 1,
            position_side: PositionSide::Long,
            position_effect: PositionEffect::Open,
            tag: [0; 32],
            tag_len: 0,
        },
        OrderView {
            order_id: 100,
            symbol: if_sym,
            side: Side::Sell,
            order_kind: OrderKind::Market,
            limit_price: Price::NONE,
            order_qty: Qty::shares(1),
            filled_qty: Qty::shares(0),
            avg_fill_price: Price::NONE,
            status: OrderStatus::Pending,
            reject_reason: RejectReason::None as u8,
            reduce_only: false,
            post_only: false,
            subportfolio_index: 1,
            position_side: PositionSide::Long,
            position_effect: PositionEffect::Close,
            tag: [0; 32],
            tag_len: 0,
        },
    ]);
    ctx.set_day_phase(1, TradingPhase::OnBarOpen);
    {
        let mut oc = BarOpenContext::new(&mut ctx);
        let op = oc.future_bar(if_sym).unwrap();
        assert_eq!(op.symbol(), if_sym);
        assert_eq!(op.trade_date(), d1);
        assert_eq!(op.pre_close(), Price::cny_raw(3512 * 10_000));
        assert_eq!(op.pre_close_opt(), Some(Price::cny_raw(3512 * 10_000)));
        assert_eq!(op.pre_settle(), Price::cny_raw(3512 * 10_000));
        assert_eq!(op.pre_settle_opt(), Some(Price::cny_raw(3512 * 10_000)));
        assert_eq!(op.open(), Price::cny_raw(3522 * 10_000));
        assert_eq!(op.open_opt(), Some(Price::cny_raw(3522 * 10_000)));
        assert_eq!(op.limit_up(), Price::cny_raw(3812 * 10_000));
        assert_eq!(op.limit_up_opt(), Some(Price::cny_raw(3812 * 10_000)));
        assert_eq!(op.limit_down(), Price::cny_raw(3212 * 10_000));
        assert_eq!(op.limit_down_opt(), Some(Price::cny_raw(3212 * 10_000)));
        assert_eq!(oc.future_history(if_sym, 5).len(), 1);
        // Projected long = +2 (open) - 1 (close) = 1 -> target 1 produces None.
        assert_eq!(
            oc.order_future_target_lots(1, if_sym, PositionSide::Long, 1, OrderType::Market)
                .unwrap(),
            None
        );
    }

    ctx.set_day_phase(1, TradingPhase::OnBarClose);
    {
        let cc = BarCloseContext::new(&mut ctx);
        let full = cc.future_bar(if_sym).unwrap();
        assert_eq!(full.settle_opt(), Some(Price::cny_raw(3524 * 10_000)));
        assert_eq!(full.ref_price(), Some(Price::cny_raw(3524 * 10_000)));
        assert_eq!(cc.future_history(if_sym, 5).len(), 2);
        assert_eq!(cc.future_positions(1).len(), 1);
        assert!(cc.future_position(1, if_sym, PositionSide::Short).is_some());
        assert_eq!(cc.positions_in(1).len(), 0);
        assert!(cc.future_info(if_sym).is_some());
        // Exercise ref_price fallback chain.
        let mut fb = full;
        fb.settle = Price::NONE;
        assert_eq!(fb.ref_price(), Some(fb.close));
        fb.close = Price::NONE;
        assert_eq!(fb.ref_price(), Some(fb.open));
        fb.open = Price::NONE;
        assert_eq!(fb.ref_price(), Some(fb.pre_settle));
        fb.pre_settle = Price::NONE;
        assert_eq!(fb.ref_price(), None);
    }

    ctx.set_day_phase(1, TradingPhase::AfterTrading);
    {
        let ac = AfterTradingContext::new(&mut ctx);
        assert!(ac.future_bar(if_sym).is_some());
        assert_eq!(ac.future_history(if_sym, 5).len(), 2);
    }

    ctx.set_day_phase(0, TradingPhase::Init);
    {
        let ic = InitContext::new(&mut ctx);
        assert_eq!(ic.subportfolios().len(), 2);
        let if_info = ic.future_info(if_sym).unwrap();
        assert_eq!(if_info.underlying_index_opt(), Some(idx_sym));
        assert!(!idx_sym.is_none());
        assert!(idx_sym.is_some());
        assert_eq!(ic.dominant_future(FutureProduct::If), Some(if_sym));
    }

    // Exercise Symbol::NONE and treasury FutureProduct metadata / underlying_index_opt().
    assert!(Symbol::NONE.is_none());
    assert!(!Symbol::NONE.is_some());
    assert_eq!(Symbol::NONE.as_str(), "");
    for (p, code, is_eq) in [
        (FutureProduct::If, "IF", true),
        (FutureProduct::Ih, "IH", true),
        (FutureProduct::Ic, "IC", true),
        (FutureProduct::Im, "IM", true),
        (FutureProduct::Ts, "TS", false),
        (FutureProduct::Tf, "TF", false),
        (FutureProduct::T, "T", false),
        (FutureProduct::Tl, "TL", false),
    ] {
        assert_eq!(p.as_str(), code);
        assert_eq!(p.to_string(), code);
        assert_eq!(p.is_equity_index(), is_eq);
        assert_eq!(p.is_treasury(), !is_eq);
    }
    let t_sym = Symbol::from_str("T2406.CCFX");
    let t_info = FutureInfoView {
        symbol: t_sym,
        product: FutureProduct::T,
        underlying_index: Symbol::NONE,
        multiplier: 10_000,
        tick_size: Price::cny_raw(50),
        list_date: d0,
        delist_date: DateInt::from_ymd(2024, 6, 14).unwrap(),
        last_delivery_date: DateInt::from_ymd(2024, 6, 19).unwrap(),
    };
    assert_eq!(t_info.underlying_index_opt(), None);

    // Exercise FfiContext transfer_cash through HostVTable.
    let mut test_ctx = TestContext::default();
    let mut handle = HostContextHandle {
        ctx: (&raw mut test_ctx).cast(),
        vtable: &VTABLE,
    };
    let mut ffi_ctx = unsafe { FfiContext::new(&mut handle) };
    assert!(ffi_ctx.transfer_cash(0, 1, Money::cny_yuan(10)).is_err());
    assert!(ffi_ctx.subportfolios().is_empty());
    assert!(ffi_ctx.future_positions(0).is_empty());
    assert!(
        ffi_ctx
            .future_position(0, if_sym, PositionSide::Long)
            .is_none()
    );
    assert!(ffi_ctx.future_info(if_sym).is_none());
    assert!(ffi_ctx.dominant_future(FutureProduct::If).is_none());
    assert!(ffi_ctx.future_bar(if_sym).is_none());
    assert!(ffi_ctx.future_history(if_sym, 5).is_empty());
    assert_eq!(ffi_ctx.positions_in(1).len(), 0);
}

#[test]
fn cffex_futures_alias_and_product_defaults_keep_abi_v5() {
    assert_eq!(ABI_VERSION, 6);
    assert_eq!(
        SubPortfolioKind::CFFEX_FUTURES,
        SubPortfolioKind::IndexFutures
    );
    assert!(SubPortfolioKind::Stock.is_stock());
    assert!(!SubPortfolioKind::Stock.is_futures());
    assert!(!SubPortfolioKind::IndexFutures.is_stock());
    assert!(SubPortfolioKind::CFFEX_FUTURES.is_futures());

    assert_eq!(FutureProduct::ALL.len(), 8);
    for (p, mult, init_bps, maint_bps) in [
        (FutureProduct::If, 300, 1_200, 800),
        (FutureProduct::Ih, 300, 1_200, 800),
        (FutureProduct::Ic, 200, 1_200, 800),
        (FutureProduct::Im, 200, 1_200, 800),
        (FutureProduct::Ts, 20_000, 100, 50),
        (FutureProduct::Tf, 10_000, 200, 120),
        (FutureProduct::T, 10_000, 350, 200),
        (FutureProduct::Tl, 10_000, 450, 350),
    ] {
        assert_eq!(FutureProduct::parse(p.as_str()), Some(p));
        assert_eq!(p.as_str().parse::<FutureProduct>(), Ok(p));
        assert_eq!(p.default_multiplier(), mult);
        assert_eq!(p.default_initial_margin_rate_bps(), init_bps);
        assert_eq!(p.default_maintenance_margin_rate_bps(), maint_bps);
    }
    assert_eq!(FutureProduct::parse("CU"), None);
    assert!("if".parse::<FutureProduct>().is_err());

    // Same CFFEX futures subportfolio can hold both IF and T contracts simultaneously.
    let if_sym = Symbol::from_str("IF2406.CCFX");
    let t_sym = Symbol::from_str("T2406.CCFX");
    let mut ctx = crate::mock::MockContext::synthetic("cn_a", &[])
        .with_futures_subportfolio(Money::cny_yuan(500_000));
    let mk_pos = |symbol: Symbol, mult: i32, notional: i64, margin: i64| FuturePositionView {
        subportfolio_index: 1,
        symbol,
        side: PositionSide::Long,
        total_qty: Qty::shares(1),
        yesterday_qty: Qty::shares(1),
        today_qty: Qty::shares(0),
        multiplier: mult,
        avg_open_price: Price::cny_raw(100 * 10_000),
        pre_settle: Price::cny_raw(100 * 10_000),
        last_price: Price::cny_raw(100 * 10_000),
        notional_value: Money::cny_yuan(notional),
        margin_used: Money::cny_yuan(margin),
        unrealized_pnl: Money::cny_yuan(0),
    };
    ctx.set_future_position(1, mk_pos(if_sym, 300, 1_050_000, 126_000));
    ctx.set_future_position(1, mk_pos(t_sym, 10_000, 1_040_000, 36_400));
    assert_eq!(ctx.future_positions(1).len(), 2);
    assert!(ctx.future_position(1, if_sym, PositionSide::Long).is_some());
    assert!(ctx.future_position(1, t_sym, PositionSide::Long).is_some());
}

#[test]
fn ownership_type_masks_parse_display_and_mock_context() {
    assert_eq!(OwnershipType::ALL.len(), 6);
    assert_eq!(
        OwnershipType::MASK_SOE,
        OwnershipType::MASK_CENTRAL_SOE | OwnershipType::MASK_LOCAL_SOE
    );
    let mut union = 0u8;
    for kind in OwnershipType::ALL {
        let s = kind.as_str();
        assert_eq!(kind.to_string(), s);
        assert_eq!(OwnershipType::parse(s), Some(kind));
        assert_eq!(s.parse::<OwnershipType>(), Ok(kind));
        assert_eq!(
            kind.is_soe(),
            matches!(kind, OwnershipType::CentralSoe | OwnershipType::LocalSoe)
        );
        union |= kind.bit();
    }
    assert_eq!(union, OwnershipType::MASK_ALL);
    assert_eq!(OwnershipType::parse("soe"), None);
    assert!("soe".parse::<OwnershipType>().is_err());

    let f = SecurityFilter::stocks_only().with_ownership_mask(OwnershipType::MASK_SOE);
    assert_eq!(f.ownership_mask, OwnershipType::MASK_SOE);
    assert_eq!(SecurityFilter::default().ownership_mask, 0);

    let sym = Symbol::from_str("600000.SH");
    let mut ctx = crate::mock::MockContext::synthetic("cn_a", &[]);
    assert_eq!(ctx.ownership(sym), None);
    ctx.set_ownership(sym, OwnershipType::LocalSoe);
    ctx.set_day_phase(0, TradingPhase::Init);
    assert_eq!(
        InitContext::new(&mut ctx).ownership(sym),
        Some(OwnershipType::LocalSoe)
    );
}
