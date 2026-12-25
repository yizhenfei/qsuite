use crate::*;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
};

/// 离线单测与 `qsuite strategy check` 冒烟用模拟上下文。
/// 自动按当前 `TradingPhase` 应用与真实引擎一致的字段掩码，并记录查询过的因子槽位。
pub struct MockContext {
    dates: Vec<DateInt>,
    day_idx: usize,
    interval: BarIntervalView,
    phase: TradingPhase,
    securities: Vec<SecurityInfoView>,
    symbol_buf: Vec<Symbol>,
    bars_by_day: Vec<BTreeMap<Symbol, BarView>>,
    cached_all_bars: Vec<BarView>,
    history: BTreeMap<Symbol, Vec<HistoryBar>>,
    index_bars_by_day: Vec<BTreeMap<Symbol, IndexBarView>>,
    index_history: BTreeMap<Symbol, Vec<IndexBarView>>,
    share_capitals: BTreeMap<Symbol, ShareCapitalView>,
    crypto_quotes: BTreeMap<Symbol, CryptoQuoteView>,
    industries: BTreeMap<Symbol, IndustryView>,
    ownerships: BTreeMap<Symbol, OwnershipType>,
    factors: BTreeMap<String, Vec<FactorView>>,
    queried_slots: RefCell<BTreeSet<String>>,
    account: AccountView,
    positions: Vec<PositionView>,
    subportfolios: Vec<SubPortfolioView>,
    future_positions: Vec<Vec<FuturePositionView>>,
    future_infos: BTreeMap<Symbol, FutureInfoView>,
    dominant_futures: BTreeMap<FutureProduct, Symbol>,
    future_bars_by_day: Vec<BTreeMap<Symbol, FutureBarView>>,
    future_history: BTreeMap<Symbol, Vec<FutureBarView>>,
    open_orders: Vec<OrderView>,
    today_orders: Vec<OrderView>,
    today_fills: Vec<FillView>,
    submitted_orders: Vec<OrderRequest>,
    cancelled_orders: Vec<OrderId>,
    logs: Vec<(LogLevel, String)>,
    next_order_id: OrderId,
}

impl MockContext {
    pub fn new(dates: Vec<DateInt>) -> Self {
        let count = dates.len().max(1);
        let dates = if dates.is_empty() {
            vec![DateInt::from_ymd(2024, 1, 2).expect("valid date")]
        } else {
            dates
        };
        Self {
            dates,
            day_idx: 0,
            interval: BarIntervalView::D1,
            phase: TradingPhase::Init,
            securities: Vec::new(),
            symbol_buf: Vec::new(),
            bars_by_day: vec![BTreeMap::new(); count],
            cached_all_bars: Vec::new(),
            history: BTreeMap::new(),
            index_bars_by_day: vec![BTreeMap::new(); count],
            index_history: BTreeMap::new(),
            share_capitals: BTreeMap::new(),
            crypto_quotes: BTreeMap::new(),
            industries: BTreeMap::new(),
            ownerships: BTreeMap::new(),
            factors: BTreeMap::new(),
            queried_slots: RefCell::new(BTreeSet::new()),
            account: AccountView {
                initial_cash: Money::cny_yuan(1_000_000),
                available_cash: Money::cny_yuan(1_000_000),
                frozen_cash: Money::zero(Currency::Cny, 4),
                market_value: Money::zero(Currency::Cny, 4),
                total_equity: Money::cny_yuan(1_000_000),
                realized_pnl: Money::zero(Currency::Cny, 4),
                unrealized_pnl: Money::zero(Currency::Cny, 4),
                margin_used: Money::zero(Currency::Cny, 4),
                available_margin: Money::cny_yuan(1_000_000),
                effective_leverage_bps: 0,
                cumulative_funding: Money::zero(Currency::Cny, 4),
            },
            positions: Vec::new(),
            subportfolios: vec![SubPortfolioView {
                index: 0,
                kind: SubPortfolioKind::Stock,
                initial_cash: Money::cny_yuan(1_000_000),
                available_cash: Money::cny_yuan(1_000_000),
                frozen_cash: Money::zero(Currency::Cny, 4),
                margin_used: Money::zero(Currency::Cny, 4),
                available_margin: Money::cny_yuan(1_000_000),
                market_value: Money::zero(Currency::Cny, 4),
                long_notional: Money::zero(Currency::Cny, 4),
                short_notional: Money::zero(Currency::Cny, 4),
                total_equity: Money::cny_yuan(1_000_000),
                realized_pnl: Money::zero(Currency::Cny, 4),
                unrealized_pnl: Money::zero(Currency::Cny, 4),
            }],
            future_positions: vec![Vec::new()],
            future_infos: BTreeMap::new(),
            dominant_futures: BTreeMap::new(),
            future_bars_by_day: vec![BTreeMap::new(); count],
            future_history: BTreeMap::new(),
            open_orders: Vec::new(),
            today_orders: Vec::new(),
            today_fills: Vec::new(),
            submitted_orders: Vec::new(),
            cancelled_orders: Vec::new(),
            logs: Vec::new(),
            next_order_id: 1,
        }
    }

    /// 构造内置多日夹具（支持 `"cn_a"` 与 `"crypto"`）。
    pub fn synthetic(market: &str, factor_slots: &[&str]) -> Self {
        let dates = vec![
            DateInt::from_ymd(2024, 1, 2).expect("date"),
            DateInt::from_ymd(2024, 1, 3).expect("date"),
            DateInt::from_ymd(2024, 1, 4).expect("date"),
        ];
        let mut ctx = Self::new(dates.clone());
        if market == "crypto" {
            ctx.interval = BarIntervalView::H1;
            let cash = Money::from_raw(100_000 * 10_000, Currency::Usdt, CRYPTO_PRICE_SCALE);
            ctx.account = AccountView {
                initial_cash: cash,
                available_cash: cash,
                frozen_cash: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
                market_value: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
                total_equity: cash,
                realized_pnl: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
                unrealized_pnl: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
                margin_used: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
                available_margin: cash,
                effective_leverage_bps: 0,
                cumulative_funding: Money::zero(Currency::Usdt, CRYPTO_PRICE_SCALE),
            };
            let specs = [
                (
                    "BTCUSDT.BINANCE",
                    SecurityType::CryptoSpot,
                    Board::CryptoSpot,
                    40_000,
                ),
                (
                    "BTCUSDT-PERP.BINANCE",
                    SecurityType::CryptoPerp,
                    Board::CryptoPerp,
                    40_000,
                ),
                (
                    "ETHUSDT-PERP.BINANCE",
                    SecurityType::CryptoPerp,
                    Board::CryptoPerp,
                    2_500,
                ),
            ];
            for (idx, (code, st, board, px)) in specs.into_iter().enumerate() {
                let sym = Symbol::from_str(code);
                ctx.add_security(SecurityInfoView {
                    symbol: sym,
                    security_type: st,
                    exchange: Exchange::Binance,
                    board,
                    quote_currency: Currency::Usdt,
                    list_date: DateInt::from_ymd(2020, 1, 1).expect("date"),
                    delist_date: DateInt(DATE_NONE),
                    tick_size: Price::usdt_raw(100),
                    min_order_qty: Qty::from_raw(100_000, CRYPTO_QTY_SCALE),
                    order_qty_step: Qty::from_raw(100_000, CRYPTO_QTY_SCALE),
                    settlement_cycle: SettlementCycle::T0,
                    fee_type: if st == SecurityType::CryptoPerp {
                        FeeType::CryptoPerp
                    } else {
                        FeeType::CryptoSpot
                    },
                });
                let mut hist = Vec::new();
                for (di, &date) in dates.iter().enumerate() {
                    let base = px * 10_000;
                    let bar = BarView {
                        symbol: sym,
                        trade_date: date,
                        time_ms: i64::from(date.0) * 86_400_000,
                        pre_close: Price::usdt_raw(base),
                        open: Price::usdt_raw(base),
                        high: Price::usdt_raw(base + 10_000),
                        low: Price::usdt_raw(base - 10_000),
                        close: Price::usdt_raw(base + 5_000),
                        volume: Qty::from_raw(1_000 * 100_000_000, CRYPTO_QTY_SCALE),
                        amount: Money::usdt_raw(base * 100),
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                        has_price_limit: false,
                        limit_up: Price::NONE,
                        limit_down: Price::NONE,
                        unit_nav: Price::NONE,
                    };
                    ctx.bars_by_day[di].insert(sym, bar);
                    hist.push(HistoryBar {
                        trade_date: date,
                        time_ms: bar.time_ms,
                        pre_close: bar.pre_close,
                        open: bar.open,
                        high: bar.high,
                        low: bar.low,
                        close: bar.close,
                        volume: bar.volume,
                        amount: bar.amount,
                        trade_status: bar.trade_status,
                        unit_nav: Price::NONE,
                    });
                }
                ctx.history.insert(sym, hist);
                if st == SecurityType::CryptoPerp {
                    ctx.crypto_quotes.insert(
                        sym,
                        CryptoQuoteView {
                            symbol: sym,
                            time_ms: i64::from(dates[0].0) * 86_400_000,
                            mark_price: Price::usdt_raw(px * 10_000),
                            index_price: Price::usdt_raw(px * 10_000),
                            funding_rate_1e8: 10_000,
                            open_interest: Qty::from_raw(10_000 * 100_000_000, CRYPTO_QTY_SCALE),
                        },
                    );
                }
                for &slot in factor_slots {
                    let score = [1.0, 0.8, 0.6, 0.4].get(idx).copied().unwrap_or(0.2);
                    ctx.set_factor(slot, sym, score);
                }
            }
            return ctx;
        }

        let stocks = [("600000.SH", 10), ("000001.SZ", 12), ("300750.SZ", 180)];
        for (idx, (code, yuan)) in stocks.into_iter().enumerate() {
            let sym = Symbol::from_str(code);
            let exchange = if code.ends_with(".SH") {
                Exchange::Sse
            } else {
                Exchange::Szse
            };
            ctx.add_security(SecurityInfoView {
                symbol: sym,
                security_type: SecurityType::Stock,
                exchange,
                board: Board::Main,
                quote_currency: Currency::Cny,
                list_date: DateInt::from_ymd(2015, 1, 1).expect("date"),
                delist_date: DateInt(DATE_NONE),
                tick_size: Price::cny_raw(100),
                min_order_qty: Qty::shares(100),
                order_qty_step: Qty::shares(100),
                settlement_cycle: SettlementCycle::T1,
                fee_type: FeeType::Stock,
            });
            let mut hist = Vec::new();
            for (di, &date) in dates.iter().enumerate() {
                let p = Price::cny_yuan(yuan);
                let bar = BarView {
                    symbol: sym,
                    trade_date: date,
                    time_ms: i64::from(date.0) * 86_400_000,
                    pre_close: p,
                    open: p,
                    high: Price::cny_raw(p.raw() + 1_000),
                    low: Price::cny_raw(p.raw() - 1_000),
                    close: p,
                    volume: Qty::shares(1_000_000),
                    amount: Money::cny_yuan(10_000_000),
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                    has_price_limit: true,
                    limit_up: Price::cny_raw(p.raw() + p.raw() / 10),
                    limit_down: Price::cny_raw(p.raw() - p.raw() / 10),
                    unit_nav: Price::NONE,
                };
                ctx.bars_by_day[di].insert(sym, bar);
                hist.push(HistoryBar {
                    trade_date: date,
                    time_ms: bar.time_ms,
                    pre_close: bar.pre_close,
                    open: bar.open,
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                    volume: bar.volume,
                    amount: bar.amount,
                    trade_status: bar.trade_status,
                    unit_nav: Price::NONE,
                });
            }
            ctx.history.insert(sym, hist);
            let mcap = Money::cny_yuan(yuan * 1_000_000_000);
            ctx.share_capitals.insert(
                sym,
                ShareCapitalView {
                    symbol: sym,
                    total_shares: Qty::shares(1_000_000_000),
                    circulating_shares: Qty::shares(800_000_000),
                    total_market_cap: mcap,
                    circulating_market_cap: Money::cny_yuan(yuan * 800_000_000),
                    prev_total_market_cap: mcap,
                    prev_circulating_market_cap: Money::cny_yuan(yuan * 800_000_000),
                },
            );
            for &slot in factor_slots {
                let score = [1.0, 0.75, 0.5, 0.25].get(idx).copied().unwrap_or(0.1);
                ctx.set_factor(slot, sym, score);
            }
        }
        ctx
    }

    pub fn add_security(&mut self, info: SecurityInfoView) {
        self.symbol_buf.push(info.symbol);
        self.securities.push(info);
    }

    pub fn set_bar(&mut self, day_idx: usize, bar: BarView) {
        if let Some(slot) = self.bars_by_day.get_mut(day_idx) {
            slot.insert(bar.symbol, bar);
        }
        if day_idx == self.day_idx {
            self.refresh_cached_bars();
        }
    }

    pub fn set_share_capital(&mut self, view: ShareCapitalView) {
        self.share_capitals.insert(view.symbol, view);
    }

    pub fn set_ownership(&mut self, symbol: Symbol, ownership: OwnershipType) {
        self.ownerships.insert(symbol, ownership);
    }

    pub fn set_factor(&mut self, slot: &str, symbol: Symbol, value: f64) {
        let entries = self.factors.entry(slot.to_owned()).or_default();
        if let Some(existing) = entries.iter_mut().find(|v| v.symbol == symbol) {
            existing.value = value;
        } else {
            entries.push(FactorView { symbol, value });
        }
    }

    pub fn set_day_phase(&mut self, day_idx: usize, phase: TradingPhase) {
        self.day_idx = day_idx.min(self.dates.len().saturating_sub(1));
        self.phase = phase;
        self.refresh_cached_bars();
    }

    fn refresh_cached_bars(&mut self) {
        self.cached_all_bars.clear();
        if self.phase == TradingPhase::Init || self.phase == TradingPhase::Finish {
            return;
        }
        if let Some(day) = self.bars_by_day.get(self.day_idx) {
            let masked: Vec<BarView> = day.values().copied().map(|b| self.masked_bar(b)).collect();
            self.cached_all_bars = masked;
        }
    }

    pub fn set_cash(&mut self, cash: Money) {
        self.account.initial_cash = cash;
        self.account.available_cash = cash;
        self.account.total_equity = cash;
        if let Some(sub) = self.subportfolios.first_mut() {
            sub.initial_cash = cash;
            sub.available_cash = cash;
            sub.available_margin = cash;
            sub.total_equity = cash;
        }
    }

    pub fn with_futures_subportfolio(mut self, cash: Money) -> Self {
        let index = self.subportfolios.len() as u8;
        let zero = Money::zero(cash.currency, cash.scale);
        self.subportfolios.push(SubPortfolioView {
            index,
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: cash,
            available_cash: cash,
            frozen_cash: zero,
            margin_used: zero,
            available_margin: cash,
            market_value: zero,
            long_notional: zero,
            short_notional: zero,
            total_equity: cash,
            realized_pnl: zero,
            unrealized_pnl: zero,
        });
        self.future_positions.push(Vec::new());
        if let Ok(total) = self.account.total_equity.checked_add(cash) {
            self.account.initial_cash = total;
            self.account.total_equity = total;
        }
        if let Ok(avail) = self.account.available_cash.checked_add(cash) {
            self.account.available_cash = avail;
            self.account.available_margin = avail;
        }
        self
    }

    pub fn add_future(&mut self, info: FutureInfoView, bars: Vec<FutureBarView>) {
        self.dominant_futures.insert(info.product, info.symbol);
        self.future_infos.insert(info.symbol, info);
        for (di, bar) in bars.iter().enumerate() {
            if let Some(day) = self.future_bars_by_day.get_mut(di) {
                day.insert(info.symbol, *bar);
            }
        }
        self.future_history.insert(info.symbol, bars);
    }

    pub fn set_future_position(&mut self, pindex: usize, pos: FuturePositionView) {
        if let Some(list) = self.future_positions.get_mut(pindex) {
            if let Some(existing) = list
                .iter_mut()
                .find(|p| p.symbol == pos.symbol && p.side == pos.side)
            {
                *existing = pos;
            } else {
                list.push(pos);
            }
        }
    }

    pub fn set_open_orders(&mut self, orders: Vec<OrderView>) {
        self.open_orders = orders;
    }

    fn masked_future_bar(&self, mut bar: FutureBarView) -> FutureBarView {
        let include_close = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading
        );
        if self.phase == TradingPhase::BeforeTrading {
            bar.open = Price::NONE;
        }
        if !include_close {
            bar.high = Price::NONE;
            bar.low = Price::NONE;
            bar.close = Price::NONE;
            bar.settle = Price::NONE;
            bar.volume = Qty::NONE;
            bar.amount = Money::NONE;
            bar.open_interest = Qty::NONE;
        }
        bar
    }

    pub fn submitted_orders(&self) -> &[OrderRequest] {
        &self.submitted_orders
    }

    pub fn cancelled_orders(&self) -> &[OrderId] {
        &self.cancelled_orders
    }

    pub fn logs(&self) -> &[(LogLevel, String)] {
        &self.logs
    }

    pub fn queried_factor_slots(&self) -> BTreeSet<String> {
        self.queried_slots.borrow().clone()
    }

    fn masked_bar(&self, mut bar: BarView) -> BarView {
        let include_close = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading
        );
        let hide_open = matches!(self.phase, TradingPhase::BeforeTrading | TradingPhase::Init);
        if hide_open {
            bar.open = Price::NONE;
        }
        if !include_close {
            bar.high = Price::NONE;
            bar.low = Price::NONE;
            bar.close = Price::NONE;
            bar.volume = Qty::NONE;
            bar.amount = Money::NONE;
            bar.unit_nav = Price::NONE;
        }
        bar
    }

    fn masked_index_bar(&self, mut bar: IndexBarView) -> IndexBarView {
        let include_close = matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading
        );
        if self.phase == TradingPhase::BeforeTrading {
            bar.open = Price::NONE;
        }
        if !include_close {
            bar.high = Price::NONE;
            bar.low = Price::NONE;
            bar.close = Price::NONE;
            bar.volume = Qty::NONE;
            bar.amount = Money::NONE;
        }
        bar
    }
}

impl StrategyContext for MockContext {
    fn current_date(&self) -> DateInt {
        self.dates[self.day_idx]
    }
    fn current_time_ms(&self) -> i64 {
        i64::from(self.current_date().0) * 86_400_000
    }
    fn bar_interval(&self) -> BarIntervalView {
        self.interval
    }
    fn trading_phase(&self) -> TradingPhase {
        self.phase
    }
    fn trade_day_index(&self) -> usize {
        self.day_idx
    }
    fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
        self.day_idx
            .checked_sub(offset)
            .and_then(|idx| self.dates.get(idx).copied())
    }
    fn is_month_start(&self) -> bool {
        self.day_idx == 0
    }
    fn is_month_end(&self) -> bool {
        self.day_idx + 1 == self.dates.len()
    }
    fn is_week_start(&self) -> bool {
        self.day_idx == 0
    }
    fn is_week_end(&self) -> bool {
        self.day_idx + 1 == self.dates.len()
    }
    fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
        self.securities.iter().find(|s| s.symbol == symbol).copied()
    }
    fn all_securities(&self, _filter: &SecurityFilter) -> &[Symbol] {
        &self.symbol_buf
    }
    fn index_constituents(&self, _index_id: Symbol) -> &[Symbol] {
        &self.symbol_buf
    }
    fn industry(&self, symbol: Symbol) -> Option<IndustryView> {
        self.industries.get(&symbol).copied()
    }
    fn ownership(&self, symbol: Symbol) -> Option<OwnershipType> {
        self.ownerships.get(&symbol).copied()
    }
    fn share_capital(&self, symbol: Symbol) -> Option<ShareCapitalView> {
        let mut sc = self.share_capitals.get(&symbol).copied()?;
        if !matches!(
            self.phase,
            TradingPhase::OnBarClose | TradingPhase::AfterTrading
        ) {
            sc.total_market_cap = Money::NONE;
            sc.circulating_market_cap = Money::NONE;
        }
        Some(sc)
    }
    fn bar(&self, symbol: Symbol) -> Option<BarView> {
        if self.phase == TradingPhase::Init || self.phase == TradingPhase::Finish {
            return None;
        }
        self.bars_by_day
            .get(self.day_idx)?
            .get(&symbol)
            .copied()
            .map(|b| self.masked_bar(b))
    }
    fn all_bars(&self, _filter: &SecurityFilter) -> &[BarView] {
        &self.cached_all_bars
    }
    fn history(&self, symbol: Symbol, count: usize, _adj: AdjustMode) -> &[HistoryBar] {
        let Some(rows) = self.history.get(&symbol) else {
            return &[];
        };
        let end = self.day_idx
            + usize::from(matches!(
                self.phase,
                TradingPhase::OnBarClose | TradingPhase::AfterTrading | TradingPhase::Finish
            ));
        let end = end.min(rows.len());
        let start = end.saturating_sub(count);
        &rows[start..end]
    }
    fn crypto_quote(&self, symbol: Symbol) -> Option<CryptoQuoteView> {
        self.crypto_quotes.get(&symbol).copied()
    }
    fn index_bar(&self, index_id: Symbol) -> Option<IndexBarView> {
        if self.phase == TradingPhase::Init || self.phase == TradingPhase::Finish {
            return None;
        }
        self.index_bars_by_day
            .get(self.day_idx)?
            .get(&index_id)
            .copied()
            .map(|b| self.masked_index_bar(b))
    }
    fn index_history(&self, index_id: Symbol, count: usize) -> &[IndexBarView] {
        let Some(rows) = self.index_history.get(&index_id) else {
            return &[];
        };
        let start = rows.len().saturating_sub(count);
        &rows[start..]
    }
    fn account(&self) -> AccountView {
        self.account
    }
    fn position(&self, symbol: Symbol) -> Option<PositionView> {
        self.positions.iter().find(|p| p.symbol == symbol).copied()
    }
    fn positions(&self) -> &[PositionView] {
        &self.positions
    }
    fn subportfolios(&self) -> &[SubPortfolioView] {
        &self.subportfolios
    }
    fn positions_in(&self, pindex: usize) -> &[PositionView] {
        if pindex == 0 { &self.positions } else { &[] }
    }
    fn future_positions(&self, pindex: usize) -> &[FuturePositionView] {
        self.future_positions.get(pindex).map_or(&[], Vec::as_slice)
    }
    fn future_position(
        &self,
        pindex: usize,
        symbol: Symbol,
        side: PositionSide,
    ) -> Option<FuturePositionView> {
        self.future_positions
            .get(pindex)?
            .iter()
            .find(|p| p.symbol == symbol && p.side == side)
            .copied()
    }
    fn future_info(&self, symbol: Symbol) -> Option<FutureInfoView> {
        self.future_infos.get(&symbol).copied()
    }
    fn dominant_future(&self, product: FutureProduct) -> Option<Symbol> {
        self.dominant_futures.get(&product).copied()
    }
    fn future_bar(&self, symbol: Symbol) -> Option<FutureBarView> {
        if self.phase == TradingPhase::Init || self.phase == TradingPhase::Finish {
            return None;
        }
        self.future_bars_by_day
            .get(self.day_idx)?
            .get(&symbol)
            .copied()
            .map(|b| self.masked_future_bar(b))
    }
    fn future_history(&self, symbol: Symbol, count: usize) -> &[FutureBarView] {
        let Some(rows) = self.future_history.get(&symbol) else {
            return &[];
        };
        let end = self.day_idx
            + usize::from(matches!(
                self.phase,
                TradingPhase::OnBarClose | TradingPhase::AfterTrading | TradingPhase::Finish
            ));
        let end = end.min(rows.len());
        let start = end.saturating_sub(count);
        &rows[start..end]
    }
    fn open_orders(&self) -> &[OrderView] {
        &self.open_orders
    }
    fn today_orders(&self) -> &[OrderView] {
        &self.today_orders
    }
    fn today_fills(&self) -> &[FillView] {
        &self.today_fills
    }
    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
        self.queried_slots.borrow_mut().insert(name.to_owned());
        self.factors
            .get(name)?
            .iter()
            .find(|v| v.symbol == symbol)
            .map(|v| v.value)
    }
    fn factors(&self, name: &str) -> &[FactorView] {
        self.queried_slots.borrow_mut().insert(name.to_owned());
        self.factors.get(name).map_or(&[], Vec::as_slice)
    }
    fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
        let id = self.next_order_id;
        self.next_order_id += 1;
        self.submitted_orders.push(*req);
        Ok(id)
    }
    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()> {
        self.cancelled_orders.push(order_id);
        Ok(())
    }
    fn transfer_cash(
        &mut self,
        from_pindex: usize,
        to_pindex: usize,
        amount: Money,
    ) -> StrategyResult<()> {
        if from_pindex == to_pindex {
            return Err("source and destination subportfolios must differ".into());
        }
        if !amount.is_positive() {
            return Err("transfer amount must be positive".into());
        }
        if from_pindex >= self.subportfolios.len() || to_pindex >= self.subportfolios.len() {
            return Err("subportfolio index out of range".into());
        }
        let available = self.subportfolios[from_pindex].available_cash;
        let next_from = available.checked_sub(amount)?;
        if next_from.is_negative() {
            return Err("insufficient cash for transfer".into());
        }
        let next_to = self.subportfolios[to_pindex]
            .available_cash
            .checked_add(amount)?;
        let from_eq = self.subportfolios[from_pindex]
            .total_equity
            .checked_sub(amount)?;
        let to_eq = self.subportfolios[to_pindex]
            .total_equity
            .checked_add(amount)?;
        self.subportfolios[from_pindex].available_cash = next_from;
        self.subportfolios[from_pindex].available_margin = next_from;
        self.subportfolios[from_pindex].total_equity = from_eq;
        self.subportfolios[to_pindex].available_cash = next_to;
        self.subportfolios[to_pindex].available_margin = next_to;
        self.subportfolios[to_pindex].total_equity = to_eq;
        Ok(())
    }
    fn log(&mut self, level: LogLevel, message: &str) {
        self.logs.push((level, message.to_owned()));
    }
}

/// 冒烟执行摘要。
#[derive(Debug, Clone)]
pub struct SmokeSummary {
    pub days: usize,
    pub orders_submitted: usize,
    pub logs_emitted: usize,
    pub queried_slots: Vec<String>,
    pub param_specs: Vec<ParamSpec>,
}

/// 用内置 `MockContext` 驱动策略跑通 3 个合成交易日全生命周期。
pub fn run_smoke<S: Strategy + Default>(
    market: &str,
    declared_slots: &[&str],
) -> StrategyResult<SmokeSummary> {
    let mut strategy = S::default();
    let mut ctx = MockContext::synthetic(market, declared_slots);
    let days = ctx.dates.len();
    let params = BTreeMap::new();
    let param_specs = strategy.param_specs();

    ctx.set_day_phase(0, TradingPhase::Init);
    {
        let mut init_ctx = InitContext::new(&mut ctx);
        strategy.init_raw(&mut init_ctx, &params)?;
    }

    for day in 0..days {
        ctx.set_day_phase(day, TradingPhase::BeforeTrading);
        {
            let mut c = BeforeTradingContext::new(&mut ctx);
            strategy.on_before_trading(&mut c)?;
        }
        ctx.set_day_phase(day, TradingPhase::OnBarOpen);
        {
            let mut c = BarOpenContext::new(&mut ctx);
            strategy.on_bar_open(&mut c)?;
        }
        ctx.set_day_phase(day, TradingPhase::OnBarClose);
        {
            let mut c = BarCloseContext::new(&mut ctx);
            strategy.on_bar_close(&mut c)?;
        }
        ctx.set_day_phase(day, TradingPhase::AfterTrading);
        {
            let mut c = AfterTradingContext::new(&mut ctx);
            strategy.on_after_trading(&mut c)?;
        }
    }

    ctx.set_day_phase(days.saturating_sub(1), TradingPhase::Finish);
    {
        let mut c = FinishContext::new(&mut ctx);
        strategy.on_finish(&mut c)?;
    }

    Ok(SmokeSummary {
        days,
        orders_submitted: ctx.submitted_orders().len(),
        logs_emitted: ctx.logs().len(),
        queried_slots: ctx.queried_factor_slots().into_iter().collect(),
        param_specs,
    })
}
