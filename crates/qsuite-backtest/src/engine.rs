use std::{
    borrow::Cow,
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub const POSITIONS_CSV_HEADER: &str = "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name";

use qsuite_core::TradeDate;
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    AccountView, AdjustMode, AfterTradingContext, BarCloseContext, BarIntervalView, BarOpenContext,
    BarView, BeforeTradingContext, CryptoQuoteView, Currency, DateInt, FactorView, FillView,
    FinishContext, FutureBarView, FutureInfoView, FuturePositionView, FutureProduct, HistoryBar,
    IndexBarView, IndustryView, InitContext, LogLevel, Money, OrderId, OrderRequest, OrderStatus,
    OrderView, OwnershipType, PositionSide, PositionView, SecurityFilter, SecurityInfoView,
    ShareCapitalView, Strategy, StrategyContext, StrategyMeta, StrategyResult, SubPortfolioView,
    Symbol, TradingPhase,
};
use rust_decimal::Decimal;

use crate::{
    Account, BacktestConfig, BacktestError, BacktestMetrics, CashTransferEvent, DailyEquityRow,
    DailyFactorTable, FillRecord, FutureAccount, MarketView, OrderRecord, SettlementEvent,
    StrategyLogEntry, SubPortfolio, SubPortfolioKind, broker::Broker, metrics, sdk_raw, symbol,
};

#[derive(Debug, Clone)]
pub struct BacktestResult {
    pub strategy_meta: StrategyMeta,
    pub config: BacktestConfig,
    pub params: BTreeMap<String, String>,
    pub data_latest_date: TradeDate,
    pub metrics: BacktestMetrics,
    pub holdings_attribution: Option<qsuite_backtest_types::HoldingsAttribution>,
    pub equity_curve: Vec<DailyEquityRow>,
    pub orders: Vec<OrderRecord>,
    pub fills: Vec<FillRecord>,
    pub final_positions: Vec<PositionView>,
    pub settlement_events: Vec<SettlementEvent>,
    pub logs: Vec<StrategyLogEntry>,
}

pub struct BacktestEngine;

impl BacktestEngine {
    pub fn run<S: Strategy>(
        store: &DataStore,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
    ) -> Result<BacktestResult, BacktestError> {
        Self::run_with_log_writer(store, config, strategy, params, Some(&mut io::stderr()))
    }

    pub fn run_with_log_writer<S: Strategy, W: Write>(
        store: &DataStore,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
    ) -> Result<BacktestResult, BacktestError> {
        Self::run_with_options(store, config, strategy, params, log_writer, None)
    }
    pub fn run_with_options<S: Strategy, W: Write>(
        store: &DataStore,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
        stop: Option<&AtomicBool>,
    ) -> Result<BacktestResult, BacktestError> {
        let check_stop = || {
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                Err(BacktestError::Cancelled)
            } else {
                Ok(())
            }
        };
        config.validate()?;
        check_stop()?;
        let market = MarketView::load_with_benchmark(
            store,
            config.start_date,
            config.end_date,
            config.lookback_days,
            config.benchmark,
        )?;
        Self::run_with_market_view(market, config, strategy, params, log_writer, stop)
    }

    pub fn run_with_market_view<S: Strategy, W: Write>(
        market: MarketView,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
        stop: Option<&AtomicBool>,
    ) -> Result<BacktestResult, BacktestError> {
        Self::run_with_market_view_progress(
            market, config, strategy, params, log_writer, stop, None,
        )
    }

    pub fn run_with_market_view_progress<S: Strategy, W: Write>(
        market: MarketView,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
        stop: Option<&AtomicBool>,
        on_progress: Option<&mut dyn FnMut(usize, usize)>,
    ) -> Result<BacktestResult, BacktestError> {
        Self::run_with_outputs(
            market,
            config,
            strategy,
            params,
            (log_writer, None),
            stop,
            on_progress,
        )
    }

    pub fn run_with_outputs<S: Strategy, W: Write>(
        market: MarketView,
        config: BacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        (log_writer, mut positions): (Option<&mut W>, Option<&mut dyn Write>),
        stop: Option<&AtomicBool>,
        mut on_progress: Option<&mut dyn FnMut(usize, usize)>,
    ) -> Result<BacktestResult, BacktestError> {
        if let Some(out) = positions.as_deref_mut() {
            writeln!(out, "{POSITIONS_CSV_HEADER}")?;
        }
        let check_stop = || {
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                Err(BacktestError::Cancelled)
            } else {
                Ok(())
            }
        };
        config.validate()?;
        check_stop()?;
        if config.has_futures_subportfolio() && !market.has_futures_tables() {
            return Err(BacktestError::InvalidConfig(
                "futures subportfolio (index_futures / cffex_futures) requires future_contract, future_daily_bar, and future_dominant tables".into(),
            ));
        }
        let trading_days = market.trading_days().to_vec();
        let subportfolios = config
            .effective_subportfolios()
            .into_iter()
            .map(|cfg| match cfg.kind {
                SubPortfolioKind::Stock => Ok(SubPortfolio::Stock(Account::new(cfg.initial_cash)?)),
                SubPortfolioKind::IndexFutures => Ok(SubPortfolio::IndexFutures(
                    FutureAccount::new(cfg.initial_cash)?,
                )),
            })
            .collect::<Result<Vec<_>, BacktestError>>()?;
        let mut ctx = EngineContext {
            market,
            factors: &config.factors,
            date: trading_days[0],
            next_date: None,
            initial_cash: config.initial_cash,
            subportfolios,
            subportfolio_views: Vec::new(),
            positions_by_sub: Vec::new(),
            future_positions_by_sub: Vec::new(),
            broker: Broker::default(),
            positions: Vec::new(),
            open_orders: Vec::new(),
            today_orders: Vec::new(),
            today_fills: Vec::new(),
            pending_transfers: Vec::new(),
            logs: LogSink {
                writer: log_writer.map(|writer| writer as &mut dyn Write),
                entries: Vec::new(),
                error: None,
                level: config.log_enabled.then_some(config.log_level),
            },
        };
        ctx.refresh_accounts();
        let strategy_meta = strategy.metadata();
        ctx.phase(TradingPhase::Init)?;
        check_stop()?;
        let init = strategy.init_raw(&mut InitContext::new(&mut ctx), params);
        ctx.callback_result("init", init)?;

        let mut equity_curve = Vec::with_capacity(trading_days.len());
        let mut settlement_events = Vec::new();
        settlement_events.append(&mut ctx.pending_transfers);
        let mut attribution = config.holdings_attribution.then(|| {
            crate::attribution::Attribution::new(config.initial_cash, config.max_volume_ratio)
        });
        let benchmark = config.benchmark.map(symbol);
        let benchmark_initial_close =
            benchmark.and_then(|sym| ctx.market.benchmark_initial_close(sym));
        for (index, &date) in trading_days.iter().enumerate() {
            check_stop()?;
            ctx.date = date;
            ctx.next_date = trading_days.get(index + 1).copied();
            for sub in &mut ctx.subportfolios {
                match sub {
                    SubPortfolio::Stock(account) => {
                        settlement_events.extend(account.settle_before_trading(
                            &ctx.market,
                            date,
                            config.delist_recovery_ratio,
                            config.dividend_tax,
                        )?);
                    }
                    SubPortfolio::IndexFutures(fut) => fut.start_day(),
                }
            }
            ctx.broker.start_day(date);
            ctx.today_fills.clear();
            ctx.refresh_orders();
            ctx.refresh_accounts();
            ctx.phase(TradingPhase::BeforeTrading)?;
            let pre_open = strategy.on_before_trading(&mut BeforeTradingContext::new(&mut ctx));
            ctx.callback_result("on_before_trading", pre_open)?;

            ctx.phase(TradingPhase::OnBarOpen)?;
            let open = strategy.on_bar_open(&mut BarOpenContext::new(&mut ctx));
            ctx.callback_result("on_bar_open", open)?;

            ctx.phase(TradingPhase::OnBarClose)?;
            let fill_start = ctx.broker.fills.len();
            let matching = ctx
                .broker
                .match_day(&ctx.market, &mut ctx.subportfolios, &config, date);
            for &order_index in &ctx.broker.day_orders {
                let order = &ctx.broker.orders[order_index];
                if order.status == OrderStatus::Rejected {
                    ctx.logs.emit(
                        date,
                        TradingPhase::OnBarClose,
                        LogLevel::Warn,
                        format!(
                            "order {} {} rejected: {:?}",
                            order.order_id, order.symbol, order.reject_reason
                        ),
                    );
                }
            }
            let turnover_amount = matching?;
            ctx.today_fills.extend(
                ctx.broker.fills[fill_start..]
                    .iter()
                    .map(FillRecord::to_view),
            );
            ctx.refresh_orders();
            let mut eod_events = Vec::new();
            for (pidx, sub) in ctx.subportfolios.iter_mut().enumerate() {
                match sub {
                    SubPortfolio::Stock(account) => account.mark_to_market(&ctx.market, date),
                    SubPortfolio::IndexFutures(fut) => {
                        let (events, closed) =
                            fut.settle_eod(pidx as u8, &ctx.market, &config, date)?;
                        ctx.broker.closed_trades.extend(closed);
                        eod_events.extend(events);
                    }
                }
            }
            for ev in &eod_events {
                match ev {
                    SettlementEvent::FutureDelivery(fd) if fd.missing_bar => {
                        ctx.logs.emit(
                            date,
                            TradingPhase::OnBarClose,
                            LogLevel::Warn,
                            format!(
                                "future expiry delivery fallback sub={} {} {:?} qty={} settle_px={} (missing delist bar)",
                                fd.subportfolio_index,
                                fd.symbol,
                                fd.side,
                                fd.qty,
                                fd.settle_price
                            ),
                        );
                    }
                    SettlementEvent::FutureForceClose(fc) => {
                        ctx.logs.emit(
                            date,
                            TradingPhase::OnBarClose,
                            LogLevel::Warn,
                            format!(
                                "future force close sub={} {} {:?} qty={} px={} shortfall={}",
                                fc.subportfolio_index,
                                fc.symbol,
                                fc.side,
                                fc.qty,
                                fc.close_price,
                                fc.equity_shortfall
                            ),
                        );
                    }
                    _ => {}
                }
            }
            settlement_events.extend(eod_events);
            ctx.refresh_accounts();
            let cash: Decimal = ctx.subportfolios.iter().map(SubPortfolio::cash_total).sum();
            let margin_used: Decimal = ctx
                .subportfolios
                .iter()
                .map(SubPortfolio::margin_used)
                .sum();
            let market_value: Decimal = ctx
                .subportfolios
                .iter()
                .map(SubPortfolio::market_value)
                .sum();
            let future_pos_count: usize = ctx.future_positions_by_sub.iter().map(Vec::len).sum();
            let row = DailyEquityRow {
                trade_date: date,
                cash,
                market_value,
                total_equity: cash + margin_used + market_value,
                daily_return: None,
                benchmark_close: benchmark.and_then(|sym| ctx.market.benchmark_value_on(sym, date)),
                benchmark_nav: None,
                drawdown: 0.0,
                position_count: ctx.positions.len() + future_pos_count,
                turnover_amount,
                unrealized_pnl: Decimal::ZERO,
                margin_used,
                cumulative_funding: Decimal::ZERO,
            };
            if let Some(out) = positions.as_deref_mut() {
                write_positions(out, &ctx.market, &ctx.subportfolios, &row)?;
            }
            equity_curve.push(row);

            if let Some(stats) = attribution.as_mut() {
                stats.observe(
                    &ctx.market,
                    &ctx.positions,
                    &ctx.broker.fills[fill_start..],
                    date,
                    cash + margin_used + market_value,
                );
            }
            let close = strategy.on_bar_close(&mut BarCloseContext::new(&mut ctx));
            ctx.callback_result("on_bar_close", close)?;

            ctx.phase(TradingPhase::AfterTrading)?;
            let after = strategy.on_after_trading(&mut AfterTradingContext::new(&mut ctx));
            ctx.callback_result("on_after_trading", after)?;
            settlement_events.append(&mut ctx.pending_transfers);
            if let Some(cb) = &mut on_progress {
                cb(index + 1, trading_days.len());
            }
        }

        ctx.phase(TradingPhase::Finish)?;
        ctx.broker.finish();
        ctx.refresh_orders();
        let finish = strategy.on_finish(&mut FinishContext::new(&mut ctx));
        ctx.callback_result("on_finish", finish)?;
        settlement_events.append(&mut ctx.pending_transfers);
        ctx.logs.flush()?;

        let mut metrics = metrics::calculate(
            &mut equity_curve,
            config.initial_cash,
            config.risk_free_rate,
            config.risk_free_daily_method,
            benchmark_initial_close,
            &ctx.broker,
            &settlement_events,
        );
        let holdings_attribution = attribution.map(|a| a.finish());
        if let Some(ref attr) = holdings_attribution {
            use rust_decimal::prelude::ToPrimitive;
            metrics.capacity_wan = attr.capacity_wan.and_then(|d| d.to_f64());
        }
        Ok(BacktestResult {
            strategy_meta,
            params: params.clone(),
            data_latest_date: ctx.market.data_latest_date(),
            metrics,
            holdings_attribution,
            equity_curve,
            orders: ctx.broker.orders,
            fills: ctx.broker.fills,
            final_positions: ctx.positions,
            settlement_events,
            logs: ctx.logs.entries,
            config,
        })
    }
}

fn csv_field(value: &str) -> Cow<'_, str> {
    if value.contains([',', '"', '\n', '\r']) {
        Cow::Owned(format!("\"{}\"", value.replace('"', "\"\"")))
    } else {
        Cow::Borrowed(value)
    }
}

fn write_positions(
    out: &mut dyn Write,
    market: &MarketView,
    subportfolios: &[SubPortfolio],
    row: &DailyEquityRow,
) -> Result<(), BacktestError> {
    let mut count = 0usize;
    let mut stock_value = Decimal::ZERO;
    let fmt_weight = |amount: Decimal| -> Result<String, BacktestError> {
        if row.total_equity > Decimal::ZERO {
            let fraction = amount
                .checked_div(row.total_equity)
                .ok_or_else(|| io::Error::other("position weight overflow"))?;
            Ok(fraction
                .round_dp_with_strategy(12, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                .to_string())
        } else {
            Ok(String::new())
        }
    };
    for sub in subportfolios {
        match sub {
            SubPortfolio::Stock(account) => {
                for (&sym, p) in account.positions.iter().filter(|(_, p)| p.total_qty > 0) {
                    let amount = p.market_value();
                    stock_value += amount;
                    count += 1;
                    let weight = fmt_weight(amount)?;
                    let (sector_code, sector_name) = match market.sector_name(sym) {
                        Some(name) => (qsuite_core::sw_l1_sector_code(name).unwrap_or(""), name),
                        None => ("", ""),
                    };
                    writeln!(
                        out,
                        "{},{},{},{},{},{},{},{},{},{}",
                        row.trade_date,
                        p.security_id,
                        p.total_qty,
                        p.sellable_qty,
                        p.avg_cost,
                        p.last_price,
                        amount,
                        weight,
                        csv_field(sector_code),
                        csv_field(sector_name),
                    )?;
                }
            }
            SubPortfolio::IndexFutures(fut) => {
                for p in fut.positions.values() {
                    let qty = p.total_qty();
                    if qty <= 0 {
                        continue;
                    }
                    count += 1;
                    let signed_qty = match p.side {
                        PositionSide::Long => qty,
                        PositionSide::Short => -qty,
                    };
                    let weight = fmt_weight(p.margin_used)?;
                    writeln!(
                        out,
                        "{},{},{},{},{},{},{},{},,",
                        row.trade_date,
                        p.symbol,
                        signed_qty,
                        p.yesterday_qty,
                        p.avg_open_price,
                        p.last_price,
                        p.margin_used,
                        weight
                    )?;
                }
            }
        }
    }
    if count != row.position_count || stock_value != row.market_value {
        return Err(io::Error::other("daily positions disagree with account equity").into());
    }
    Ok(())
}

struct EngineContext<'a> {
    market: MarketView,
    factors: &'a BTreeMap<String, Arc<DailyFactorTable>>,
    date: TradeDate,
    next_date: Option<TradeDate>,
    initial_cash: Decimal,
    subportfolios: Vec<SubPortfolio>,
    subportfolio_views: Vec<SubPortfolioView>,
    positions_by_sub: Vec<Vec<PositionView>>,
    future_positions_by_sub: Vec<Vec<FuturePositionView>>,
    broker: Broker,
    positions: Vec<PositionView>,
    open_orders: Vec<OrderView>,
    today_orders: Vec<OrderView>,
    today_fills: Vec<FillView>,
    pending_transfers: Vec<SettlementEvent>,
    logs: LogSink<'a>,
}

impl EngineContext<'_> {
    fn refresh_accounts(&mut self) {
        self.subportfolio_views.clear();
        self.positions_by_sub.clear();
        self.future_positions_by_sub.clear();
        self.positions.clear();
        for (idx, sub) in self.subportfolios.iter().enumerate() {
            self.subportfolio_views
                .push(sub.subportfolio_view(idx as u8));
            match sub {
                SubPortfolio::Stock(account) => {
                    let pv = account.position_views();
                    if self.positions.is_empty() {
                        self.positions = pv.clone();
                    }
                    self.positions_by_sub.push(pv);
                    self.future_positions_by_sub.push(Vec::new());
                }
                SubPortfolio::IndexFutures(fut) => {
                    self.positions_by_sub.push(Vec::new());
                    self.future_positions_by_sub
                        .push(fut.position_views(idx as u8));
                }
            }
        }
    }

    fn phase(&mut self, phase: TradingPhase) -> Result<(), BacktestError> {
        self.market.set_day_phase(self.date, phase)
    }

    fn callback_result(
        &mut self,
        name: &str,
        result: StrategyResult<()>,
    ) -> Result<(), BacktestError> {
        if let Err(message) = result {
            let message = format!("callback {name} failed: {message}");
            self.log(LogLevel::Error, &message);
            let _ = self.logs.flush();
            return Err(BacktestError::StrategyError(message));
        }
        Ok(())
    }

    fn refresh_orders(&mut self) {
        self.open_orders.clear();
        self.open_orders.extend(
            self.broker
                .pending
                .iter()
                .map(|&index| &self.broker.orders[index])
                .filter(|order| order.status == OrderStatus::Pending)
                .map(OrderRecord::to_view),
        );
        self.today_orders.clear();
        self.today_orders.extend(
            self.broker
                .day_orders
                .iter()
                .map(|&index| self.broker.orders[index].to_view()),
        );
    }
}

struct LogSink<'a> {
    writer: Option<&'a mut dyn Write>,
    entries: Vec<StrategyLogEntry>,
    error: Option<io::Error>,
    level: Option<LogLevel>,
}

impl LogSink<'_> {
    fn emit(&mut self, date: TradeDate, phase: TradingPhase, level: LogLevel, message: String) {
        if self
            .level
            .is_none_or(|minimum| (level as u8) < minimum as u8)
        {
            return;
        }
        let entry = StrategyLogEntry {
            trade_date: date,
            phase,
            level,
            message,
        };
        if let Some(writer) = &mut self.writer
            && let Err(error) = writeln!(writer, "{}", entry.format_line())
        {
            self.error.get_or_insert(error);
        }
        self.entries.push(entry);
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = self.writer.as_mut().map_or(Ok(()), |writer| writer.flush());
        self.error.take().map_or(result, Err)
    }
}

macro_rules! market_queries {
    ($($name:ident($($arg:ident: $input:ty),*) -> $output:ty;)+) => {
        $(fn $name(&self, $($arg: $input),*) -> $output {
            self.market.$name($($arg),*)
        })+
    };
}

impl StrategyContext for EngineContext<'_> {
    market_queries! {
        current_date() -> DateInt;
        current_time_ms() -> i64;
        bar_interval() -> BarIntervalView;
        trading_phase() -> TradingPhase;
        trade_day_index() -> usize;
        prev_trade_date(offset: usize) -> Option<DateInt>;
        is_month_start() -> bool;
        is_month_end() -> bool;
        is_week_start() -> bool;
        is_week_end() -> bool;
        security_info(symbol: Symbol) -> Option<SecurityInfoView>;
        all_securities(filter: &SecurityFilter) -> &[Symbol];
        index_constituents(index_id: Symbol) -> &[Symbol];
        industry(symbol: Symbol) -> Option<IndustryView>;
        ownership(symbol: Symbol) -> Option<OwnershipType>;
        share_capital(symbol: Symbol) -> Option<ShareCapitalView>;
        bar(symbol: Symbol) -> Option<BarView>;
        all_bars(filter: &SecurityFilter) -> &[BarView];
        history(symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar];
        crypto_quote(symbol: Symbol) -> Option<CryptoQuoteView>;
        index_bar(index_id: Symbol) -> Option<IndexBarView>;
        index_history(index_id: Symbol, count: usize) -> &[IndexBarView];
        future_info(symbol: Symbol) -> Option<FutureInfoView>;
        dominant_future(product: FutureProduct) -> Option<Symbol>;
        future_bar(symbol: Symbol) -> Option<FutureBarView>;
        future_history(symbol: Symbol, count: usize) -> &[FutureBarView];
    }

    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
        let factors = self.factors(name);
        factors
            .binary_search_by_key(&symbol, |factor| factor.symbol)
            .ok()
            .map(|index| factors[index].value)
    }

    fn factors(&self, name: &str) -> &[FactorView] {
        let obs_date = match self.trading_phase() {
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => {
                self.market.previous_session(1)
            }
            TradingPhase::OnBarClose | TradingPhase::AfterTrading => Some(self.date),
            TradingPhase::Init | TradingPhase::Finish => None,
        };
        obs_date
            .and_then(|date| Some(self.factors.get(name)?.slice_on(date)))
            .unwrap_or(&[])
    }

    fn account(&self) -> AccountView {
        let mut available_cash = Decimal::ZERO;
        let mut frozen_cash = Decimal::ZERO;
        let mut margin_used = Decimal::ZERO;
        let mut market_value = Decimal::ZERO;
        let mut realized_pnl = Decimal::ZERO;
        let mut unrealized_pnl = Decimal::ZERO;
        let mut total_equity = Decimal::ZERO;
        for sub in &self.subportfolios {
            match sub {
                SubPortfolio::Stock(a) => {
                    available_cash += a.available_cash;
                    frozen_cash += a.frozen_cash;
                }
                SubPortfolio::IndexFutures(f) => {
                    available_cash += f.available_cash;
                    margin_used += f.margin_used;
                }
            }
            market_value += sub.market_value();
            realized_pnl += sub.realized_pnl();
            unrealized_pnl += sub.unrealized_pnl();
            total_equity += sub.total_equity();
        }
        let money = |v: Decimal| sdk_raw(v).map_or(Money::NONE, Money::cny_raw);
        AccountView {
            initial_cash: money(self.initial_cash),
            available_cash: money(available_cash),
            frozen_cash: money(frozen_cash),
            market_value: money(market_value),
            total_equity: money(total_equity),
            realized_pnl: money(realized_pnl),
            unrealized_pnl: money(unrealized_pnl),
            margin_used: money(margin_used),
            available_margin: money(available_cash.max(Decimal::ZERO)),
            effective_leverage_bps: 0,
            cumulative_funding: Money::zero(Currency::Cny, qsuite_core::PRICE_SCALE as u8),
        }
    }

    fn position(&self, symbol: Symbol) -> Option<PositionView> {
        self.positions
            .binary_search_by_key(&symbol, |position| position.symbol)
            .ok()
            .map(|index| self.positions[index])
    }

    fn positions(&self) -> &[PositionView] {
        &self.positions
    }
    fn subportfolios(&self) -> &[SubPortfolioView] {
        &self.subportfolio_views
    }
    fn positions_in(&self, pindex: usize) -> &[PositionView] {
        self.positions_by_sub.get(pindex).map_or(&[], Vec::as_slice)
    }
    fn future_positions(&self, pindex: usize) -> &[FuturePositionView] {
        self.future_positions_by_sub
            .get(pindex)
            .map_or(&[], Vec::as_slice)
    }
    fn future_position(
        &self,
        pindex: usize,
        symbol: Symbol,
        side: PositionSide,
    ) -> Option<FuturePositionView> {
        self.future_positions_by_sub
            .get(pindex)?
            .iter()
            .find(|p| p.symbol == symbol && p.side == side)
            .copied()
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

    fn submit_order(&mut self, request: &OrderRequest) -> StrategyResult<OrderId> {
        let result = self
            .broker
            .submit(request, self.date, self.trading_phase(), self.next_date);
        match &result {
            Ok(_) => {
                if let Some(order) = self.broker.orders.last() {
                    let view = order.to_view();
                    self.open_orders.push(view);
                    if order.target_date == Some(self.date) {
                        self.today_orders.push(view);
                    }
                }
            }
            Err(error) => self.log(
                LogLevel::Error,
                &format!("submit_order {}: {error}", request.symbol),
            ),
        }
        result
    }

    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()> {
        let result = self.broker.cancel(order_id);
        match &result {
            Ok(()) => self.refresh_orders(),
            Err(error) => self.log(
                LogLevel::Error,
                &format!("cancel_order {order_id}: {error}"),
            ),
        }
        result
    }

    fn transfer_cash(
        &mut self,
        from_pindex: usize,
        to_pindex: usize,
        amount: Money,
    ) -> StrategyResult<()> {
        if !matches!(
            self.trading_phase(),
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen | TradingPhase::OnBarClose
        ) {
            return Err("transfer_cash is only allowed during trading phases".into());
        }
        if from_pindex == to_pindex {
            return Err("source and destination subportfolios must differ".into());
        }
        if amount.is_none() || !amount.is_positive() {
            return Err("transfer amount must be positive".into());
        }
        if amount.currency != Currency::Cny {
            return Err("transfer_cash requires CNY currency".into());
        }
        if from_pindex >= self.subportfolios.len() || to_pindex >= self.subportfolios.len() {
            return Err("subportfolio index out of range".into());
        }
        let dec = Decimal::new(amount.raw(), u32::from(amount.scale));
        self.subportfolios[from_pindex].debit_transfer(dec)?;
        self.subportfolios[to_pindex].credit_transfer(dec);
        self.refresh_accounts();
        self.pending_transfers
            .push(SettlementEvent::CashTransfer(CashTransferEvent {
                date: self.date,
                from_pindex: from_pindex as u8,
                to_pindex: to_pindex as u8,
                amount: dec,
            }));
        Ok(())
    }

    fn log(&mut self, level: LogLevel, message: &str) {
        self.logs
            .emit(self.date, self.trading_phase(), level, message.to_owned());
    }
}
