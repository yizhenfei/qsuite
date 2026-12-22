use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use qsuite_core::TradeDate;
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{
    AccountView, AdjustMode, BarIntervalView, BarView, CryptoQuoteView, DateInt, FactorView,
    FillView, HistoryBar, IndexBarView, IndustryView, LogLevel, OrderId, OrderRequest, OrderStatus,
    OrderView, PositionView, SecurityFilter, SecurityInfoView, ShareCapitalView, Strategy,
    StrategyContext, StrategyMeta, StrategyResult, Symbol, TradingPhase,
};
use rust_decimal::Decimal;

use crate::{
    Account, BacktestConfig, BacktestError, BacktestMetrics, DailyEquityRow, DailyFactorTable,
    FillRecord, MarketView, OrderRecord, SettlementEvent, StrategyLogEntry, broker::Broker,
    metrics, symbol,
};

#[derive(Debug, Clone)]
pub struct BacktestResult {
    pub strategy_meta: StrategyMeta,
    pub config: BacktestConfig,
    pub params: BTreeMap<String, String>,
    pub data_latest_date: TradeDate,
    pub metrics: BacktestMetrics,
    pub holdings_attribution: Option<qsuite_factor_types::backtest::HoldingsAttribution>,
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
            writeln!(
                out,
                "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight"
            )?;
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
        let trading_days = market.trading_days().to_vec();
        let mut ctx = EngineContext {
            market,
            factors: &config.factors,
            date: trading_days[0],
            next_date: None,
            account: Account::new(config.initial_cash)?,
            broker: Broker::default(),
            positions: Vec::new(),
            open_orders: Vec::new(),
            today_orders: Vec::new(),
            today_fills: Vec::new(),
            logs: LogSink {
                writer: log_writer.map(|writer| writer as &mut dyn Write),
                entries: Vec::new(),
                error: None,
                level: config.log_enabled.then_some(config.log_level),
            },
        };
        let strategy_meta = strategy.metadata();
        ctx.phase(TradingPhase::Init)?;
        for notice in ctx.market.safe_haven_notices() {
            ctx.logs.emit(
                trading_days[0],
                TradingPhase::Init,
                LogLevel::Info,
                format!("[SAFE_HAVEN] {notice}"),
            );
        }
        check_stop()?;
        let init = strategy.init(&mut ctx, params);
        ctx.callback_result("init", init)?;

        let mut equity_curve = Vec::with_capacity(trading_days.len());
        let mut settlement_events = Vec::new();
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
            settlement_events.extend(ctx.account.settle_before_trading(
                &ctx.market,
                date,
                config.delist_recovery_ratio,
                config.dividend_tax,
            )?);
            ctx.broker.start_day(date);
            ctx.today_fills.clear();
            ctx.refresh_orders();
            ctx.positions = ctx.account.position_views();
            ctx.phase(TradingPhase::BeforeTrading)?;
            let pre_open = strategy.on_before_trading(&mut ctx);
            ctx.callback_result("on_before_trading", pre_open)?;

            ctx.phase(TradingPhase::OnBarOpen)?;
            let open = strategy.on_bar_open(&mut ctx);
            ctx.callback_result("on_bar_open", open)?;

            ctx.phase(TradingPhase::OnBarClose)?;
            let fill_start = ctx.broker.fills.len();
            let matching = ctx
                .broker
                .match_day(&ctx.market, &mut ctx.account, &config, date);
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
            ctx.account.mark_to_market(&ctx.market, date);
            ctx.positions = ctx.account.position_views();
            let cash = ctx.account.available_cash + ctx.account.frozen_cash;
            let market_value = ctx
                .account
                .positions
                .values()
                .map(crate::Position::market_value)
                .sum::<Decimal>();
            let row = DailyEquityRow {
                trade_date: date,
                cash,
                market_value,
                total_equity: cash + market_value,
                daily_return: None,
                benchmark_close: benchmark.and_then(|sym| ctx.market.benchmark_value_on(sym, date)),
                benchmark_nav: None,
                drawdown: 0.0,
                position_count: ctx.positions.len(),
                turnover_amount,
                unrealized_pnl: Decimal::ZERO,
                margin_used: Decimal::ZERO,
                cumulative_funding: Decimal::ZERO,
            };
            if let Some(out) = positions.as_deref_mut() {
                write_positions(out, &ctx.account, &row)?;
            }
            equity_curve.push(row);

            if let Some(stats) = attribution.as_mut() {
                stats.observe(
                    &ctx.market,
                    &ctx.positions,
                    &ctx.broker.fills[fill_start..],
                    date,
                    cash + market_value,
                );
            }
            let close = strategy.on_bar_close(&mut ctx);
            ctx.callback_result("on_bar_close", close)?;

            ctx.phase(TradingPhase::AfterTrading)?;
            let after = strategy.on_after_trading(&mut ctx);
            ctx.callback_result("on_after_trading", after)?;
            if let Some(cb) = &mut on_progress {
                cb(index + 1, trading_days.len());
            }
        }

        ctx.phase(TradingPhase::Finish)?;
        ctx.broker.finish();
        ctx.refresh_orders();
        let finish = strategy.on_finish(&mut ctx);
        ctx.callback_result("on_finish", finish)?;
        ctx.logs.flush()?;

        let mut metrics = metrics::calculate(
            &mut equity_curve,
            ctx.account.initial_cash,
            config.risk_free_rate,
            config.risk_free_daily_method,
            benchmark_initial_close,
            &ctx.broker,
            &settlement_events,
        );
        metrics.notices = ctx.market.safe_haven_notices().to_vec();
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

fn write_positions(
    out: &mut dyn Write,
    account: &Account,
    row: &DailyEquityRow,
) -> Result<(), BacktestError> {
    let mut count = 0usize;
    let mut value = Decimal::ZERO;
    for p in account.positions.values().filter(|p| p.total_qty > 0) {
        let amount = p.market_value();
        value += amount;
        count += 1;
        let weight = if row.total_equity > Decimal::ZERO {
            let fraction = amount
                .checked_div(row.total_equity)
                .ok_or_else(|| io::Error::other("position weight overflow"))?;
            fraction
                .round_dp_with_strategy(12, rust_decimal::RoundingStrategy::MidpointAwayFromZero)
                .to_string()
        } else {
            String::new()
        };
        writeln!(
            out,
            "{},{},{},{},{},{},{},{}",
            row.trade_date,
            p.security_id,
            p.total_qty,
            p.sellable_qty,
            p.avg_cost,
            p.last_price,
            amount,
            weight
        )?;
    }
    if count != row.position_count || value != row.market_value {
        return Err(io::Error::other("daily positions disagree with account equity").into());
    }
    Ok(())
}

struct EngineContext<'a> {
    market: MarketView,
    factors: &'a BTreeMap<String, Arc<DailyFactorTable>>,
    date: TradeDate,
    next_date: Option<TradeDate>,
    account: Account,
    broker: Broker,
    positions: Vec<PositionView>,
    open_orders: Vec<OrderView>,
    today_orders: Vec<OrderView>,
    today_fills: Vec<FillView>,
    logs: LogSink<'a>,
}

impl EngineContext<'_> {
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
        share_capital(symbol: Symbol) -> Option<ShareCapitalView>;
        bar(symbol: Symbol) -> Option<BarView>;
        all_bars(filter: &SecurityFilter) -> &[BarView];
        history(symbol: Symbol, count: usize, adj: AdjustMode) -> &[HistoryBar];
        crypto_quote(symbol: Symbol) -> Option<CryptoQuoteView>;
        index_bar(index_id: Symbol) -> Option<IndexBarView>;
        index_history(index_id: Symbol, count: usize) -> &[IndexBarView];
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
        self.account.account_view()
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

    fn log(&mut self, level: LogLevel, message: &str) {
        self.logs
            .emit(self.date, self.trading_phase(), level, message.to_owned());
    }
}
