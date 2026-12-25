use std::{
    collections::BTreeMap,
    io::{self, Write},
    sync::atomic::{AtomicBool, Ordering},
};

use qsuite_core::{DAY_MS, TradeDate};
use qsuite_store::CryptoDataStore;
use qsuite_strategy_sdk::{
    AccountView, AdjustMode, AfterTradingContext, BarCloseContext, BarIntervalView, BarOpenContext,
    BarView, BeforeTradingContext, CryptoQuoteView, DateInt, FactorView, FillView, FinishContext,
    FutureBarView, FutureInfoView, FuturePositionView, FutureProduct, HistoryBar, IndexBarView,
    IndustryView, InitContext, LogLevel, Money, OrderId, OrderRequest, OrderStatus, OrderView,
    OwnershipType, PositionSide, PositionView, SecurityFilter, SecurityInfoView, ShareCapitalView,
    Strategy, StrategyContext, StrategyMeta, StrategyResult, SubPortfolioView, Symbol,
    TradingPhase,
};

use crate::{
    BacktestError, StrategyLogEntry,
    crypto::{
        CryptoAccount, CryptoBacktestConfig, CryptoBacktestMetrics, CryptoEquityRow,
        CryptoFillRecord, CryptoMarketView, CryptoOrderRecord, LiquidationEvent,
        broker::CryptoBroker, metrics,
    },
};

fn bar_date(time_ms: i64) -> DateInt {
    DateInt(i32::try_from(time_ms.div_euclid(DAY_MS)).unwrap_or(0))
}

#[derive(Debug, Clone)]
pub struct CryptoBacktestResult {
    pub strategy_meta: StrategyMeta,
    pub config: CryptoBacktestConfig,
    pub params: BTreeMap<String, String>,
    pub data_latest_time_ms: i64,
    pub metrics: CryptoBacktestMetrics,
    pub equity_curve: Vec<CryptoEquityRow>,
    pub orders: Vec<CryptoOrderRecord>,
    pub fills: Vec<CryptoFillRecord>,
    pub final_positions: Vec<PositionView>,
    pub liquidations: Vec<LiquidationEvent>,
    pub logs: Vec<StrategyLogEntry>,
}

pub struct CryptoBacktestEngine;

impl CryptoBacktestEngine {
    pub fn run<S: Strategy>(
        store: &CryptoDataStore,
        config: CryptoBacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
    ) -> Result<CryptoBacktestResult, BacktestError> {
        Self::run_with_log_writer(store, config, strategy, params, Some(&mut io::stderr()))
    }

    pub fn run_with_log_writer<S: Strategy, W: Write>(
        store: &CryptoDataStore,
        config: CryptoBacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
    ) -> Result<CryptoBacktestResult, BacktestError> {
        Self::run_with_options(store, config, strategy, params, log_writer, None)
    }

    pub fn run_with_options<S: Strategy, W: Write>(
        store: &CryptoDataStore,
        mut config: CryptoBacktestConfig,
        strategy: &mut S,
        params: &BTreeMap<String, String>,
        log_writer: Option<&mut W>,
        stop: Option<&AtomicBool>,
    ) -> Result<CryptoBacktestResult, BacktestError> {
        let check_stop = || {
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                Err(BacktestError::Cancelled)
            } else {
                Ok(())
            }
        };
        config.validate()?;
        for rows in config.factors.values_mut().flat_map(BTreeMap::values_mut) {
            rows.sort_by_key(|f| f.symbol);
        }
        check_stop()?;
        let market = CryptoMarketView::load(store, &config)?;
        let times = market.times.clone();
        let mut ctx = CryptoEngineContext {
            market,
            factors: &config.factors,
            day: 0,
            time_ms: times[0],
            next_time_ms: times.get(1).copied(),
            account: CryptoAccount::new(config.initial_cash, config.max_leverage)?,
            broker: CryptoBroker::default(),
            positions: Vec::new(),
            open_orders: Vec::new(),
            bar_orders: Vec::new(),
            bar_fills: Vec::new(),
            log_writer: log_writer.map(|w| w as &mut dyn Write),
            logs: Vec::new(),
            log_level: config.log_enabled.then_some(config.log_level),
        };

        let strategy_meta = strategy.metadata();
        ctx.market.set_phase(0, TradingPhase::Init);
        check_stop()?;
        strategy
            .init_raw(&mut InitContext::new(&mut ctx), params)
            .map_err(|m| BacktestError::StrategyError(format!("callback init failed: {m}")))?;

        let mut equity_curve = Vec::with_capacity(times.len());
        for (idx, &t) in times.iter().enumerate() {
            check_stop()?;
            ctx.day = idx;
            ctx.time_ms = t;
            ctx.next_time_ms = times.get(idx + 1).copied();
            ctx.broker.start_bar(t);
            ctx.bar_fills.clear();
            ctx.refresh_orders();

            // Step 1: Settle funding events falling exactly on bar open `T_t`.
            ctx.broker
                .settle_funding_at(&ctx.market, &mut ctx.account, t)?;
            ctx.mark_positions(t, false);
            ctx.positions = ctx.account.position_views();

            // Step 2: BeforeTrading & OnBarOpen callbacks (strict zero-lookahead views).
            ctx.market.set_phase(idx, TradingPhase::BeforeTrading);
            strategy
                .on_before_trading(&mut BeforeTradingContext::new(&mut ctx))
                .map_err(|m| {
                    BacktestError::StrategyError(format!("callback on_before_trading failed: {m}"))
                })?;

            ctx.market.set_phase(idx, TradingPhase::OnBarOpen);
            strategy
                .on_bar_open(&mut BarOpenContext::new(&mut ctx))
                .map_err(|m| {
                    BacktestError::StrategyError(format!("callback on_bar_open failed: {m}"))
                })?;

            // Step 3: Execute bar matching (default conservative or optional 1m intrabar replay).
            let fill_start = ctx.broker.fills.len();
            let turnover = if config.intrabar_1m && config.interval != qsuite_core::BarInterval::M1
            {
                ctx.broker
                    .match_bar_intrabar_1m(&ctx.market, &mut ctx.account, &config, t)?
            } else {
                ctx.broker
                    .match_bar(&ctx.market, &mut ctx.account, &config, t)?
            };
            ctx.bar_fills.extend(
                ctx.broker.fills[fill_start..]
                    .iter()
                    .map(CryptoFillRecord::to_view),
            );
            ctx.refresh_orders();

            // Step 4: Mark to market at bar close & record equity snapshot.
            ctx.mark_positions(t, true);
            ctx.positions = ctx.account.position_views();
            let total_eq = ctx.account.total_equity();
            let spot_mv = ctx.account.spot_market_value();
            let upnl = ctx.account.perp_unrealized_pnl();
            let margin_used = ctx.account.initial_margin_used();
            let bench_close = config
                .benchmark
                .and_then(|b| ctx.market.benchmark_value_on(b, t));
            equity_curve.push(CryptoEquityRow {
                time_ms: t,
                cash: ctx.account.cash,
                spot_market_value: spot_mv,
                unrealized_pnl: upnl,
                total_equity: total_eq,
                margin_used,
                cumulative_funding: ctx.account.total_funding_pnl,
                bar_return: None,
                benchmark_close: bench_close,
                benchmark_nav: None,
                drawdown: 0.0,
                position_count: ctx.positions.len(),
                turnover_amount: turnover,
            });

            // OnBarClose & AfterTrading callbacks (orders submitted here target bar `t + 1`).
            ctx.market.set_phase(idx, TradingPhase::OnBarClose);
            strategy
                .on_bar_close(&mut BarCloseContext::new(&mut ctx))
                .map_err(|m| {
                    BacktestError::StrategyError(format!("callback on_bar_close failed: {m}"))
                })?;

            ctx.market.set_phase(idx, TradingPhase::AfterTrading);
            strategy
                .on_after_trading(&mut AfterTradingContext::new(&mut ctx))
                .map_err(|m| {
                    BacktestError::StrategyError(format!("callback on_after_trading failed: {m}"))
                })?;
        }

        ctx.market.set_phase(times.len() - 1, TradingPhase::Finish);
        ctx.broker.finish();
        ctx.refresh_orders();
        strategy
            .on_finish(&mut FinishContext::new(&mut ctx))
            .map_err(|m| BacktestError::StrategyError(format!("callback on_finish failed: {m}")))?;
        if let Some(writer) = ctx.log_writer.as_mut() {
            let _ = writer.flush();
        }

        let m = metrics::calculate(
            &mut equity_curve,
            config.interval,
            config.risk_free_rate,
            &ctx.account,
            &ctx.broker,
        );

        Ok(CryptoBacktestResult {
            strategy_meta,
            data_latest_time_ms: ctx.market.latest_time_ms,
            metrics: m,
            equity_curve,
            orders: ctx.broker.orders,
            fills: ctx.broker.fills,
            final_positions: ctx.positions,
            liquidations: ctx.broker.liquidations,
            logs: ctx.logs,
            params: params.clone(),
            config,
        })
    }
}

struct CryptoEngineContext<'a> {
    market: CryptoMarketView,
    factors: &'a BTreeMap<String, BTreeMap<i64, Vec<FactorView>>>,
    day: usize,
    time_ms: i64,
    next_time_ms: Option<i64>,
    account: CryptoAccount,
    broker: CryptoBroker,
    positions: Vec<PositionView>,
    open_orders: Vec<OrderView>,
    bar_orders: Vec<OrderView>,
    bar_fills: Vec<FillView>,
    log_writer: Option<&'a mut dyn Write>,
    logs: Vec<StrategyLogEntry>,
    log_level: Option<LogLevel>,
}

impl CryptoEngineContext<'_> {
    fn refresh_orders(&mut self) {
        self.open_orders.clear();
        self.open_orders.extend(
            self.broker
                .pending
                .iter()
                .map(|&i| &self.broker.orders[i])
                .filter(|o| o.status == OrderStatus::Pending)
                .map(CryptoOrderRecord::to_view),
        );
        self.bar_orders.clear();
        self.bar_orders.extend(
            self.broker
                .bar_orders
                .iter()
                .map(|&i| self.broker.orders[i].to_view()),
        );
    }

    fn mark_positions(&mut self, time_ms: i64, use_close: bool) {
        for (&sym, pos) in &mut self.account.spot_positions {
            if let Some(leg) = self.market.legs.get(&sym) {
                let px = if use_close {
                    leg.last_known_close(time_ms)
                } else {
                    leg.raw_bar_on(time_ms)
                        .map(|k| k.open)
                        .or_else(|| leg.last_known_close(time_ms))
                };
                if let Some(p) = px {
                    pos.last_price = p;
                }
            }
        }
        for (&sym, pos) in &mut self.account.perp_positions {
            if let Some(leg) = self.market.legs.get(&sym) {
                let mark = if use_close {
                    leg.last_known_mark_close(time_ms)
                } else {
                    leg.mark_ohlc_on(time_ms)
                        .map(|m| m.0)
                        .or_else(|| leg.last_known_mark_close(time_ms))
                };
                if let Some(m) = mark {
                    pos.mark_price = m;
                }
            }
        }
    }
}

impl StrategyContext for CryptoEngineContext<'_> {
    fn current_date(&self) -> DateInt {
        bar_date(self.time_ms)
    }

    fn current_time_ms(&self) -> i64 {
        self.time_ms
    }

    fn bar_interval(&self) -> BarIntervalView {
        self.market.bar_interval()
    }

    fn trading_phase(&self) -> TradingPhase {
        self.market.phase
    }

    fn trade_day_index(&self) -> usize {
        self.day
    }

    fn prev_trade_date(&self, offset: usize) -> Option<DateInt> {
        self.day
            .checked_sub(offset)
            .and_then(|i| self.market.times.get(i))
            .map(|&t| bar_date(t))
    }

    fn is_month_start(&self) -> bool {
        if self.day == 0 {
            return true;
        }
        let cur = bar_date(self.time_ms).to_ymd();
        let prev = bar_date(self.market.times[self.day - 1]).to_ymd();
        cur.1 != prev.1 || cur.0 != prev.0
    }

    fn is_month_end(&self) -> bool {
        match self.next_time_ms {
            None => true,
            Some(next) => {
                let cur = bar_date(self.time_ms).to_ymd();
                let n = bar_date(next).to_ymd();
                cur.1 != n.1 || cur.0 != n.0
            }
        }
    }

    fn is_week_start(&self) -> bool {
        false
    }

    fn is_week_end(&self) -> bool {
        false
    }

    fn security_info(&self, symbol: Symbol) -> Option<SecurityInfoView> {
        self.market.security_info(symbol)
    }

    fn all_securities(&self, filter: &SecurityFilter) -> &[Symbol] {
        self.market.all_securities(filter)
    }

    fn index_constituents(&self, _index_id: Symbol) -> &[Symbol] {
        &[]
    }

    fn industry(&self, _symbol: Symbol) -> Option<IndustryView> {
        None
    }

    fn ownership(&self, _symbol: Symbol) -> Option<OwnershipType> {
        None
    }

    fn share_capital(&self, _symbol: Symbol) -> Option<ShareCapitalView> {
        None
    }

    fn bar(&self, symbol: Symbol) -> Option<BarView> {
        self.market.bar(symbol)
    }

    fn all_bars(&self, filter: &SecurityFilter) -> &[BarView] {
        self.market.all_bars(filter)
    }

    fn history(&self, symbol: Symbol, count: usize, _adj: AdjustMode) -> &[HistoryBar] {
        self.market.history(symbol, count)
    }

    fn crypto_quote(&self, symbol: Symbol) -> Option<CryptoQuoteView> {
        self.market.crypto_quote(symbol)
    }

    fn index_bar(&self, _index_id: Symbol) -> Option<IndexBarView> {
        None
    }

    fn index_history(&self, _index_id: Symbol, _count: usize) -> &[IndexBarView] {
        &[]
    }

    fn account(&self) -> AccountView {
        self.account.account_view()
    }

    fn position(&self, symbol: Symbol) -> Option<PositionView> {
        self.positions
            .binary_search_by_key(&symbol, |p| p.symbol)
            .ok()
            .map(|i| self.positions[i])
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

    fn future_positions(&self, _pindex: usize) -> &[FuturePositionView] {
        &[]
    }

    fn future_position(
        &self,
        _pindex: usize,
        _symbol: Symbol,
        _side: PositionSide,
    ) -> Option<FuturePositionView> {
        None
    }

    fn future_info(&self, _symbol: Symbol) -> Option<FutureInfoView> {
        None
    }

    fn dominant_future(&self, _product: FutureProduct) -> Option<Symbol> {
        None
    }

    fn future_bar(&self, _symbol: Symbol) -> Option<FutureBarView> {
        None
    }

    fn future_history(&self, _symbol: Symbol, _count: usize) -> &[FutureBarView] {
        &[]
    }

    fn open_orders(&self) -> &[OrderView] {
        &self.open_orders
    }

    fn today_orders(&self) -> &[OrderView] {
        &self.bar_orders
    }

    fn today_fills(&self) -> &[FillView] {
        &self.bar_fills
    }

    fn factor(&self, name: &str, symbol: Symbol) -> Option<f64> {
        let rows = self.factors(name);
        rows.binary_search_by_key(&symbol, |f| f.symbol)
            .ok()
            .map(|i| rows[i].value)
    }

    fn factors(&self, name: &str) -> &[FactorView] {
        let obs_time = match self.market.phase {
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => {
                self.day.checked_sub(1).map(|i| self.market.times[i])
            }
            TradingPhase::OnBarClose | TradingPhase::AfterTrading => Some(self.time_ms),
            TradingPhase::Init | TradingPhase::Finish => None,
        };
        obs_time
            .and_then(|t| self.factors.get(name)?.get(&t))
            .map_or(&[], Vec::as_slice)
    }

    fn submit_order(&mut self, req: &OrderRequest) -> StrategyResult<OrderId> {
        let res = self
            .broker
            .submit(req, self.time_ms, self.market.phase, self.next_time_ms);
        if res.is_ok()
            && let Some(order) = self.broker.orders.last()
        {
            let v = order.to_view();
            self.open_orders.push(v);
            if order.target_time_ms == Some(self.time_ms) {
                self.bar_orders.push(v);
            }
        } else if let Err(err) = &res {
            self.log(
                LogLevel::Error,
                &format!("submit_order {}: {err}", req.symbol),
            );
        }
        res
    }

    fn cancel_order(&mut self, order_id: OrderId) -> StrategyResult<()> {
        let res = self.broker.cancel(order_id);
        if res.is_ok() {
            self.refresh_orders();
        }
        res
    }

    fn transfer_cash(
        &mut self,
        _from_pindex: usize,
        _to_pindex: usize,
        _amount: Money,
    ) -> StrategyResult<()> {
        Err("transfer_cash is not supported in crypto backtest".into())
    }

    fn log(&mut self, level: LogLevel, message: &str) {
        if self.log_level.is_none_or(|min| (level as u8) < min as u8) {
            return;
        }
        let d = self.time_ms.div_euclid(DAY_MS) as i32;
        let entry = StrategyLogEntry {
            trade_date: TradeDate::from_days_since_epoch(d)
                .unwrap_or(qsuite_core::CALENDAR_START_DATE),
            phase: self.market.phase,
            level,
            message: message.to_owned(),
        };
        if let Some(writer) = &mut self.log_writer {
            let _ = writeln!(writer, "{}", entry.format_line());
        }
        self.logs.push(entry);
    }
}
