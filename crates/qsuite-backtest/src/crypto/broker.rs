use std::collections::BTreeMap;

use qsuite_core::{
    CRYPTO_QTY_SCALE, CryptoKline, CryptoProductKind, CryptoTradeStatus, DAY_MS, round_half_up,
};
use qsuite_strategy_sdk::{
    Currency, DateInt, FillView, LiquidityRole, OrderId, OrderKind, OrderRequest, OrderStatus,
    OrderType, OrderView, Price, Qty, RejectReason, Side, StrategyResult, Symbol, TradingPhase,
};
use rust_decimal::Decimal;

use crate::{
    BacktestError,
    crypto::{CryptoAccount, CryptoBacktestConfig, CryptoMarketView, LiquidationEvent},
    decimal_to_qty, qty_to_decimal, usdt_money, usdt_price,
};

fn bar_date(time_ms: i64) -> DateInt {
    DateInt(i32::try_from(time_ms.div_euclid(DAY_MS)).unwrap_or(0))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoOrderRecord {
    pub order_id: OrderId,
    pub submitted_time_ms: i64,
    pub submitted_phase: TradingPhase,
    pub target_time_ms: Option<i64>,
    pub symbol: Symbol,
    pub side: Side,
    pub order_kind: OrderKind,
    pub limit_price: Option<Decimal>,
    pub limit_currency: Currency,
    pub order_qty: Decimal,
    pub filled_qty: Decimal,
    pub avg_fill_price: Option<Decimal>,
    pub status: OrderStatus,
    pub reject_reason: RejectReason,
    pub reduce_only: bool,
    pub post_only: bool,
    pub tag: String,
}

impl CryptoOrderRecord {
    pub fn to_view(&self) -> OrderView {
        let q = decimal_to_qty(self.order_qty, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE);
        let f = decimal_to_qty(self.filled_qty, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE);
        let tag =
            OrderRequest::new(self.symbol, self.side, q, OrderType::Market).with_tag(&self.tag);
        OrderView {
            order_id: self.order_id,
            symbol: self.symbol,
            side: self.side,
            order_kind: self.order_kind,
            limit_price: self.limit_price.map_or(Price::NONE, |p| {
                if self.limit_currency == Currency::Usdt {
                    usdt_price(p)
                } else {
                    Price::NONE
                }
            }),
            order_qty: q,
            filled_qty: f,
            avg_fill_price: self.avg_fill_price.map_or(Price::NONE, usdt_price),
            status: self.status,
            reject_reason: self.reject_reason as u8,
            reduce_only: self.reduce_only,
            post_only: self.post_only,
            subportfolio_index: 0,
            position_side: qsuite_strategy_sdk::PositionSide::Long,
            position_effect: qsuite_strategy_sdk::PositionEffect::Auto,
            tag: tag.tag,
            tag_len: tag.tag_len,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoFillRecord {
    pub order_id: OrderId,
    pub time_ms: i64,
    pub symbol: Symbol,
    pub side: Side,
    pub qty: Decimal,
    pub price: Decimal,
    pub amount: Decimal,
    pub fee: Decimal,
    pub slippage_cost: Decimal,
    pub liquidity_role: LiquidityRole,
    pub realized_pnl: Decimal,
}

impl CryptoFillRecord {
    pub fn to_view(&self) -> FillView {
        FillView {
            order_id: self.order_id,
            trade_date: bar_date(self.time_ms),
            time_ms: self.time_ms,
            symbol: self.symbol,
            side: self.side,
            qty: decimal_to_qty(self.qty, CRYPTO_QTY_SCALE as u8).unwrap_or(Qty::NONE),
            price: usdt_price(self.price),
            amount: usdt_money(self.amount),
            commission: usdt_money(self.fee),
            stamp_duty: usdt_money(Decimal::ZERO),
            transfer_fee: usdt_money(Decimal::ZERO),
            liquidity_role: self.liquidity_role,
            realized_pnl: usdt_money(self.realized_pnl),
        }
    }
}

#[derive(Default)]
pub(crate) struct CryptoBroker {
    pub orders: Vec<CryptoOrderRecord>,
    pub fills: Vec<CryptoFillRecord>,
    pub closed_trades: Vec<(i64, Decimal)>,
    pub liquidations: Vec<LiquidationEvent>,
    pub bar_orders: Vec<usize>,
    pub pending: Vec<usize>,
}

impl CryptoBroker {
    pub fn submit(
        &mut self,
        request: &OrderRequest,
        time_ms: i64,
        phase: TradingPhase,
        next_time_ms: Option<i64>,
    ) -> StrategyResult<OrderId> {
        let target_time_ms = match phase {
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => Some(time_ms),
            TradingPhase::OnBarClose => next_time_ms,
            _ => return Err(format!("{:?}", RejectReason::InvalidPhase)),
        };
        let qty = qty_to_decimal(request.qty).map_err(|_| "invalid order quantity")?;
        if qty <= Decimal::ZERO {
            return Err("order quantity must be positive".into());
        }
        let (limit_price, limit_currency) = match request.order_kind {
            OrderKind::Market => (None, Currency::Usdt),
            OrderKind::Limit | OrderKind::StopMarket => {
                if request.limit_price.is_none() || !request.limit_price.is_positive() {
                    return Err("limit/trigger price must be positive".into());
                }
                (
                    Some(Decimal::new(
                        request.limit_price.raw(),
                        u32::from(request.limit_price.scale),
                    )),
                    request.limit_price.currency,
                )
            }
        };
        let index = self.orders.len();
        let order_id = index as OrderId + 1;
        self.orders.push(CryptoOrderRecord {
            order_id,
            submitted_time_ms: time_ms,
            submitted_phase: phase,
            target_time_ms,
            symbol: request.symbol,
            side: request.side,
            order_kind: request.order_kind,
            limit_price,
            limit_currency,
            order_qty: qty,
            filled_qty: Decimal::ZERO,
            avg_fill_price: None,
            status: OrderStatus::Pending,
            reject_reason: RejectReason::None,
            reduce_only: request.reduce_only,
            post_only: request.post_only,
            tag: request.tag_str().to_owned(),
        });
        self.pending.push(index);
        if target_time_ms == Some(time_ms) {
            self.bar_orders.push(index);
        }
        Ok(order_id)
    }

    pub fn cancel(&mut self, order_id: OrderId) -> StrategyResult<()> {
        let index = usize::try_from(order_id.checked_sub(1).ok_or("unknown order")?)
            .map_err(|_| "unknown order")?;
        let order = self.orders.get_mut(index).ok_or("unknown order")?;
        if order.status != OrderStatus::Pending {
            return Err("order is no longer active".into());
        }
        order.status = OrderStatus::Cancelled;
        Ok(())
    }

    pub fn start_bar(&mut self, time_ms: i64) {
        self.bar_orders.clear();
        self.bar_orders.extend(
            self.pending
                .iter()
                .copied()
                .filter(|&i| self.orders[i].target_time_ms == Some(time_ms)),
        );
    }

    pub fn settle_funding_at(
        &mut self,
        market: &CryptoMarketView,
        account: &mut CryptoAccount,
        time_ms: i64,
    ) -> Result<(), BacktestError> {
        let symbols: Vec<_> = account.perp_positions.keys().copied().collect();
        for sym in symbols {
            let Some(leg) = market.legs.get(&sym) else {
                continue;
            };
            if let Some(ev) = leg.funding_at(time_ms) {
                let mark = ev
                    .mark_price
                    .or_else(|| leg.last_known_mark_close(time_ms))
                    .unwrap_or_else(|| account.perp_positions[&sym].mark_price);
                account.settle_funding(sym, mark, ev.funding_rate)?;
            }
        }
        Ok(())
    }

    pub fn settle_funding_in(
        &mut self,
        market: &CryptoMarketView,
        account: &mut CryptoAccount,
        start_exclusive_ms: i64,
        end_inclusive_ms: i64,
    ) -> Result<(), BacktestError> {
        let symbols: Vec<_> = account.perp_positions.keys().copied().collect();
        for sym in symbols {
            let Some(leg) = market.legs.get(&sym) else {
                continue;
            };
            for ev in leg.funding_in(start_exclusive_ms, end_inclusive_ms) {
                let mark = ev
                    .mark_price
                    .or_else(|| leg.last_known_mark_close(ev.funding_time_ms))
                    .unwrap_or_else(|| account.perp_positions[&sym].mark_price);
                account.settle_funding(sym, mark, ev.funding_rate)?;
            }
        }
        Ok(())
    }

    fn record_liquidation_events(&mut self, events: Vec<LiquidationEvent>, turnover: &mut Decimal) {
        for ev in events {
            let side = if ev.qty_closed > Decimal::ZERO {
                Side::Sell
            } else {
                Side::Buy
            };
            let abs_qty = ev.qty_closed.abs();
            let amt = round_half_up(abs_qty * ev.liquidation_mark_price, CRYPTO_QTY_SCALE)
                .unwrap_or(Decimal::ZERO);
            *turnover += amt;
            self.fills.push(CryptoFillRecord {
                order_id: 0,
                time_ms: ev.time_ms,
                symbol: ev.symbol,
                side,
                qty: abs_qty,
                price: ev.liquidation_mark_price,
                amount: amt,
                fee: ev.liquidation_fee,
                slippage_cost: Decimal::ZERO,
                liquidity_role: LiquidityRole::Liquidation,
                realized_pnl: ev.realized_pnl - ev.liquidation_fee,
            });
            self.closed_trades
                .push((ev.time_ms, ev.realized_pnl - ev.liquidation_fee));
            self.liquidations.push(ev);
        }
    }

    fn run_liquidation_check(
        &mut self,
        account: &mut CryptoAccount,
        open_marks: &BTreeMap<Symbol, Decimal>,
        worst_marks: &BTreeMap<Symbol, Decimal>,
        config: &CryptoBacktestConfig,
        time_ms: i64,
        turnover: &mut Decimal,
    ) -> Result<bool, BacktestError> {
        let events = account.check_and_liquidate(
            open_marks,
            worst_marks,
            config.maintenance_margin_rate,
            config.liquidation_fee_rate,
            time_ms,
        )?;
        if events.is_empty() {
            return Ok(false);
        }
        let liquidated_syms: Vec<_> = events.iter().map(|e| e.symbol).collect();
        self.record_liquidation_events(events, turnover);
        for &idx in &self.bar_orders {
            let o = &mut self.orders[idx];
            if o.status == OrderStatus::Pending && liquidated_syms.contains(&o.symbol) {
                o.status = OrderStatus::Cancelled;
            }
        }
        Ok(true)
    }

    /// Executes default conservative bar ordering:
    /// 1. Open-auction orders (`Market`, crossing `Limit` w/ `post_only`, gapped `StopMarket`).
    /// 2. Adverse intrabar `StopMarket` triggers.
    /// 3. Sub-bar funding `(T_t, T_t + Δ)` + worst-mark liquidation check BEFORE passive take-profit `Limit`s.
    /// 4. Passive intrabar `Limit` touches (`Maker` fee, zero slippage), followed by a safety liquidation re-check.
    pub fn match_bar(
        &mut self,
        market: &CryptoMarketView,
        account: &mut CryptoAccount,
        config: &CryptoBacktestConfig,
        time_ms: i64,
    ) -> Result<Decimal, BacktestError> {
        let mut turnover = Decimal::ZERO;
        let step = market.interval.millis();

        // Phase 1: Open auction (sells before buys within each stage so proceeds fund buys).
        let indices = self.bar_orders.clone();
        let mut open_orders = Vec::new();
        let mut stop_orders = Vec::new();
        let mut passive_limits = Vec::new();
        for idx in indices {
            let order = &mut self.orders[idx];
            if order.status != OrderStatus::Pending {
                continue;
            }
            let Some(leg) = market.legs.get(&order.symbol) else {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::NotListedOrDelisted;
                continue;
            };
            let Some(bar) = leg.raw_bar_on(time_ms) else {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::NotListedOrDelisted;
                continue;
            };
            if bar.trade_status == CryptoTradeStatus::Halted {
                order.status = OrderStatus::Cancelled;
                continue;
            }
            if order.order_kind != OrderKind::Market && order.limit_currency != Currency::Usdt {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::CurrencyMismatch;
                continue;
            }
            if order.post_only && order.order_kind != OrderKind::Limit {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::PostOnlyRejected;
                continue;
            }
            match order.order_kind {
                OrderKind::Market => open_orders.push(idx),
                OrderKind::Limit => {
                    let limit = order.limit_price.expect("limit price");
                    let crosses_open = match order.side {
                        Side::Buy => limit >= bar.open,
                        Side::Sell => limit <= bar.open,
                    };
                    if crosses_open {
                        if order.post_only {
                            order.status = OrderStatus::Rejected;
                            order.reject_reason = RejectReason::PostOnlyRejected;
                        } else {
                            open_orders.push(idx);
                        }
                    } else {
                        passive_limits.push(idx);
                    }
                }
                OrderKind::StopMarket => {
                    let trigger = order.limit_price.expect("trigger price");
                    let gapped = match order.side {
                        Side::Buy => bar.open >= trigger,
                        Side::Sell => bar.open <= trigger,
                    };
                    if gapped {
                        open_orders.push(idx);
                    } else {
                        stop_orders.push(idx);
                    }
                }
            }
        }

        // Sells before buys within open auction.
        open_orders.sort_by_key(|&i| (usize::from(self.orders[i].side == Side::Buy), i));
        for idx in open_orders {
            let sym = self.orders[idx].symbol;
            let bar = market.legs[&sym].raw_bar_on(time_ms).unwrap();
            let mark = market.legs[&sym]
                .mark_ohlc_on(time_ms)
                .map_or(bar.open, |m| m.0);
            turnover += self.execute_fill(
                idx,
                market,
                account,
                config,
                time_ms,
                bar.open,
                mark,
                LiquidityRole::Taker,
                true,
            )?;
        }

        // Phase 2: Adverse intrabar StopMarket triggers.
        stop_orders.sort_by_key(|&i| (usize::from(self.orders[i].side == Side::Buy), i));
        for idx in stop_orders {
            let (sym, side, trigger) = {
                let o = &self.orders[idx];
                (o.symbol, o.side, o.limit_price.expect("trigger price"))
            };
            let bar = market.legs[&sym].raw_bar_on(time_ms).unwrap();
            let triggered = match side {
                Side::Buy => bar.high >= trigger,
                Side::Sell => bar.low <= trigger,
            };
            if triggered {
                let mark =
                    market.legs[&sym]
                        .mark_ohlc_on(time_ms)
                        .map_or(trigger, |m| match side {
                            Side::Buy => m.1,
                            Side::Sell => m.2,
                        });
                turnover += self.execute_fill(
                    idx,
                    market,
                    account,
                    config,
                    time_ms,
                    trigger,
                    mark,
                    LiquidityRole::Taker,
                    true,
                )?;
            } else {
                self.orders[idx].status = OrderStatus::Cancelled;
            }
        }

        // Phase 3: Intrabar funding (T_t, T_t + Δ) and worst-mark liquidation BEFORE favorable Limit fills.
        self.settle_funding_in(market, account, time_ms, time_ms + step - 1)?;
        let (open_marks, worst_marks) = collect_marks(market, account, time_ms, false);
        self.run_liquidation_check(
            account,
            &open_marks,
            &worst_marks,
            config,
            time_ms,
            &mut turnover,
        )?;

        // Phase 4: Passive intrabar Limit touches (Maker fee, zero slippage).
        passive_limits.sort_by_key(|&i| (usize::from(self.orders[i].side == Side::Buy), i));
        let mut new_perp_filled = false;
        for idx in passive_limits {
            if self.orders[idx].status != OrderStatus::Pending {
                continue;
            }
            let (sym, side, limit) = {
                let o = &self.orders[idx];
                (o.symbol, o.side, o.limit_price.expect("limit price"))
            };
            let bar = market.legs[&sym].raw_bar_on(time_ms).unwrap();
            let touched = match side {
                Side::Buy => bar.low <= limit,
                Side::Sell => bar.high >= limit,
            };
            if touched {
                let mark = market.legs[&sym]
                    .mark_ohlc_on(time_ms)
                    .map_or(limit, |m| match side {
                        Side::Buy => m.2,
                        Side::Sell => m.1,
                    });
                let amt = self.execute_fill(
                    idx,
                    market,
                    account,
                    config,
                    time_ms,
                    limit,
                    mark,
                    LiquidityRole::Maker,
                    false,
                )?;
                if amt > Decimal::ZERO
                    && market.legs[&sym].info.product_kind == CryptoProductKind::UsdtPerp
                {
                    new_perp_filled = true;
                }
                turnover += amt;
            } else {
                self.orders[idx].status = OrderStatus::Cancelled;
            }
        }
        if new_perp_filled {
            let (open_marks, worst_marks) = collect_marks(market, account, time_ms, false);
            self.run_liquidation_check(
                account,
                &open_marks,
                &worst_marks,
                config,
                time_ms,
                &mut turnover,
            )?;
        }

        self.pending
            .retain(|&idx| self.orders[idx].target_time_ms != Some(time_ms));
        Ok(turnover)
    }

    /// High-precision `intrabar_1m` matching: replays underlying 1m klines and 1m mark klines
    /// chronologically inside `[time_ms, time_ms + interval)`.
    pub fn match_bar_intrabar_1m(
        &mut self,
        market: &CryptoMarketView,
        account: &mut CryptoAccount,
        config: &CryptoBacktestConfig,
        time_ms: i64,
    ) -> Result<Decimal, BacktestError> {
        let step = market.interval.millis();
        let mut minutes: Vec<i64> = Vec::new();
        for leg in market.legs.values() {
            for &mt in leg
                .intrabar_1m
                .range(time_ms..(time_ms + step))
                .map(|(t, _)| t)
            {
                minutes.push(mt);
            }
        }
        minutes.sort_unstable();
        minutes.dedup();
        if minutes.is_empty() {
            return self.match_bar(market, account, config, time_ms);
        }

        let mut turnover = Decimal::ZERO;
        // Pre-validate static errors before stepping minutes.
        for &idx in &self.bar_orders {
            let o = &mut self.orders[idx];
            if o.status != OrderStatus::Pending {
                continue;
            }
            if !market.legs.contains_key(&o.symbol) {
                o.status = OrderStatus::Rejected;
                o.reject_reason = RejectReason::NotListedOrDelisted;
            } else if o.order_kind != OrderKind::Market && o.limit_currency != Currency::Usdt {
                o.status = OrderStatus::Rejected;
                o.reject_reason = RejectReason::CurrencyMismatch;
            } else if o.post_only && o.order_kind != OrderKind::Limit {
                o.status = OrderStatus::Rejected;
                o.reject_reason = RejectReason::PostOnlyRejected;
            }
        }

        for (mi, &mt) in minutes.iter().enumerate() {
            if mi > 0 {
                self.settle_funding_at(market, account, mt)?;
            }
            let active: Vec<usize> = self
                .bar_orders
                .iter()
                .copied()
                .filter(|&i| self.orders[i].status == OrderStatus::Pending)
                .collect();
            for idx in active {
                let (sym, side, kind, trigger_opt, post_only) = {
                    let o = &self.orders[idx];
                    (o.symbol, o.side, o.order_kind, o.limit_price, o.post_only)
                };
                let leg = &market.legs[&sym];
                let Some(k1): Option<&CryptoKline> = leg.intrabar_1m.get(&mt) else {
                    continue;
                };
                if k1.trade_status == CryptoTradeStatus::Halted {
                    continue;
                }
                let mark_open = leg
                    .intrabar_mark_1m
                    .get(&mt)
                    .map_or(k1.open, |m| m.mark_open);
                match kind {
                    OrderKind::Market => {
                        turnover += self.execute_fill(
                            idx,
                            market,
                            account,
                            config,
                            mt,
                            k1.open,
                            mark_open,
                            LiquidityRole::Taker,
                            true,
                        )?;
                    }
                    OrderKind::Limit => {
                        let limit = trigger_opt.expect("limit price");
                        let crosses_open = match side {
                            Side::Buy => limit >= k1.open,
                            Side::Sell => limit <= k1.open,
                        };
                        if crosses_open {
                            if post_only {
                                self.orders[idx].status = OrderStatus::Rejected;
                                self.orders[idx].reject_reason = RejectReason::PostOnlyRejected;
                            } else {
                                turnover += self.execute_fill(
                                    idx,
                                    market,
                                    account,
                                    config,
                                    mt,
                                    k1.open,
                                    mark_open,
                                    LiquidityRole::Taker,
                                    true,
                                )?;
                            }
                        } else {
                            let touched = match side {
                                Side::Buy => k1.low <= limit,
                                Side::Sell => k1.high >= limit,
                            };
                            if touched {
                                turnover += self.execute_fill(
                                    idx,
                                    market,
                                    account,
                                    config,
                                    mt,
                                    limit,
                                    limit,
                                    LiquidityRole::Maker,
                                    false,
                                )?;
                            }
                        }
                    }
                    OrderKind::StopMarket => {
                        let trigger = trigger_opt.expect("trigger price");
                        let gapped = match side {
                            Side::Buy => k1.open >= trigger,
                            Side::Sell => k1.open <= trigger,
                        };
                        let triggered = gapped
                            || match side {
                                Side::Buy => k1.high >= trigger,
                                Side::Sell => k1.low <= trigger,
                            };
                        if triggered {
                            let fill_base = if gapped { k1.open } else { trigger };
                            turnover += self.execute_fill(
                                idx,
                                market,
                                account,
                                config,
                                mt,
                                fill_base,
                                fill_base,
                                LiquidityRole::Taker,
                                true,
                            )?;
                        }
                    }
                }
            }
            let (open_marks, worst_marks) = collect_marks(market, account, mt, true);
            self.run_liquidation_check(
                account,
                &open_marks,
                &worst_marks,
                config,
                mt,
                &mut turnover,
            )?;
        }

        for &idx in &self.bar_orders {
            if self.orders[idx].status == OrderStatus::Pending {
                self.orders[idx].status = OrderStatus::Cancelled;
            }
        }
        self.pending
            .retain(|&idx| self.orders[idx].target_time_ms != Some(time_ms));
        Ok(turnover)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_fill(
        &mut self,
        idx: usize,
        market: &CryptoMarketView,
        account: &mut CryptoAccount,
        config: &CryptoBacktestConfig,
        time_ms: i64,
        base_price: Decimal,
        mark_price: Decimal,
        role: LiquidityRole,
        apply_slippage: bool,
    ) -> Result<Decimal, BacktestError> {
        let order = &mut self.orders[idx];
        let leg = &market.legs[&order.symbol];
        let is_perp = leg.info.product_kind == CryptoProductKind::UsdtPerp;
        let is_buy = order.side == Side::Buy;
        let mut qty = order.order_qty;

        if order.reduce_only {
            let reducible = if is_perp {
                let cur = account
                    .perp_positions
                    .get(&order.symbol)
                    .map_or(Decimal::ZERO, |p| p.qty);
                if (is_buy && cur < Decimal::ZERO) || (!is_buy && cur > Decimal::ZERO) {
                    cur.abs()
                } else {
                    Decimal::ZERO
                }
            } else if !is_buy {
                account
                    .spot_positions
                    .get(&order.symbol)
                    .map_or(Decimal::ZERO, |p| p.qty)
            } else {
                Decimal::ZERO
            };
            if reducible <= Decimal::ZERO {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::ReduceOnlyRejected;
                return Ok(Decimal::ZERO);
            }
            qty = qty.min(reducible);
        }

        // Lot validation (allow exact full-close even if dust remainder < min_order_qty).
        let is_full_close = order.reduce_only
            || (!is_perp
                && !is_buy
                && account
                    .spot_positions
                    .get(&order.symbol)
                    .is_some_and(|p| p.qty == qty));
        if !is_full_close {
            let step = leg.info.order_qty_step;
            let min_qty = leg.info.min_order_qty;
            if qty < min_qty || (step > Decimal::ZERO && (qty % step) != Decimal::ZERO) {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::InvalidLotSize;
                return Ok(Decimal::ZERO);
            }
        }

        let fill_price = if apply_slippage {
            CryptoMarketView::slipped_price(base_price, config.slippage_bps, is_buy)
        } else {
            base_price
        };
        let amount = round_half_up(qty * fill_price, CRYPTO_QTY_SCALE)?;
        let slippage_cost = round_half_up(qty * (fill_price - base_price).abs(), CRYPTO_QTY_SCALE)?;
        let fee_rate = match (is_perp, role) {
            (true, LiquidityRole::Maker) => config.perp_maker_fee_rate,
            (true, _) => config.perp_taker_fee_rate,
            (false, LiquidityRole::Maker) => config.spot_maker_fee_rate,
            (false, _) => config.spot_taker_fee_rate,
        };
        let fee = round_half_up(amount * fee_rate, CRYPTO_QTY_SCALE)?;

        let realized = if is_perp {
            let signed_qty = if is_buy { qty } else { -qty };
            if !account.can_fill_perp(
                leg.info.instrument_id,
                signed_qty,
                fill_price,
                mark_price,
                fee,
            ) {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::InsufficientMargin;
                return Ok(Decimal::ZERO);
            }
            account.apply_perp_fill(
                leg.info.instrument_id,
                signed_qty,
                fill_price,
                mark_price,
                fee,
                slippage_cost,
            )?
        } else if is_buy {
            if !account.can_buy_spot(amount, fee) {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::InsufficientCash;
                return Ok(Decimal::ZERO);
            }
            account.apply_spot_buy(leg.info.instrument_id, qty, fill_price, fee, slippage_cost)?
        } else {
            let held = account
                .spot_positions
                .get(&order.symbol)
                .map_or(Decimal::ZERO, |p| p.qty);
            if qty > held {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::InsufficientSellableQty;
                return Ok(Decimal::ZERO);
            }
            account.apply_spot_sell(order.symbol, qty, fill_price, fee, slippage_cost)?
        };

        order.filled_qty = qty;
        order.avg_fill_price = Some(fill_price);
        order.status = if qty == order.order_qty {
            OrderStatus::Filled
        } else {
            OrderStatus::PartiallyFilled
        };
        let is_close = !realized.is_zero() || (!is_perp && !is_buy);
        if is_close {
            self.closed_trades.push((time_ms, realized));
        }
        self.fills.push(CryptoFillRecord {
            order_id: order.order_id,
            time_ms,
            symbol: order.symbol,
            side: order.side,
            qty,
            price: fill_price,
            amount,
            fee,
            slippage_cost,
            liquidity_role: role,
            realized_pnl: realized,
        });
        Ok(amount)
    }

    pub fn finish(&mut self) {
        for idx in self.pending.drain(..) {
            if self.orders[idx].status == OrderStatus::Pending {
                self.orders[idx].status = OrderStatus::Cancelled;
            }
        }
    }
}

fn collect_marks(
    market: &CryptoMarketView,
    account: &CryptoAccount,
    time_ms: i64,
    is_1m: bool,
) -> (BTreeMap<Symbol, Decimal>, BTreeMap<Symbol, Decimal>) {
    let mut open_marks = BTreeMap::new();
    let mut worst_marks = BTreeMap::new();
    for (&sym, pos) in &account.perp_positions {
        let Some(leg) = market.legs.get(&sym) else {
            continue;
        };
        let (o, h, l) = if is_1m {
            if let Some(m) = leg.intrabar_mark_1m.get(&time_ms) {
                (m.mark_open, m.mark_high, m.mark_low)
            } else if let Some(k) = leg.intrabar_1m.get(&time_ms) {
                (k.open, k.high, k.low)
            } else {
                (pos.mark_price, pos.mark_price, pos.mark_price)
            }
        } else if let Some((mo, mh, ml, _)) = leg.mark_ohlc_on(time_ms) {
            (mo, mh, ml)
        } else {
            (pos.mark_price, pos.mark_price, pos.mark_price)
        };
        open_marks.insert(sym, o);
        let worst = if pos.qty > Decimal::ZERO { l } else { h };
        worst_marks.insert(sym, worst);
    }
    (open_marks, worst_marks)
}
