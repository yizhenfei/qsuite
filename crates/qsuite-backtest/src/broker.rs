use std::collections::BTreeMap;

use qsuite_core::{
    CoreError, DailyBar, FeeType, FutureContract, FutureDailyBar, PRICE_SCALE, SecurityInfo,
    TradeDate, TradeStatus, round_half_up, round_to_tick_half_up,
};
use qsuite_strategy_sdk::{
    Currency, OrderId, OrderKind, OrderRequest, OrderStatus, PositionEffect, PositionSide, Qty,
    RejectReason, Side, StrategyResult, Symbol, TradingPhase, round_buy_qty,
};
use rust_decimal::Decimal;

use crate::{
    Account, BacktestConfig, BacktestError, FillFees, FillRecord, FutureAccount, MarketView,
    OrderRecord, StampDutyMode, SubPortfolio, account::amount,
};

#[derive(Default)]
pub(crate) struct Broker {
    pub orders: Vec<OrderRecord>,
    pub fills: Vec<FillRecord>,
    pub closed_trades: Vec<(TradeDate, Decimal)>,
    pub day_orders: Vec<usize>,
    pub pending: Vec<usize>,
}

impl Broker {
    pub fn submit(
        &mut self,
        request: &OrderRequest,
        date: TradeDate,
        phase: TradingPhase,
        next_date: Option<TradeDate>,
    ) -> StrategyResult<OrderId> {
        let target_date = match phase {
            TradingPhase::BeforeTrading | TradingPhase::OnBarOpen => Some(date),
            TradingPhase::OnBarClose => next_date,
            _ => return Err(format!("{:?}", RejectReason::InvalidPhase)),
        };
        if request.qty.is_none() || !request.qty.is_positive() {
            return Err("order quantity must be positive".into());
        }
        let qty = request
            .qty
            .to_whole_shares()
            .map_err(|_| format!("{:?}", RejectReason::InvalidLotSize))?;
        let limit_price = match request.order_kind {
            OrderKind::Market => None,
            OrderKind::Limit => {
                if request.limit_price.is_none() || !request.limit_price.is_positive() {
                    return Err("limit price must be positive".into());
                }
                if request.limit_price.currency != Currency::Cny {
                    return Err(format!("{:?}", RejectReason::CurrencyMismatch));
                }
                Some(Decimal::new(
                    request.limit_price.raw(),
                    u32::from(request.limit_price.scale),
                ))
            }
            OrderKind::StopMarket => {
                return Err("StopMarket orders are not supported on A-share daily backtest".into());
            }
        };
        let index = self.orders.len();
        let order_id = index as OrderId + 1;
        self.orders.push(OrderRecord {
            order_id,
            submitted_date: date,
            submitted_phase: phase,
            target_date,
            symbol: request.symbol,
            side: request.side,
            order_kind: request.order_kind,
            limit_price,
            order_qty: qty,
            filled_qty: 0,
            avg_fill_price: None,
            status: OrderStatus::Pending,
            reject_reason: RejectReason::None,
            subportfolio_index: request.subportfolio_index,
            position_side: request.position_side,
            position_effect: request.position_effect,
            tag: request.tag_str().to_owned(),
        });
        self.pending.push(index);
        if target_date == Some(date) {
            self.day_orders.push(index);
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

    pub fn start_day(&mut self, date: TradeDate) {
        self.day_orders.clear();
        self.day_orders.extend(
            self.pending
                .iter()
                .copied()
                .filter(|&index| self.orders[index].target_date == Some(date)),
        );
    }

    pub fn match_day(
        &mut self,
        market: &MarketView,
        subportfolios: &mut [SubPortfolio],
        config: &BacktestConfig,
        date: TradeDate,
    ) -> Result<Decimal, BacktestError> {
        let mut filled_volume = BTreeMap::new();
        let mut turnover = Decimal::ZERO;
        let mut batches = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        // Within each auction, sells/closes fund buys/opens and each side keeps submission order.
        // Opening orders run before intraday touches so later proceeds cannot fund opening buys.
        for &index in &self.day_orders {
            let order = &self.orders[index];
            if order.status != OrderStatus::Pending {
                continue;
            }
            let pindex = usize::from(order.subportfolio_index);
            let is_future_sub = matches!(
                subportfolios.get(pindex),
                Some(SubPortfolio::IndexFutures(_))
            );
            let (intraday, is_opening_leg) = if is_future_sub {
                let intraday = market
                    .raw_future_bar_on(order.symbol, date)
                    .is_some_and(|bar| {
                        order.limit_price.is_some() && !open_matches_future(order, bar)
                    });
                let is_open = matches!(order.position_effect, PositionEffect::Open);
                (intraday, is_open)
            } else {
                let intraday = market
                    .raw_bar_on(order.symbol, date)
                    .is_some_and(|bar| order.limit_price.is_some() && !open_matches(order, &bar));
                (intraday, order.side == Side::Buy)
            };
            let batch = 2 * usize::from(intraday) + usize::from(is_opening_leg);
            batches[batch].push(index);
        }
        for index in batches.into_iter().flatten() {
            let order = &mut self.orders[index];
            let pindex = usize::from(order.subportfolio_index);
            let Some(sub) = subportfolios.get_mut(pindex) else {
                order.status = OrderStatus::Rejected;
                order.reject_reason = RejectReason::SubPortfolioMismatch;
                continue;
            };
            match sub {
                SubPortfolio::Stock(account) => {
                    if market.future_contract_core(order.symbol).is_some() {
                        order.status = OrderStatus::Rejected;
                        order.reject_reason = RejectReason::SubPortfolioMismatch;
                        continue;
                    }
                    match prepare_fill(order, market, account, config, date, &filled_volume)? {
                        Match::Fill(security, qty, price, value, fees) => {
                            let realized_pnl = match order.side {
                                Side::Buy => {
                                    account.apply_buy_fill(
                                        security,
                                        date,
                                        qty,
                                        price,
                                        fees,
                                        Decimal::ZERO,
                                    )?;
                                    None
                                }
                                Side::Sell => {
                                    let pnl = account.apply_sell_fill(
                                        order.symbol,
                                        qty,
                                        price,
                                        fees,
                                        false,
                                    )?;
                                    self.closed_trades.push((date, pnl));
                                    Some(pnl)
                                }
                            };
                            let fill = FillRecord {
                                order_id: order.order_id,
                                trade_date: date,
                                symbol: order.symbol,
                                side: order.side,
                                qty,
                                price,
                                amount: value,
                                commission: fees.commission,
                                stamp_duty: fees.stamp_duty,
                                transfer_fee: fees.transfer_fee,
                                slippage_cost: fees.slippage_cost,
                                realized_pnl,
                            };
                            if config.max_volume_ratio > Decimal::ZERO {
                                *filled_volume.entry(fill.symbol).or_default() += fill.qty;
                            }
                            turnover += fill.amount;
                            order.filled_qty = fill.qty;
                            order.avg_fill_price = Some(fill.price);
                            order.status = if fill.qty == order.order_qty {
                                OrderStatus::Filled
                            } else {
                                OrderStatus::PartiallyFilled
                            };
                            self.fills.push(fill);
                        }
                        Match::Reject(reason) => {
                            order.status = OrderStatus::Rejected;
                            order.reject_reason = reason;
                        }
                        Match::Unfilled => order.status = OrderStatus::Cancelled,
                    }
                }
                SubPortfolio::IndexFutures(fut_account) => {
                    match prepare_future_fill(
                        order,
                        market,
                        fut_account,
                        config,
                        date,
                        &filled_volume,
                    )? {
                        FutureMatch::Open(
                            contract,
                            qty,
                            price,
                            value,
                            margin,
                            commission,
                            slip,
                            pre_settle,
                        ) => {
                            fut_account.apply_open_fill(
                                crate::futures_account::FutureOpenFill {
                                    symbol: order.symbol,
                                    contract,
                                    side: order.position_side,
                                    qty,
                                    price,
                                    margin,
                                    commission,
                                    slippage_cost: slip,
                                    pre_settle,
                                },
                            )?;
                            if config.max_volume_ratio > Decimal::ZERO {
                                *filled_volume.entry(order.symbol).or_default() += qty;
                            }
                            turnover += value;
                            order.filled_qty = qty;
                            order.avg_fill_price = Some(price);
                            order.status = if qty == order.order_qty {
                                OrderStatus::Filled
                            } else {
                                OrderStatus::PartiallyFilled
                            };
                            self.fills.push(FillRecord {
                                order_id: order.order_id,
                                trade_date: date,
                                symbol: order.symbol,
                                side: order.side,
                                qty,
                                price,
                                amount: value,
                                commission,
                                stamp_duty: Decimal::ZERO,
                                transfer_fee: Decimal::ZERO,
                                slippage_cost: slip,
                                realized_pnl: None,
                            });
                        }
                        FutureMatch::Close(qty, price, value, slip) => {
                            let outcome = fut_account.apply_close_fill(
                                order.symbol,
                                order.position_side,
                                order.position_effect,
                                qty,
                                price,
                                config,
                                slip,
                            )?;
                            self.closed_trades.push((date, outcome.mtm_net_pnl));
                            if config.max_volume_ratio > Decimal::ZERO {
                                *filled_volume.entry(order.symbol).or_default() += qty;
                            }
                            turnover += value;
                            order.filled_qty = qty;
                            order.avg_fill_price = Some(price);
                            order.status = if qty == order.order_qty {
                                OrderStatus::Filled
                            } else {
                                OrderStatus::PartiallyFilled
                            };
                            self.fills.push(FillRecord {
                                order_id: order.order_id,
                                trade_date: date,
                                symbol: order.symbol,
                                side: order.side,
                                qty,
                                price,
                                amount: value,
                                commission: outcome.commission,
                                stamp_duty: Decimal::ZERO,
                                transfer_fee: Decimal::ZERO,
                                slippage_cost: slip,
                                realized_pnl: Some(outcome.cumulative_net_pnl),
                            });
                        }
                        FutureMatch::Reject(reason) => {
                            order.status = OrderStatus::Rejected;
                            order.reject_reason = reason;
                        }
                        FutureMatch::Unfilled => order.status = OrderStatus::Cancelled,
                    }
                }
            }
        }
        self.pending
            .retain(|&index| self.orders[index].target_date != Some(date));
        Ok(turnover)
    }

    pub fn finish(&mut self) {
        for index in self.pending.drain(..) {
            if self.orders[index].status == OrderStatus::Pending {
                self.orders[index].status = OrderStatus::Cancelled;
            }
        }
    }
}

enum FutureMatch<'a> {
    Open(
        &'a FutureContract,
        i64,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
        Decimal,
    ),
    Close(i64, Decimal, Decimal, Decimal),
    Reject(RejectReason),
    Unfilled,
}

fn open_matches_future(order: &OrderRecord, bar: &FutureDailyBar) -> bool {
    order.limit_price.is_none_or(|limit| match order.side {
        Side::Buy => bar.open <= limit,
        Side::Sell => bar.open >= limit,
    })
}

fn base_price_future(order: &OrderRecord, bar: &FutureDailyBar) -> Option<Decimal> {
    if open_matches_future(order, bar) {
        return Some(bar.open);
    }
    order.limit_price.filter(|&limit| match order.side {
        Side::Buy => bar.low <= limit,
        Side::Sell => bar.high >= limit,
    })
}

fn prepare_future_fill<'a>(
    order: &OrderRecord,
    market: &'a MarketView,
    account: &FutureAccount,
    config: &BacktestConfig,
    date: TradeDate,
    filled_volume: &BTreeMap<Symbol, i64>,
) -> Result<FutureMatch<'a>, BacktestError> {
    use RejectReason::*;

    let Some(contract) = market.future_contract_core(order.symbol) else {
        return Ok(FutureMatch::Reject(SubPortfolioMismatch));
    };
    if date < contract.list_date || date > contract.delist_date {
        return Ok(FutureMatch::Reject(NotListedOrDelisted));
    }
    let Some(bar) = market.raw_future_bar_on(order.symbol, date) else {
        return Ok(FutureMatch::Reject(NotListedOrDelisted));
    };
    let expected_side = match (order.position_effect, order.position_side) {
        (PositionEffect::Open, PositionSide::Long) => Side::Buy,
        (PositionEffect::Open, PositionSide::Short) => Side::Sell,
        (
            PositionEffect::Close | PositionEffect::CloseToday | PositionEffect::CloseYesterday,
            PositionSide::Long,
        ) => Side::Sell,
        (
            PositionEffect::Close | PositionEffect::CloseToday | PositionEffect::CloseYesterday,
            PositionSide::Short,
        ) => Side::Buy,
        (PositionEffect::Auto, _) => return Ok(FutureMatch::Reject(SubPortfolioMismatch)),
    };
    if order.side != expected_side {
        return Ok(FutureMatch::Reject(SubPortfolioMismatch));
    }

    let is_open = order.position_effect == PositionEffect::Open;
    let mut qty = order.order_qty;
    if !is_open {
        let closeable =
            account.closeable_qty(order.symbol, order.position_side, order.position_effect);
        if qty > closeable {
            return Ok(FutureMatch::Reject(InsufficientSellableQty));
        }
    }

    if order
        .limit_price
        .is_some_and(|p| p < bar.limit_down || p > bar.limit_up)
    {
        return Ok(FutureMatch::Reject(PriceOutOfLimit));
    }
    let base = base_price_future(order, bar);
    match order.side {
        Side::Buy if bar.low >= bar.limit_up || base.is_some_and(|p| p >= bar.limit_up) => {
            return Ok(FutureMatch::Reject(LimitUpBlocked));
        }
        Side::Sell if bar.high <= bar.limit_down || base.is_some_and(|p| p <= bar.limit_down) => {
            return Ok(FutureMatch::Reject(LimitDownBlocked));
        }
        _ => {}
    }
    let Some(base) = base else {
        return Ok(FutureMatch::Unfilled);
    };

    if config.max_volume_ratio > Decimal::ZERO {
        let limit = participation_limit(bar.volume, config.max_volume_ratio);
        qty = qty.min(limit - filled_volume.get(&order.symbol).copied().unwrap_or(0));
    }
    if bar.volume <= 0 || qty <= 0 {
        return Ok(FutureMatch::Reject(ZeroVolume));
    }

    let offset = contract.tick_size * Decimal::from(config.future_slippage_ticks);
    let shifted = match order.side {
        Side::Buy => base + offset,
        Side::Sell => base - offset,
    };
    let price =
        round_to_tick_half_up(shifted, contract.tick_size)?.clamp(bar.limit_down, bar.limit_up);
    if price <= Decimal::ZERO {
        return Ok(FutureMatch::Reject(PriceOutOfLimit));
    }
    let mult = Decimal::from(contract.multiplier);
    let value = round_half_up(price * Decimal::from(qty) * mult, PRICE_SCALE)?;
    let slip = round_half_up(
        (price - base).abs() * Decimal::from(qty) * mult,
        PRICE_SCALE,
    )?;

    if is_open {
        let rule = config.effective_future_rule(contract.product)?;
        let margin = round_half_up(value * rule.margin_rate, PRICE_SCALE)?;
        let commission = rule.commission.open_commission(value, qty)?;
        if account.available_cash < margin + commission {
            return Ok(FutureMatch::Reject(InsufficientMargin));
        }
        Ok(FutureMatch::Open(
            contract,
            qty,
            price,
            value,
            margin,
            commission,
            slip,
            bar.pre_settle,
        ))
    } else {
        Ok(FutureMatch::Close(qty, price, value, slip))
    }
}

enum Match<'a> {
    Fill(&'a SecurityInfo, i64, Decimal, Decimal, FillFees),
    Reject(RejectReason),
    Unfilled,
}

fn prepare_fill<'a>(
    order: &OrderRecord,
    market: &'a MarketView,
    account: &Account,
    config: &BacktestConfig,
    date: TradeDate,
    filled_volume: &BTreeMap<Symbol, i64>,
) -> Result<Match<'a>, BacktestError> {
    use RejectReason::*;

    let Some(security) = market
        .security_info_core(order.symbol)
        .filter(|info| info.list_date <= date && info.delist_date.is_none_or(|end| end > date))
    else {
        return Ok(Match::Reject(NotListedOrDelisted));
    };
    let (Some(bar), Some(min_qty), Some(step), Some(tick), Some(fee_type)) = (
        market.raw_bar_on(order.symbol, date),
        security.min_order_qty.map(i64::from),
        security.order_qty_step.map(i64::from),
        security.tick_size,
        security.fee_type,
    ) else {
        return Ok(Match::Reject(NotListedOrDelisted));
    };
    if bar.trade_status == TradeStatus::Suspended {
        return Ok(Match::Reject(Suspended));
    }
    let qty = order.order_qty;
    let sellable = match order.side {
        Side::Buy => {
            if round_buy_qty(Qty::shares(qty), Qty::shares(min_qty), Qty::shares(step))
                != Qty::shares(qty)
            {
                return Ok(Match::Reject(InvalidLotSize));
            }
            0
        }
        Side::Sell => {
            let sellable = account
                .positions
                .get(&order.symbol)
                .map_or(0, |p| p.sellable_qty);
            if qty > sellable {
                return Ok(Match::Reject(InsufficientSellableQty));
            }
            if qty < sellable && qty % step != 0 {
                return Ok(Match::Reject(InvalidLotSize));
            }
            sellable
        }
    };

    if bar.has_price_limit
        && order
            .limit_price
            .is_some_and(|p| p < bar.limit_down || p > bar.limit_up)
    {
        return Ok(Match::Reject(PriceOutOfLimit));
    }
    let base = base_price(order, &bar);
    if bar.has_price_limit {
        match order.side {
            Side::Buy if bar.low >= bar.limit_up || base.is_some_and(|p| p >= bar.limit_up) => {
                return Ok(Match::Reject(LimitUpBlocked));
            }
            Side::Sell
                if bar.high <= bar.limit_down || base.is_some_and(|p| p <= bar.limit_down) =>
            {
                return Ok(Match::Reject(LimitDownBlocked));
            }
            _ => {}
        }
    }
    let Some(base) = base else {
        return Ok(Match::Unfilled);
    };

    let mut qty = qty;
    if config.max_volume_ratio > Decimal::ZERO {
        let limit = participation_limit(bar.volume, config.max_volume_ratio);
        qty = qty.min(limit - filled_volume.get(&order.symbol).copied().unwrap_or(0));
        match order.side {
            Side::Buy => {
                qty = round_buy_qty(Qty::shares(qty), Qty::shares(min_qty), Qty::shares(step))
                    .to_whole_shares()
                    .unwrap_or(0);
            }
            Side::Sell if qty > 0 && qty < sellable && step > 0 => {
                qty = (qty / step) * step;
            }
            Side::Sell => {}
        }
    }
    if bar.volume <= 0 || qty <= 0 {
        return Ok(Match::Reject(ZeroVolume));
    }

    let mut price = slipped_price(config, fee_type, base, tick, order.side)?;
    if bar.has_price_limit {
        price = price.clamp(bar.limit_down, bar.limit_up);
    }
    if security.security_type == qsuite_core::SecurityType::Etf {
        // The ETF tick has already been applied. Preserve its scale in trade archives.
        price.rescale(3);
    }
    if price <= Decimal::ZERO {
        return Ok(Match::Reject(PriceOutOfLimit));
    }
    let value = amount(qty, price)?;
    let fees = fees(
        config,
        fee_type,
        order.side,
        date,
        value,
        amount(qty, (price - base).abs())?,
    )?;
    let cash_delta = match order.side {
        Side::Buy => -value,
        Side::Sell => value,
    } - fees.commission
        - fees.stamp_duty
        - fees.transfer_fee;
    if account.available_cash + cash_delta < Decimal::ZERO {
        return Ok(Match::Reject(InsufficientCash));
    }

    Ok(Match::Fill(security, qty, price, value, fees))
}

fn slipped_price(
    config: &BacktestConfig,
    fee_type: FeeType,
    base: Decimal,
    tick: Decimal,
    side: Side,
) -> Result<Decimal, CoreError> {
    let (slippage_bps, slippage_ticks) = config.effective_slippage(fee_type);
    let bps_offset = base * slippage_bps / Decimal::from(10_000);
    let tick_offset = tick * Decimal::from(slippage_ticks);
    let offset = bps_offset + tick_offset;
    let shifted = match side {
        Side::Buy => base + offset,
        Side::Sell => base - offset,
    };
    round_to_tick_half_up(shifted, tick)
}

fn open_matches(order: &OrderRecord, bar: &DailyBar) -> bool {
    order.limit_price.is_none_or(|limit| match order.side {
        Side::Buy => bar.open <= limit,
        Side::Sell => bar.open >= limit,
    })
}

fn base_price(order: &OrderRecord, bar: &DailyBar) -> Option<Decimal> {
    if open_matches(order, bar) {
        return Some(bar.open);
    }
    order.limit_price.filter(|&limit| match order.side {
        Side::Buy => bar.low <= limit,
        Side::Sell => bar.high >= limit,
    })
}

fn participation_limit(volume: i64, ratio: Decimal) -> i64 {
    // Long multiplication computes the floor exactly even for 28-digit rates.
    let mut digits = ratio.mantissa();
    let mut product = 0;
    let volume = i128::from(volume);
    for _ in 0..ratio.scale() {
        product = (product + volume * (digits % 10)) / 10;
        digits /= 10;
    }
    (product + volume * digits) as i64
}

fn fees(
    config: &BacktestConfig,
    fee_type: FeeType,
    side: Side,
    date: TradeDate,
    value: Decimal,
    slippage_cost: Decimal,
) -> Result<FillFees, CoreError> {
    let round = |value| round_half_up(value, PRICE_SCALE);
    let minimum = match fee_type {
        FeeType::Stock => config.min_commission,
        FeeType::Etf => config.etf_min_commission,
        FeeType::MoneyMarketEtf => {
            return Ok(FillFees {
                slippage_cost,
                ..FillFees::default()
            });
        }
        FeeType::IndexFuture => {
            return Err(CoreError::InvalidFuture(
                "index future execution is not supported in equity backtest".into(),
            ));
        }
    };
    let stamp_rate = match config.stamp_duty {
        StampDutyMode::Fixed(rate) => rate,
        StampDutyMode::Historical if date.to_ymd() < (2023, 8, 28) => Decimal::new(1, 3),
        StampDutyMode::Historical => Decimal::new(5, 4),
    };
    Ok(FillFees {
        commission: round((value * config.commission_rate).max(minimum))?,
        stamp_duty: if fee_type == FeeType::Stock && side == Side::Sell {
            round(value * stamp_rate)?
        } else {
            Decimal::ZERO
        },
        transfer_fee: if fee_type == FeeType::Stock {
            round(value * config.transfer_fee_rate)?
        } else {
            Decimal::ZERO
        },
        slippage_cost,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fractional_slippage_rounds_to_stock_and_etf_ticks() {
        let date = "2024-01-04".parse().unwrap();
        let config = BacktestConfig {
            slippage_bps: Decimal::from_str_exact("12.3").unwrap(),
            ..BacktestConfig::new(date, date)
        };
        for (base, tick, buy, sell) in [
            ("10.00", "0.01", "10.01", "9.99"),
            ("1.000", "0.001", "1.001", "0.999"),
        ] {
            let [base, tick, buy, sell] =
                [base, tick, buy, sell].map(|value| Decimal::from_str_exact(value).unwrap());
            assert_eq!(
                slipped_price(&config, FeeType::Stock, base, tick, Side::Buy).unwrap(),
                buy
            );
            assert_eq!(
                slipped_price(&config, FeeType::Stock, base, tick, Side::Sell).unwrap(),
                sell
            );
        }
    }

    #[test]
    fn effective_slippage_routes_and_falls_back_by_fee_type() {
        let date = "2024-01-04".parse().unwrap();
        let dec = |s| Decimal::from_str_exact(s).unwrap();

        // All optional overrides unset -> Stock, Etf, and MoneyMarketEtf share global slippage.
        let global_only = BacktestConfig {
            slippage_bps: dec("15"),
            slippage_ticks: 2,
            ..BacktestConfig::new(date, date)
        };
        for ft in [FeeType::Stock, FeeType::Etf, FeeType::MoneyMarketEtf] {
            assert_eq!(global_only.effective_slippage(ft), (dec("15"), 2));
        }

        // ETF override applies to Etf and as fallback for MoneyMarketEtf; Stock stays global.
        let etf_only = BacktestConfig {
            etf_slippage_bps: Some(dec("1.5")),
            etf_slippage_ticks: Some(1),
            ..global_only.clone()
        };
        assert_eq!(etf_only.effective_slippage(FeeType::Stock), (dec("15"), 2));
        assert_eq!(etf_only.effective_slippage(FeeType::Etf), (dec("1.5"), 1));
        assert_eq!(
            etf_only.effective_slippage(FeeType::MoneyMarketEtf),
            (dec("1.5"), 1)
        );

        // Money-market override takes precedence over ETF; bps and ticks fall back independently.
        let mmf_partial = BacktestConfig {
            money_market_etf_slippage_bps: Some(dec("0.1")),
            money_market_etf_slippage_ticks: Some(0),
            ..etf_only
        };
        assert_eq!(
            mmf_partial.effective_slippage(FeeType::MoneyMarketEtf),
            (dec("0.1"), 0)
        );
        // Stock (15 bps + 2 ticks) vs ETF (1.5 bps + 1 tick) vs MMF (0.1 bps + 0 ticks).
        assert_eq!(
            slipped_price(
                &mmf_partial,
                FeeType::Stock,
                dec("10.00"),
                dec("0.01"),
                Side::Buy
            )
            .unwrap(),
            dec("10.04")
        );
        assert_eq!(
            slipped_price(
                &mmf_partial,
                FeeType::Etf,
                dec("1.000"),
                dec("0.001"),
                Side::Buy
            )
            .unwrap(),
            dec("1.001")
        );
        assert_eq!(
            slipped_price(
                &mmf_partial,
                FeeType::MoneyMarketEtf,
                dec("100.000"),
                dec("0.001"),
                Side::Buy
            )
            .unwrap(),
            dec("100.001")
        );
        assert_eq!(
            slipped_price(
                &mmf_partial,
                FeeType::MoneyMarketEtf,
                dec("100.000"),
                dec("0.001"),
                Side::Sell
            )
            .unwrap(),
            dec("99.999")
        );
    }

    #[test]
    fn money_market_etf_fills_only_charge_slippage() {
        let date = "2024-01-04".parse().unwrap();
        let config = BacktestConfig::new(date, date);
        let slippage_cost = Decimal::ONE;
        for side in [Side::Buy, Side::Sell] {
            assert_eq!(
                fees(
                    &config,
                    FeeType::MoneyMarketEtf,
                    side,
                    date,
                    Decimal::from(1_000),
                    slippage_cost
                )
                .unwrap(),
                FillFees {
                    slippage_cost,
                    ..FillFees::default()
                },
            );
        }
    }

    #[test]
    fn participation_floors_precisely_for_large_volumes_and_high_precision_rates() {
        let ratio = Decimal::new(999, 3);
        assert_eq!(participation_limit(1_000, ratio), 999);
        assert_eq!(participation_limit(999, ratio), 998);
        let almost_one = Decimal::ONE - Decimal::new(1, 28);
        assert_eq!(participation_limit(i64::MAX, almost_one), i64::MAX - 1);
        assert_eq!(participation_limit(i64::MAX, Decimal::ONE), i64::MAX);
    }

    #[test]
    fn odd_lot_full_sell_respects_participation_cap_and_lot_rounding() {
        use qsuite_core::{
            DailyBar, RiskStatus, SecurityInfo, SettlementCycle, TradeStatus, TradingCalendar,
        };

        let date: TradeDate = "2024-01-04".parse().unwrap();
        let security_id: qsuite_core::SecurityId = "511260.SH".parse().unwrap();
        let symbol = crate::symbol_from_security_id(security_id);
        let info = SecurityInfo::etf(
            security_id,
            "511260.SH",
            date,
            None,
            SettlementCycle::TPlus0,
        )
        .unwrap();
        for (volume, expected_qty) in [(2_000_i64, Some(150_i64)), (1_300, Some(100)), (800, None)]
        {
            let tmp = tempfile::tempdir().unwrap();
            let store = qsuite_store::DataStore::new(tmp.path());
            let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, date]).unwrap();
            store.publish_trading_calendar(&cal).unwrap();
            store
                .publish_security_info(std::slice::from_ref(&info))
                .unwrap();
            let bar = DailyBar {
                security_id,
                trade_date: date,
                pre_close: Decimal::from(100),
                open: Decimal::from(100),
                high: Decimal::from(100),
                low: Decimal::from(100),
                close: Decimal::from(100),
                volume,
                amount: Decimal::from(volume * 100),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            };
            let mut parts = BTreeMap::new();
            parts.insert(date.year(), vec![bar]);
            store.publish_market_tables(&[], &parts, true).unwrap();
            let market = MarketView::load(&store, date, date, 0).unwrap();

            let mut account = Account::new(Decimal::from(100_000)).unwrap();
            account.positions.insert(
                symbol,
                crate::Position {
                    symbol,
                    security_id,
                    settlement_cycle: SettlementCycle::TPlus0,
                    total_qty: 150,
                    sellable_qty: 150,
                    today_bought_qty: 0,
                    frozen_sell_qty: 0,
                    avg_cost: Decimal::from(100),
                    total_cost: Decimal::from(15_000),
                    last_price: Decimal::from(100),
                    lots: Vec::new(),
                },
            );
            let order = OrderRecord {
                order_id: 1,
                submitted_date: date,
                submitted_phase: TradingPhase::OnBarOpen,
                target_date: Some(date),
                symbol,
                side: Side::Sell,
                order_kind: OrderKind::Market,
                limit_price: None,
                order_qty: 150,
                filled_qty: 0,
                avg_fill_price: None,
                status: OrderStatus::Pending,
                reject_reason: RejectReason::None,
                subportfolio_index: 0,
                position_side: PositionSide::Long,
                position_effect: PositionEffect::Auto,
                tag: String::new(),
            };
            let config = BacktestConfig {
                max_volume_ratio: Decimal::new(10, 2),
                ..BacktestConfig::new(date, date)
            };
            let m =
                prepare_fill(&order, &market, &account, &config, date, &BTreeMap::new()).unwrap();
            match expected_qty {
                Some(q) => assert!(matches!(m, Match::Fill(_, got, _, _, _) if got == q)),
                None => assert!(matches!(m, Match::Reject(RejectReason::ZeroVolume))),
            }
        }
    }
}
