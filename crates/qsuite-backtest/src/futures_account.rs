use std::collections::BTreeMap;

use qsuite_core::{
    CoreError, FutureContract, FutureDailyBar, FutureProduct, PRICE_SCALE, TradeDate,
    round_half_up, round_to_tick_half_up,
};
use qsuite_strategy_sdk::{
    Currency, FuturePositionView, Money, PositionEffect, PositionSide, Price, Qty,
    SubPortfolioKind, SubPortfolioView, Symbol,
};
use rust_decimal::Decimal;

use crate::{
    Account, BacktestConfig, BacktestError, MarketView,
    corporate_action::{FutureDeliveryEvent, FutureForceCloseEvent, SettlementEvent},
    sdk_raw,
};

fn money_view(value: Decimal) -> Money {
    sdk_raw(value).map_or(Money::NONE, Money::cny_raw)
}

fn price_view(value: Decimal) -> Price {
    sdk_raw(value).map_or(Price::NONE, Price::cny_raw)
}

fn ledger_error(message: &str) -> BacktestError {
    BacktestError::Store(qsuite_store::StoreError::InvariantViolation(message.into()))
}

fn round_money(value: Decimal) -> Result<Decimal, CoreError> {
    let mut r = round_half_up(value, PRICE_SCALE)?;
    r.rescale(PRICE_SCALE);
    Ok(r)
}

fn sign_of(side: PositionSide) -> Decimal {
    match side {
        PositionSide::Long => Decimal::ONE,
        PositionSide::Short => -Decimal::ONE,
    }
}

fn future_notional(price: Decimal, qty: i64, multiplier: i32) -> Result<Decimal, CoreError> {
    let qty_m = Decimal::from(qty)
        .checked_mul(Decimal::from(multiplier))
        .ok_or(CoreError::DecimalOverflow)?;
    price.checked_mul(qty_m).ok_or(CoreError::DecimalOverflow)
}

/// Independent long or short position bucket for a single CFFEX financial futures contract.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuturePosition {
    pub symbol: Symbol,
    pub product: FutureProduct,
    pub side: PositionSide,
    pub multiplier: i32,
    pub yesterday_qty: i64,
    pub today_qty: i64,
    /// Cumulative opening notional (`sum(qty * open_price * multiplier)`) for today's opens.
    pub today_open_notional: Decimal,
    /// Weighted average opening price across all open lots for display/reporting.
    pub avg_open_price: Decimal,
    /// Cumulative opening notional across all currently open lots (`sum(qty * open_price * multiplier)`).
    /// Pure reporting/export basis for cumulative close PnL; never used in cash/margin/MTM settlement.
    pub open_notional_total: Decimal,
    /// Cumulative opening commission across all currently open lots.
    /// Pro-rata amortized on close fills for net-of-fees cumulative realized PnL export.
    pub open_commission_total: Decimal,
    /// Basis price for yesterday's lots (updated to `settle` after EOD mark-to-market).
    pub pre_settle: Decimal,
    /// Latest reference price (used for intraday display / EOD `settle`).
    pub last_price: Decimal,
    pub margin_used: Decimal,
}

impl FuturePosition {
    pub fn total_qty(&self) -> i64 {
        self.yesterday_qty + self.today_qty
    }

    pub fn notional_value(&self) -> Decimal {
        let total = Decimal::from(self.total_qty()) * Decimal::from(self.multiplier);
        self.last_price * total
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        let s = sign_of(self.side);
        let mult = Decimal::from(self.multiplier);
        let y_pnl =
            s * (self.last_price - self.pre_settle) * Decimal::from(self.yesterday_qty) * mult;
        let t_pnl =
            s * (self.last_price * Decimal::from(self.today_qty) * mult - self.today_open_notional);
        y_pnl + t_pnl
    }

    fn view(&self, subportfolio_index: u8) -> FuturePositionView {
        FuturePositionView {
            subportfolio_index,
            symbol: self.symbol,
            side: self.side,
            total_qty: Qty::shares(self.total_qty()),
            yesterday_qty: Qty::shares(self.yesterday_qty),
            today_qty: Qty::shares(self.today_qty),
            multiplier: self.multiplier,
            avg_open_price: price_view(self.avg_open_price),
            pre_settle: price_view(self.pre_settle),
            last_price: price_view(self.last_price),
            notional_value: money_view(self.notional_value()),
            margin_used: money_view(self.margin_used),
            unrealized_pnl: money_view(self.unrealized_pnl()),
        }
    }
}

pub struct FutureOpenFill<'a> {
    pub symbol: Symbol,
    pub contract: &'a FutureContract,
    pub side: PositionSide,
    pub qty: i64,
    pub price: Decimal,
    pub margin: Decimal,
    pub commission: Decimal,
    pub slippage_cost: Decimal,
    pub pre_settle: Decimal,
}

pub struct FutureCloseOutcome {
    /// Daily mark-to-market close PnL net of closing commission (matches cash settlement).
    pub mtm_net_pnl: Decimal,
    /// Cumulative open-to-close realized PnL net of pro-rata opening and closing commissions.
    pub cumulative_net_pnl: Decimal,
    /// Closing commission charged on this fill.
    pub commission: Decimal,
}

pub type EodSettlementOutput = (Vec<SettlementEvent>, Vec<(TradeDate, Decimal)>);

/// CFFEX equity index futures sub-account using daily mark-to-market settlement (当日无负债结算).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureAccount {
    pub initial_cash: Decimal,
    pub available_cash: Decimal,
    pub margin_used: Decimal,
    pub total_commission: Decimal,
    pub total_slippage_cost: Decimal,
    pub realized_pnl: Decimal,
    pub positions: BTreeMap<(Symbol, u8), FuturePosition>,
}

fn side_key(side: PositionSide) -> u8 {
    side as u8
}

impl FutureAccount {
    pub fn new(initial_cash: Decimal) -> Result<Self, BacktestError> {
        let initial_cash = round_money(initial_cash)?;
        if initial_cash < Decimal::ZERO {
            return Err(BacktestError::InvalidConfig(
                "subportfolio initial_cash must be non-negative".into(),
            ));
        }
        Ok(Self {
            initial_cash,
            available_cash: initial_cash,
            margin_used: Decimal::ZERO,
            total_commission: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            realized_pnl: Decimal::ZERO,
            positions: BTreeMap::new(),
        })
    }

    pub fn total_equity(&self) -> Decimal {
        let unrealized: Decimal = self
            .positions
            .values()
            .map(FuturePosition::unrealized_pnl)
            .sum();
        self.available_cash + self.margin_used + unrealized
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        self.positions
            .values()
            .map(FuturePosition::unrealized_pnl)
            .sum()
    }

    pub fn start_day(&mut self) {
        for pos in self.positions.values_mut() {
            pos.yesterday_qty += pos.today_qty;
            pos.today_qty = 0;
            pos.today_open_notional = Decimal::ZERO;
        }
    }

    pub fn position(&self, symbol: Symbol, side: PositionSide) -> Option<&FuturePosition> {
        self.positions.get(&(symbol, side_key(side)))
    }

    pub fn closeable_qty(&self, symbol: Symbol, side: PositionSide, effect: PositionEffect) -> i64 {
        let Some(pos) = self.position(symbol, side) else {
            return 0;
        };
        match effect {
            PositionEffect::CloseToday => pos.today_qty,
            PositionEffect::CloseYesterday => pos.yesterday_qty,
            PositionEffect::Close | PositionEffect::Auto => pos.total_qty(),
            PositionEffect::Open => 0,
        }
    }

    /// Splits a closing quantity into `(close_yesterday_qty, close_today_qty)` honoring `effect`.
    pub fn split_close_qty(
        &self,
        symbol: Symbol,
        side: PositionSide,
        effect: PositionEffect,
        qty: i64,
    ) -> Option<(i64, i64)> {
        let pos = self.position(symbol, side)?;
        if qty <= 0 {
            return None;
        }
        match effect {
            PositionEffect::CloseToday => (qty <= pos.today_qty).then_some((0, qty)),
            PositionEffect::CloseYesterday => (qty <= pos.yesterday_qty).then_some((qty, 0)),
            PositionEffect::Close | PositionEffect::Auto => {
                if qty > pos.total_qty() {
                    return None;
                }
                let k_y = qty.min(pos.yesterday_qty);
                let k_t = qty - k_y;
                Some((k_y, k_t))
            }
            PositionEffect::Open => None,
        }
    }

    pub fn apply_open_fill(&mut self, fill: FutureOpenFill<'_>) -> Result<(), BacktestError> {
        let FutureOpenFill {
            symbol,
            contract,
            side,
            qty,
            price,
            margin,
            commission,
            slippage_cost,
            pre_settle,
        } = fill;
        let total_debit = margin + commission;
        if total_debit > self.available_cash {
            return Err(ledger_error("insufficient margin for future open fill"));
        }
        let open_notional = future_notional(price, qty, contract.multiplier)?;
        self.available_cash -= total_debit;
        self.margin_used += margin;
        self.total_commission += commission;
        self.total_slippage_cost += slippage_cost;
        let entry = self
            .positions
            .entry((symbol, side_key(side)))
            .or_insert_with(|| FuturePosition {
                symbol,
                product: contract.product,
                side,
                multiplier: contract.multiplier,
                yesterday_qty: 0,
                today_qty: 0,
                today_open_notional: Decimal::ZERO,
                avg_open_price: price,
                open_notional_total: Decimal::ZERO,
                open_commission_total: Decimal::ZERO,
                pre_settle,
                last_price: price,
                margin_used: Decimal::ZERO,
            });
        let prev_total = entry.total_qty();
        let next_total = prev_total + qty;
        let prev_cost =
            entry.avg_open_price * Decimal::from(prev_total) * Decimal::from(contract.multiplier);
        entry.avg_open_price = round_money(
            (prev_cost + open_notional)
                / (Decimal::from(next_total) * Decimal::from(contract.multiplier)),
        )?;
        entry.open_notional_total += open_notional;
        entry.open_commission_total += commission;
        entry.today_qty += qty;
        entry.today_open_notional += open_notional;
        entry.last_price = price;
        entry.margin_used += margin;
        Ok(())
    }

    /// Applies a closing fill and returns daily MTM net PnL, cumulative open-to-close
    /// net-of-fees PnL, and closing commission.
    #[expect(clippy::too_many_arguments)]
    pub fn apply_close_fill(
        &mut self,
        symbol: Symbol,
        side: PositionSide,
        effect: PositionEffect,
        qty: i64,
        price: Decimal,
        config: &BacktestConfig,
        slippage_cost: Decimal,
    ) -> Result<FutureCloseOutcome, BacktestError> {
        let (k_y, k_t) = self
            .split_close_qty(symbol, side, effect, qty)
            .ok_or_else(|| ledger_error("invalid close quantity"))?;
        let key = (symbol, side_key(side));
        let pos = self
            .positions
            .get_mut(&key)
            .ok_or_else(|| ledger_error("missing future position"))?;
        let prev_total = pos.total_qty();
        let mult = Decimal::from(pos.multiplier);
        let s = sign_of(side);

        let pnl_y = s * (price - pos.pre_settle) * Decimal::from(k_y) * mult;
        let (pnl_t, released_today_notional) = if k_t > 0 {
            let cost_t = if k_t == pos.today_qty {
                pos.today_open_notional
            } else {
                round_money(
                    pos.today_open_notional * Decimal::from(k_t) / Decimal::from(pos.today_qty),
                )?
            };
            (s * (price * Decimal::from(k_t) * mult - cost_t), cost_t)
        } else {
            (Decimal::ZERO, Decimal::ZERO)
        };
        let gross_pnl = round_money(pnl_y + pnl_t)?;

        let rule = config.effective_future_rule(pos.product)?;
        let commission = rule
            .commission
            .close_commission(price, pos.multiplier, k_y, k_t)?;

        let released_margin = if qty == prev_total {
            pos.margin_used
        } else {
            round_money(pos.margin_used * Decimal::from(qty) / Decimal::from(prev_total))?
        };
        let released_open_notional = if qty == prev_total {
            pos.open_notional_total
        } else {
            round_money(pos.open_notional_total * Decimal::from(qty) / Decimal::from(prev_total))?
        };
        let alloc_open_commission = if qty == prev_total {
            pos.open_commission_total
        } else {
            round_money(pos.open_commission_total * Decimal::from(qty) / Decimal::from(prev_total))?
        };
        let exit_notional = future_notional(price, qty, pos.multiplier)?;
        let cum_gross_pnl = round_money(s * (exit_notional - released_open_notional))?;
        let cumulative_net_pnl = cum_gross_pnl - alloc_open_commission - commission;

        pos.yesterday_qty -= k_y;
        pos.today_qty -= k_t;
        pos.today_open_notional -= released_today_notional;
        pos.open_notional_total -= released_open_notional;
        pos.open_commission_total -= alloc_open_commission;
        pos.margin_used -= released_margin;
        pos.last_price = price;

        let net_pnl = gross_pnl - commission;
        self.margin_used -= released_margin;
        self.available_cash += released_margin + gross_pnl - commission;
        self.total_commission += commission;
        self.total_slippage_cost += slippage_cost;
        self.realized_pnl += net_pnl;

        if pos.total_qty() == 0 {
            self.positions.remove(&key);
        }
        Ok(FutureCloseOutcome {
            mtm_net_pnl: net_pnl,
            cumulative_net_pnl,
            commission,
        })
    }

    /// Runs EOD mark-to-market settlement at `bar.settle`, expiry cash delivery on `delist_date`,
    /// and maintenance-margin forced liquidation.
    pub fn settle_eod(
        &mut self,
        subportfolio_index: u8,
        market: &MarketView,
        config: &BacktestConfig,
        date: TradeDate,
    ) -> Result<EodSettlementOutput, BacktestError> {
        let mut events = Vec::new();
        let mut closed_trades = Vec::new();

        // 1. Daily mark-to-market settlement at true settlement price (`bar.settle`).
        let keys: Vec<(Symbol, u8)> = self.positions.keys().copied().collect();
        let mut bars_cache: BTreeMap<Symbol, (FutureContract, FutureDailyBar)> = BTreeMap::new();
        for (sym, _) in &keys {
            if let (Some(c), Some(b)) = (
                market.future_contract_core(*sym),
                market.raw_future_bar_on(*sym, date),
            ) {
                bars_cache.insert(*sym, (c.clone(), b.clone()));
            }
        }
        for key in &keys {
            let Some((_, bar)) = bars_cache.get(&key.0) else {
                continue;
            };
            let pos = self.positions.get_mut(key).expect("position exists");
            let settle = bar.settle;
            let mult = Decimal::from(pos.multiplier);
            let s = sign_of(pos.side);
            let y_pnl = s * (settle - pos.pre_settle) * Decimal::from(pos.yesterday_qty) * mult;
            let t_pnl =
                s * (settle * Decimal::from(pos.today_qty) * mult - pos.today_open_notional);
            let mtm_pnl = round_money(y_pnl + t_pnl)?;
            let margin_rate = config.effective_future_rule(pos.product)?.margin_rate;
            let new_margin = round_money(
                future_notional(settle, pos.total_qty(), pos.multiplier)? * margin_rate,
            )?;
            let old_margin = pos.margin_used;
            self.available_cash += mtm_pnl - (new_margin - old_margin);
            self.margin_used += new_margin - old_margin;
            self.realized_pnl += mtm_pnl;
            pos.margin_used = new_margin;
            pos.yesterday_qty += pos.today_qty;
            pos.today_qty = 0;
            pos.today_open_notional = Decimal::ZERO;
            pos.pre_settle = settle;
            pos.last_price = settle;
        }

        // 2. Expiry cash delivery (`date >= contract.delist_date`).
        for key in &keys {
            let Some(contract) = market.future_contract_core(key.0) else {
                continue;
            };
            if date < contract.delist_date {
                continue;
            }
            let Some(pos) = self.positions.get(key) else {
                continue;
            };
            let (settle_price, missing_bar) = match bars_cache.get(&key.0) {
                Some((_, bar)) => (bar.settle, false),
                None => {
                    let fallback = if pos.pre_settle > Decimal::ZERO {
                        pos.pre_settle
                    } else {
                        pos.last_price
                    };
                    (fallback, true)
                }
            };
            let qty = pos.total_qty();
            let side = pos.side;
            let outcome = self.apply_close_fill(
                key.0,
                side,
                PositionEffect::Close,
                qty,
                settle_price,
                config,
                Decimal::ZERO,
            )?;
            closed_trades.push((date, outcome.mtm_net_pnl));
            events.push(SettlementEvent::FutureDelivery(FutureDeliveryEvent {
                date,
                subportfolio_index,
                symbol: key.0,
                side,
                qty,
                settle_price,
                commission: outcome.commission,
                realized_pnl: outcome.mtm_net_pnl,
                missing_bar,
            }));
        }

        // 3. Maintenance margin forced liquidation (descending margin_used, then notional order).
        loop {
            if self.positions.is_empty() {
                break;
            }
            let mut maint_margin_raw = Decimal::ZERO;
            for pos in self.positions.values() {
                let rate = config
                    .effective_future_rule(pos.product)?
                    .maintenance_margin_rate;
                let contrib = pos
                    .notional_value()
                    .checked_mul(rate)
                    .ok_or(CoreError::DecimalOverflow)?;
                maint_margin_raw = maint_margin_raw
                    .checked_add(contrib)
                    .ok_or(CoreError::DecimalOverflow)?;
            }
            let maint_margin = round_money(maint_margin_raw)?;
            let equity = self.total_equity();
            if equity >= maint_margin && equity > Decimal::ZERO {
                break;
            }
            let mut order: Vec<(Decimal, Decimal, Symbol, PositionSide)> = self
                .positions
                .values()
                .map(|p| (p.margin_used, p.notional_value(), p.symbol, p.side))
                .collect();
            order.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| b.1.cmp(&a.1))
                    .then_with(|| a.2.cmp(&b.2))
                    .then_with(|| (a.3 as u8).cmp(&(b.3 as u8)))
            });
            let Some((_, _, sym, side)) = order.into_iter().next() else {
                break;
            };
            let (close_price, slippage_cost, qty) = {
                let pos = self.position(sym, side).expect("position exists");
                let qty = pos.total_qty();
                let (base, tick, limit_down, limit_up) = match bars_cache.get(&sym) {
                    Some((c, b)) => (b.settle, c.tick_size, b.limit_down, b.limit_up),
                    None => (
                        pos.last_price,
                        market
                            .future_contract_core(sym)
                            .map_or_else(|| pos.product.default_tick_size(), |c| c.tick_size),
                        Decimal::ZERO,
                        pos.last_price * Decimal::from(2),
                    ),
                };
                let offset = tick * Decimal::from(config.future_slippage_ticks);
                let shifted = match side {
                    PositionSide::Long => base - offset,
                    PositionSide::Short => base + offset,
                };
                let mut px = round_to_tick_half_up(shifted, tick)?;
                if limit_down > Decimal::ZERO {
                    px = px.clamp(limit_down, limit_up);
                }
                let slip = round_money(
                    (px - base).abs() * Decimal::from(qty) * Decimal::from(pos.multiplier),
                )?;
                (px, slip, qty)
            };
            let outcome = self.apply_close_fill(
                sym,
                side,
                PositionEffect::Close,
                qty,
                close_price,
                config,
                slippage_cost,
            )?;
            let equity_shortfall = if self.available_cash < Decimal::ZERO {
                let shortfall = -self.available_cash;
                if self.positions.is_empty() {
                    self.available_cash = Decimal::ZERO;
                }
                shortfall
            } else {
                Decimal::ZERO
            };
            closed_trades.push((date, outcome.mtm_net_pnl));
            events.push(SettlementEvent::FutureForceClose(FutureForceCloseEvent {
                date,
                subportfolio_index,
                symbol: sym,
                side,
                qty,
                close_price,
                commission: outcome.commission,
                realized_pnl: outcome.mtm_net_pnl,
                equity_shortfall,
            }));
            if self.total_equity() >= self.margin_used && self.total_equity() > Decimal::ZERO {
                break;
            }
        }

        Ok((events, closed_trades))
    }

    pub fn subportfolio_view(&self, index: u8) -> SubPortfolioView {
        let mut long_notional = Decimal::ZERO;
        let mut short_notional = Decimal::ZERO;
        for pos in self.positions.values() {
            match pos.side {
                PositionSide::Long => long_notional += pos.notional_value(),
                PositionSide::Short => short_notional += pos.notional_value(),
            }
        }
        let unrealized = self.unrealized_pnl();
        let equity = self.available_cash + self.margin_used + unrealized;
        let available_margin = self.available_cash.max(Decimal::ZERO);
        SubPortfolioView {
            index,
            kind: SubPortfolioKind::IndexFutures,
            initial_cash: money_view(self.initial_cash),
            available_cash: money_view(self.available_cash),
            frozen_cash: Money::zero(Currency::Cny, PRICE_SCALE as u8),
            margin_used: money_view(self.margin_used),
            available_margin: money_view(available_margin),
            market_value: Money::zero(Currency::Cny, PRICE_SCALE as u8),
            long_notional: money_view(long_notional),
            short_notional: money_view(short_notional),
            total_equity: money_view(equity),
            realized_pnl: money_view(self.realized_pnl),
            unrealized_pnl: money_view(unrealized),
        }
    }

    pub fn position_views(&self, subportfolio_index: u8) -> Vec<FuturePositionView> {
        self.positions
            .values()
            .map(|p| p.view(subportfolio_index))
            .collect()
    }
}

/// Polymorphic sub-account aligned with JoinQuant `SubPortfolio`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubPortfolio {
    Stock(Account),
    IndexFutures(FutureAccount),
}

impl SubPortfolio {
    pub fn kind(&self) -> SubPortfolioKind {
        match self {
            Self::Stock(_) => SubPortfolioKind::Stock,
            Self::IndexFutures(_) => SubPortfolioKind::IndexFutures,
        }
    }

    pub fn available_cash(&self) -> Decimal {
        match self {
            Self::Stock(a) => a.available_cash,
            Self::IndexFutures(f) => f.available_cash,
        }
    }

    pub fn cash_total(&self) -> Decimal {
        match self {
            Self::Stock(a) => a.available_cash + a.frozen_cash,
            Self::IndexFutures(f) => f.available_cash,
        }
    }

    pub fn margin_used(&self) -> Decimal {
        match self {
            Self::Stock(_) => Decimal::ZERO,
            Self::IndexFutures(f) => f.margin_used,
        }
    }

    pub fn market_value(&self) -> Decimal {
        match self {
            Self::Stock(a) => a
                .positions
                .values()
                .map(crate::Position::market_value)
                .sum(),
            Self::IndexFutures(_) => Decimal::ZERO,
        }
    }

    pub fn total_equity(&self) -> Decimal {
        match self {
            Self::Stock(a) => a.available_cash + a.frozen_cash + self.market_value(),
            Self::IndexFutures(f) => f.total_equity(),
        }
    }

    pub fn realized_pnl(&self) -> Decimal {
        match self {
            Self::Stock(a) => a.realized_pnl,
            Self::IndexFutures(f) => f.realized_pnl,
        }
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        match self {
            Self::Stock(a) => a
                .positions
                .values()
                .map(crate::Position::unrealized_pnl)
                .sum(),
            Self::IndexFutures(f) => f.unrealized_pnl(),
        }
    }

    pub fn initial_cash(&self) -> Decimal {
        match self {
            Self::Stock(a) => a.initial_cash,
            Self::IndexFutures(f) => f.initial_cash,
        }
    }

    pub fn subportfolio_view(&self, index: u8) -> SubPortfolioView {
        match self {
            Self::Stock(a) => {
                let mv = self.market_value();
                let eq = a.available_cash + a.frozen_cash + mv;
                let zero = Money::zero(Currency::Cny, PRICE_SCALE as u8);
                SubPortfolioView {
                    index,
                    kind: SubPortfolioKind::Stock,
                    initial_cash: money_view(a.initial_cash),
                    available_cash: money_view(a.available_cash),
                    frozen_cash: money_view(a.frozen_cash),
                    margin_used: zero,
                    available_margin: money_view(a.available_cash),
                    market_value: money_view(mv),
                    long_notional: money_view(mv),
                    short_notional: zero,
                    total_equity: money_view(eq),
                    realized_pnl: money_view(a.realized_pnl),
                    unrealized_pnl: money_view(self.unrealized_pnl()),
                }
            }
            Self::IndexFutures(f) => f.subportfolio_view(index),
        }
    }

    pub fn debit_transfer(&mut self, amount: Decimal) -> Result<(), String> {
        let avail = self.available_cash();
        if amount <= Decimal::ZERO {
            return Err("transfer amount must be positive".into());
        }
        if avail < amount {
            return Err("insufficient available cash for transfer".into());
        }
        match self {
            Self::Stock(a) => a.available_cash -= amount,
            Self::IndexFutures(f) => f.available_cash -= amount,
        }
        Ok(())
    }

    pub fn credit_transfer(&mut self, amount: Decimal) {
        match self {
            Self::Stock(a) => a.available_cash += amount,
            Self::IndexFutures(f) => f.available_cash += amount,
        }
    }
}
