use std::collections::BTreeMap;

use qsuite_core::{
    CoreError, PRICE_SCALE, SecurityId, SecurityInfo, SettlementCycle, TradeDate, round_half_up,
};
use qsuite_strategy_sdk::{AccountView, Currency, Money, PositionView, Qty, Symbol};
use rust_decimal::Decimal;

use crate::{
    BacktestError, DividendTaxMode, MarketView, cny_money, cny_price,
    config::validate_ratio,
    corporate_action::{DelistEvent, SettlementEvent, apply_corporate_action},
    sdk_raw, symbol,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PositionLot {
    pub buy_date: TradeDate,
    pub qty: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    pub symbol: Symbol,
    pub security_id: SecurityId,
    pub settlement_cycle: SettlementCycle,
    pub total_qty: i64,
    pub sellable_qty: i64,
    pub today_bought_qty: i64,
    pub frozen_sell_qty: i64,
    pub avg_cost: Decimal,
    pub total_cost: Decimal,
    pub last_price: Decimal,
    pub lots: Vec<PositionLot>,
}

impl Position {
    fn new(security_id: SecurityId, settlement_cycle: SettlementCycle) -> Self {
        Self {
            symbol: symbol(security_id),
            security_id,
            settlement_cycle,
            total_qty: 0,
            sellable_qty: 0,
            today_bought_qty: 0,
            frozen_sell_qty: 0,
            avg_cost: Decimal::ZERO,
            total_cost: Decimal::ZERO,
            last_price: Decimal::ZERO,
            lots: Vec::new(),
        }
    }

    pub(crate) fn add_lot(&mut self, buy_date: TradeDate, qty: i64) {
        if let Some(last) = self.lots.last_mut().filter(|lot| lot.buy_date == buy_date) {
            last.qty += qty;
        } else {
            self.lots.push(PositionLot { buy_date, qty });
        }
    }

    fn consume_lots(&mut self, mut remaining: i64) {
        let mut exhausted = 0;
        for lot in &mut self.lots {
            let consumed = remaining.min(lot.qty);
            lot.qty -= consumed;
            remaining -= consumed;
            exhausted += usize::from(lot.qty == 0);
            if remaining == 0 {
                break;
            }
        }
        self.lots.drain(..exhausted);
    }

    pub fn market_value(&self) -> Decimal {
        self.last_price * Decimal::from(self.total_qty)
    }

    pub fn unrealized_pnl(&self) -> Decimal {
        self.market_value() - self.total_cost
    }

    pub(crate) fn update_avg_cost(&mut self) -> Result<(), CoreError> {
        self.avg_cost = if self.total_qty == 0 {
            Decimal::ZERO
        } else {
            qsuite_core::mul_div_round_half_up(
                self.total_cost,
                Decimal::ONE,
                Decimal::from(self.total_qty),
                PRICE_SCALE,
            )?
        };
        Ok(())
    }

    fn view(&self) -> PositionView {
        PositionView {
            symbol: self.symbol,
            total_qty: Qty::shares(self.total_qty),
            sellable_qty: Qty::shares(self.sellable_qty),
            today_bought_qty: Qty::shares(self.today_bought_qty),
            frozen_sell_qty: Qty::shares(self.frozen_sell_qty),
            avg_cost: cny_price(self.avg_cost),
            last_price: cny_price(self.last_price),
            market_value: money_view(self.market_value()),
            unrealized_pnl: money_view(self.unrealized_pnl()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FillFees {
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
}

impl FillFees {
    fn rounded(self) -> Result<Self, BacktestError> {
        let round = |value| nonnegative_money(value, "fill fee or slippage cost");
        Ok(Self {
            commission: round(self.commission)?,
            stamp_duty: round(self.stamp_duty)?,
            transfer_fee: round(self.transfer_fee)?,
            slippage_cost: round(self.slippage_cost)?,
        })
    }

    fn transaction_cost(self) -> Decimal {
        self.commission + self.stamp_duty + self.transfer_fee
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Account {
    pub initial_cash: Decimal,
    pub available_cash: Decimal,
    pub frozen_cash: Decimal,
    pub total_commission: Decimal,
    pub total_stamp_duty: Decimal,
    pub total_dividend_tax: Decimal,
    pub total_transfer_fee: Decimal,
    pub total_slippage_cost: Decimal,
    pub realized_pnl: Decimal,
    pub positions: BTreeMap<Symbol, Position>,
    last_settled_date: Option<TradeDate>,
}

impl Account {
    pub fn new(initial_cash: Decimal) -> Result<Self, BacktestError> {
        let initial_cash = nonnegative_money(initial_cash, "initial cash")?;
        Ok(Self {
            initial_cash,
            available_cash: initial_cash,
            frozen_cash: Decimal::ZERO,
            total_commission: Decimal::ZERO,
            total_stamp_duty: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            realized_pnl: Decimal::ZERO,
            positions: BTreeMap::new(),
            last_settled_date: None,
        })
    }

    pub fn freeze_cash(&mut self, amount: Decimal) -> Result<(), BacktestError> {
        let amount = nonnegative_money(amount, "cash to freeze")?;
        if amount > self.available_cash {
            return Err(ledger_error("insufficient available cash"));
        }
        self.available_cash -= amount;
        self.frozen_cash += amount;
        Ok(())
    }

    pub fn unfreeze_cash(&mut self, amount: Decimal) -> Result<(), BacktestError> {
        let amount = nonnegative_money(amount, "cash to unfreeze")?;
        if amount > self.frozen_cash {
            return Err(ledger_error("insufficient frozen cash"));
        }
        self.available_cash += amount;
        self.frozen_cash -= amount;
        Ok(())
    }

    pub fn freeze_shares(&mut self, sym: Symbol, qty: i64) -> Result<(), BacktestError> {
        let position = self.position_mut(sym)?;
        if qty <= 0 || qty > position.sellable_qty {
            return Err(ledger_error(
                "invalid quantity of sellable shares to freeze",
            ));
        }
        position.sellable_qty -= qty;
        position.frozen_sell_qty += qty;
        Ok(())
    }

    pub fn unfreeze_shares(&mut self, sym: Symbol, qty: i64) -> Result<(), BacktestError> {
        let position = self.position_mut(sym)?;
        if qty <= 0 || qty > position.frozen_sell_qty {
            return Err(ledger_error("invalid quantity of frozen shares to release"));
        }
        position.sellable_qty += qty;
        position.frozen_sell_qty -= qty;
        Ok(())
    }

    pub fn apply_buy_fill(
        &mut self,
        security: &SecurityInfo,
        trade_date: TradeDate,
        qty: i64,
        price: Decimal,
        fees: FillFees,
        cash_to_release: Decimal,
    ) -> Result<(), BacktestError> {
        let price = fill_price(qty, price)?;
        let fees = fees.rounded()?;
        let cash_to_release = nonnegative_money(cash_to_release, "cash to release for buy fill")?;
        let settlement_cycle = security
            .settlement_cycle
            .ok_or_else(|| ledger_error("buy fill requires a tradable security"))?;
        let sym = symbol(security.security_id);
        let mut position = self
            .positions
            .get(&sym)
            .cloned()
            .unwrap_or_else(|| Position::new(security.security_id, settlement_cycle));
        if position.settlement_cycle != settlement_cycle {
            return Err(ledger_error(
                "buy fill changed the position's settlement cycle",
            ));
        }
        let cost = amount(qty, price)? + fees.transaction_cost();
        if cash_to_release > self.frozen_cash || cost > self.available_cash + cash_to_release {
            return Err(ledger_error("insufficient cash for buy fill"));
        }
        position.total_qty = position
            .total_qty
            .checked_add(qty)
            .ok_or(CoreError::DecimalOverflow)?;
        position.add_lot(trade_date, qty);
        match settlement_cycle {
            SettlementCycle::TPlus0 => position.sellable_qty += qty,
            SettlementCycle::TPlus1 => position.today_bought_qty += qty,
        }
        position.total_cost += cost;
        position.last_price = price;
        position.update_avg_cost()?;
        self.available_cash += cash_to_release - cost;
        self.frozen_cash -= cash_to_release;
        self.positions.insert(sym, position);
        self.add_fees(fees);
        Ok(())
    }

    pub fn apply_sell_fill(
        &mut self,
        sym: Symbol,
        qty: i64,
        price: Decimal,
        fees: FillFees,
        from_frozen: bool,
    ) -> Result<Decimal, BacktestError> {
        let price = fill_price(qty, price)?;
        let fees = fees.rounded()?;
        let proceeds = amount(qty, price)? - fees.transaction_cost();
        if self.available_cash + proceeds < Decimal::ZERO {
            return Err(ledger_error("insufficient cash to cover sell fees"));
        }
        let mut position = self.position_mut(sym)?.clone();
        let shares = if from_frozen {
            &mut position.frozen_sell_qty
        } else {
            &mut position.sellable_qty
        };
        if qty > *shares {
            return Err(ledger_error("insufficient shares for sell fill"));
        }
        *shares -= qty;
        let cost = if qty == position.total_qty {
            position.total_cost
        } else {
            qsuite_core::mul_div_round_half_up(
                position.total_cost,
                Decimal::from(qty),
                Decimal::from(position.total_qty),
                PRICE_SCALE,
            )?
        };
        position.total_qty -= qty;
        position.consume_lots(qty);
        position.total_cost -= cost;
        position.last_price = price;
        position.update_avg_cost()?;
        if position.total_qty == 0 {
            self.positions.remove(&sym);
        } else {
            self.positions.insert(sym, position);
        }
        let realized = proceeds - cost;
        self.available_cash += proceeds;
        self.realized_pnl += realized;
        self.add_fees(fees);
        Ok(realized)
    }

    pub fn mark_to_market(&mut self, market: &MarketView, date: TradeDate) {
        for (&sym, position) in &mut self.positions {
            if let Some(close) = market.last_known_close(sym, date) {
                position.last_price = close;
            }
        }
    }

    pub fn account_view(&self) -> AccountView {
        let market_value: Decimal = self.positions.values().map(Position::market_value).sum();
        let unrealized_pnl: Decimal = self.positions.values().map(Position::unrealized_pnl).sum();
        AccountView {
            initial_cash: money_view(self.initial_cash),
            available_cash: money_view(self.available_cash),
            frozen_cash: money_view(self.frozen_cash),
            market_value: money_view(market_value),
            total_equity: money_view(self.available_cash + self.frozen_cash + market_value),
            realized_pnl: money_view(self.realized_pnl),
            unrealized_pnl: money_view(unrealized_pnl),
            margin_used: Money::zero(Currency::Cny, 4),
            available_margin: money_view(self.available_cash),
            effective_leverage_bps: 0,
            cumulative_funding: Money::zero(Currency::Cny, 4),
        }
    }

    pub fn position_views(&self) -> Vec<PositionView> {
        self.positions.values().map(Position::view).collect()
    }

    pub fn settle_before_trading(
        &mut self,
        market: &MarketView,
        today: TradeDate,
        delist_recovery_ratio: Decimal,
        dividend_tax_mode: DividendTaxMode,
    ) -> Result<Vec<SettlementEvent>, BacktestError> {
        validate_ratio("delist_recovery_ratio", delist_recovery_ratio)?;
        if market.trading_days().binary_search(&today).is_err() {
            return Err(ledger_error(
                "settlement date is outside the backtest trading days",
            ));
        }
        match self.last_settled_date {
            Some(date) if today == date => return Ok(Vec::new()),
            Some(date) if today < date => {
                return Err(ledger_error("settlement dates must advance"));
            }
            _ => {}
        }
        let mut account = self.clone();
        for position in account.positions.values_mut() {
            if position.settlement_cycle == SettlementCycle::TPlus1 {
                position.sellable_qty += position.today_bought_qty;
                position.today_bought_qty = 0;
            }
        }
        let mut events = Vec::new();
        let mut delisted = Vec::new();
        for (&sym, position) in &account.positions {
            if let Some(delist_date) = market
                .security_info_core(sym)
                .and_then(|info| info.delist_date)
                .filter(|&date| date <= today && position.total_qty > 0)
            {
                let last_close = market.last_known_close(sym, delist_date.prev_day()?);
                let price = match last_close {
                    Some(close) => round_half_up(close * delist_recovery_ratio, PRICE_SCALE)?,
                    None if delist_recovery_ratio.is_zero() => Decimal::ZERO,
                    None => {
                        return Err(ledger_error(format!(
                            "missing last trading close for {sym}"
                        )));
                    }
                };
                let proceeds = amount(position.total_qty, price)?;
                let realized_pnl = proceeds - position.total_cost;
                account.available_cash += proceeds;
                account.realized_pnl += realized_pnl;
                delisted.push(sym);
                events.push(SettlementEvent::Delist(DelistEvent {
                    date: today,
                    delist_date,
                    symbol: sym,
                    security_id: position.security_id,
                    qty: position.total_qty,
                    last_close,
                    settlement_price: price,
                    proceeds,
                    realized_pnl,
                }));
            }
        }
        for sym in delisted {
            account.positions.remove(&sym);
        }
        for action in market.corporate_actions_on(today) {
            let sym = symbol(action.security_id);
            if let Some(position) = account.positions.get_mut(&sym).filter(|p| p.total_qty > 0) {
                let event = apply_corporate_action(
                    position,
                    &mut account.available_cash,
                    market,
                    action,
                    dividend_tax_mode,
                )?;
                account.total_dividend_tax += event.dividend_tax;
                account.realized_pnl += event.realized_pnl;
                if event.qty_after == 0 {
                    account.positions.remove(&sym);
                }
                events.push(SettlementEvent::CorporateAction(event));
            }
        }
        account.last_settled_date = Some(today);
        *self = account;
        Ok(events)
    }

    fn position_mut(&mut self, sym: Symbol) -> Result<&mut Position, BacktestError> {
        self.positions
            .get_mut(&sym)
            .ok_or_else(|| ledger_error(format!("no position for {sym}")))
    }

    fn add_fees(&mut self, fees: FillFees) {
        self.total_commission += fees.commission;
        self.total_stamp_duty += fees.stamp_duty;
        self.total_transfer_fee += fees.transfer_fee;
        self.total_slippage_cost += fees.slippage_cost;
    }
}

pub(crate) fn ledger_error(message: impl Into<String>) -> BacktestError {
    BacktestError::StrategyError(message.into())
}

pub(crate) fn amount(qty: i64, price: Decimal) -> Result<Decimal, CoreError> {
    let value = price
        .checked_mul(Decimal::from(qty))
        .ok_or(CoreError::DecimalOverflow)?;
    round_half_up(value, PRICE_SCALE)
}

fn money_view(value: Decimal) -> Money {
    cny_money(value)
}

fn nonnegative_money(value: Decimal, name: &str) -> Result<Decimal, BacktestError> {
    if value < Decimal::ZERO {
        return Err(ledger_error(format!("{name} must be nonnegative")));
    }
    Ok(Decimal::new(sdk_raw(value)?, PRICE_SCALE))
}

fn fill_price(qty: i64, price: Decimal) -> Result<Decimal, BacktestError> {
    let price = nonnegative_money(price, "fill price")?;
    if qty <= 0 || price.is_zero() {
        return Err(ledger_error("fill quantity and price must be positive"));
    }
    Ok(price)
}
