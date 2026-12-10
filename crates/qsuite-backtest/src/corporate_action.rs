use qsuite_core::{
    ActionKind, CoreError, CorporateAction, DIVIDEND_SCALE, FeeType, PRICE_SCALE, SecurityId,
    TradeDate, round_half_up, to_scaled_i64,
};
use qsuite_strategy_sdk::Symbol;
use rust_decimal::Decimal;

use crate::{BacktestError, DividendTaxMode, MarketView, Position, PositionLot, account::amount};

const EQUITY_SCALE: i128 = 10_i128.pow(DIVIDEND_SCALE);
const MONEY_DIVISOR: i128 = 10_i128.pow(DIVIDEND_SCALE - PRICE_SCALE);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DelistEvent {
    pub date: TradeDate,
    pub delist_date: TradeDate,
    pub symbol: Symbol,
    pub security_id: SecurityId,
    pub qty: i64,
    pub last_close: Option<Decimal>,
    pub settlement_price: Decimal,
    pub proceeds: Decimal,
    pub realized_pnl: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorporateActionEvent {
    pub date: TradeDate,
    pub symbol: Symbol,
    pub security_id: SecurityId,
    pub action_kind: ActionKind,
    pub qty_before: i64,
    pub qty_after: i64,
    pub cash_dividend: Decimal,
    pub dividend_tax: Decimal,
    pub cash_in_lieu: Decimal,
    pub rights_entitlement_qty: i128,
    pub rights_subscribed_qty: i64,
    pub rights_cost: Decimal,
    pub total_cost_before: Decimal,
    pub total_cost_after: Decimal,
    pub realized_pnl: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettlementEvent {
    Delist(DelistEvent),
    CorporateAction(CorporateActionEvent),
}

pub(crate) fn apply_corporate_action(
    position: &mut Position,
    cash: &mut Decimal,
    market: &MarketView,
    action: &CorporateAction,
    dividend_tax_mode: DividendTaxMode,
) -> Result<CorporateActionEvent, BacktestError> {
    let qty_before = position.total_qty;
    let total_cost_before = position.total_cost;
    let div = i128::from(to_scaled_i64(
        action.cash_dividend_per_unit,
        DIVIDEND_SCALE,
    )?);
    let multiplier = i128::from(to_scaled_i64(action.share_multiplier, DIVIDEND_SCALE)?);
    let cash_dividend = amount(qty_before, action.cash_dividend_per_unit)?;
    let dividend_tax = if dividend_tax_mode == DividendTaxMode::Statutory
        && action.cash_dividend_per_unit > Decimal::ZERO
        && market
            .security_info_core(position.symbol)
            .and_then(|info| info.fee_type)
            == Some(FeeType::Stock)
    {
        dividend_tax(
            &position.lots,
            action.ex_date,
            action.cash_dividend_per_unit,
        )?
    } else {
        Decimal::ZERO
    };
    let net_dividend = cash_dividend - dividend_tax;
    let new_shares = i128::from(qty_before) * multiplier;
    let qty_after_split = as_qty(new_shares / EQUITY_SCALE)?;
    let fraction = new_shares % EQUITY_SCALE;

    let missing_price = || {
        CoreError::InvalidCorporateAction(format!(
            "missing reference price for {} on {}",
            action.security_id, action.ex_date
        ))
    };
    let pre_close = || {
        market
            .raw_bar_on(position.symbol, action.ex_date)
            .map(|bar| bar.pre_close)
            .ok_or_else(missing_price)
    };
    let cash_in_lieu = if fraction == 0 {
        Decimal::ZERO
    } else if action.action_kind == ActionKind::ShareReform {
        let prev_close = market
            .previous_bar_close(position.symbol, action.ex_date)
            .ok_or_else(missing_price)?;
        let prev = i128::from(to_scaled_i64(prev_close, PRICE_SCALE)?) * MONEY_DIVISOR;
        if prev <= div {
            return Err(CoreError::InvalidCorporateAction(
                "share reform dividend must be below the previous close".into(),
            )
            .into());
        }
        round_ratio(fraction * (prev - div), multiplier * MONEY_DIVISOR)?
    } else {
        let reference = i128::from(to_scaled_i64(pre_close()?, PRICE_SCALE)?);
        round_ratio(fraction * reference, EQUITY_SCALE)?
    };
    let available = *cash + net_dividend + cash_in_lieu;
    let mut entitlement = 0;
    let mut subscribed = 0;
    if action.action_kind == ActionKind::RightsIssue {
        let rights = i128::from(to_scaled_i64(action.rights_ratio, DIVIDEND_SCALE)?);
        entitlement = i128::from(qty_before) * rights / EQUITY_SCALE;
        if action.rights_price < pre_close()? {
            let spendable = available.trunc_with_scale(PRICE_SCALE);
            let cash_units = spendable.mantissa() * 10_i128.pow(PRICE_SCALE - spendable.scale());
            let price = i128::from(to_scaled_i64(action.rights_price, PRICE_SCALE)?);
            let affordable = cash_units / price;
            subscribed = as_qty(entitlement.min(affordable))?;
        }
    }
    let qty_after = qty_after_split
        .checked_add(subscribed)
        .ok_or(CoreError::DecimalOverflow)?;
    let rights_cost = amount(subscribed, action.rights_price)?;
    let mut total_cost = total_cost_before - net_dividend + rights_cost;
    let mut realized_pnl = cash_in_lieu;
    if qty_after == 0 {
        realized_pnl -= total_cost;
        total_cost = Decimal::ZERO;
    }

    if multiplier == EQUITY_SCALE {
        position.sellable_qty += subscribed;
    } else {
        scale_lots(&mut position.lots, multiplier, qty_after_split)?;
        position.sellable_qty = qty_after;
        position.frozen_sell_qty = 0;
    }
    if subscribed > 0 {
        position.add_lot(action.ex_date, subscribed);
    }
    position.total_qty = qty_after;
    position.total_cost = total_cost;
    position.update_avg_cost()?;
    *cash = available - rights_cost;
    Ok(CorporateActionEvent {
        date: action.ex_date,
        symbol: position.symbol,
        security_id: action.security_id,
        action_kind: action.action_kind,
        qty_before,
        qty_after,
        cash_dividend,
        dividend_tax,
        cash_in_lieu,
        rights_entitlement_qty: entitlement,
        rights_subscribed_qty: subscribed,
        rights_cost,
        total_cost_before,
        total_cost_after: total_cost,
        realized_pnl,
    })
}

fn dividend_tax(
    lots: &[PositionLot],
    ex_date: TradeDate,
    per_unit: Decimal,
) -> Result<Decimal, CoreError> {
    let taxable_qty: Decimal = lots
        .iter()
        .map(|lot| {
            let days = ex_date.days_since_epoch() - lot.buy_date.days_since_epoch();
            let rate = match days {
                ..=30 => Decimal::new(20, 2),
                31..=365 => Decimal::new(10, 2),
                _ => Decimal::ZERO,
            };
            Decimal::from(lot.qty) * rate
        })
        .sum();
    let tax = per_unit
        .checked_mul(taxable_qty)
        .ok_or(CoreError::DecimalOverflow)?;
    round_half_up(tax, PRICE_SCALE)
}

fn scale_lots(
    lots: &mut Vec<PositionLot>,
    multiplier: i128,
    qty_after: i64,
) -> Result<(), CoreError> {
    let mut remainders = Vec::with_capacity(lots.len());
    let mut remaining = qty_after;
    for (index, lot) in lots.iter_mut().enumerate() {
        let scaled = i128::from(lot.qty) * multiplier;
        lot.qty = as_qty(scaled / EQUITY_SCALE)?;
        remaining -= lot.qty;
        remainders.push((scaled % EQUITY_SCALE, index));
    }
    remainders.sort_unstable_by_key(|&(fraction, index)| (std::cmp::Reverse(fraction), index));
    for (_, index) in remainders.into_iter().take(remaining as usize) {
        lots[index].qty += 1;
    }
    lots.retain(|lot| lot.qty > 0);
    Ok(())
}

fn as_qty(value: i128) -> Result<i64, CoreError> {
    i64::try_from(value).map_err(|_| CoreError::DecimalOverflow)
}

fn round_ratio(numerator: i128, denominator: i128) -> Result<Decimal, CoreError> {
    Decimal::try_from_i128_with_scale((numerator + denominator / 2) / denominator, PRICE_SCALE)
        .map_err(|_| CoreError::DecimalOverflow)
}
