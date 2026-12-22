pub mod account;
mod attribution;
pub mod broker;
pub mod config;
pub mod corporate_action;
pub mod crypto;
pub mod engine;
pub mod error;
pub mod futures_account;
pub mod market_view;
pub mod metrics;
pub mod order;
pub mod report;

pub use account::{Account, FillFees, Position, PositionLot};
pub use config::{
    BacktestConfig, DailyFactorTable, DividendTaxMode, RiskFreeDailyMethod, StampDutyMode,
    SubPortfolioConfig, SubPortfolioKind,
};
pub use corporate_action::{
    CashTransferEvent, CorporateActionEvent, DelistEvent, FutureDeliveryEvent,
    FutureForceCloseEvent, SettlementEvent,
};
pub use engine::{BacktestEngine, BacktestResult};
pub use error::BacktestError;
pub use futures_account::{FutureAccount, FuturePosition, SubPortfolio};
pub use market_view::{MarketSnapshotBase, MarketView, MarketWindowMeta};
pub use metrics::{BacktestMetrics, YearlyMetrics};
pub use order::{
    DailyEquityRow, FillRecord, OrderRecord, RejectStats, RejectStatsExt, StrategyLogEntry,
};
pub use report::{export_report_dir, render_text_report};

use qsuite_core::{CoreError, DAY_MS, PRICE_SCALE, SecurityId, TradeDate, round_half_up};
use qsuite_strategy_sdk::{DateInt, Money, Price, Qty, Symbol};
use rust_decimal::Decimal;

fn date_int(date: TradeDate) -> DateInt {
    DateInt(date.days_since_epoch())
}

pub(crate) fn date_time_ms(date: TradeDate) -> i64 {
    i64::from(date.days_since_epoch()) * DAY_MS
}

pub fn symbol_from_security_id(id: SecurityId) -> Symbol {
    symbol(id)
}

fn symbol(id: SecurityId) -> Symbol {
    let mut bytes = [0; 24];
    bytes[..6].copy_from_slice(id.code().as_bytes());
    bytes[6] = b'.';
    bytes[7..9].copy_from_slice(id.exchange().market_suffix().as_bytes());
    Symbol { bytes, len: 9 }
}

fn sdk_raw(value: Decimal) -> Result<i64, CoreError> {
    let mut value = round_half_up(value, PRICE_SCALE)?;
    value.rescale(PRICE_SCALE);
    i64::try_from(value.mantissa())
        .ok()
        .filter(|&raw| raw != i64::MIN && value.scale() == PRICE_SCALE)
        .ok_or(CoreError::DecimalOverflow)
}

pub(crate) fn cny_price(value: Decimal) -> Price {
    sdk_raw(value).map_or(Price::NONE, Price::cny_raw)
}

pub(crate) fn cny_money(value: Decimal) -> Money {
    sdk_raw(value).map_or(Money::NONE, Money::cny_raw)
}

pub(crate) fn usdt_price(value: Decimal) -> Price {
    sdk_raw(value).map_or(Price::NONE, Price::usdt_raw)
}

pub(crate) fn usdt_money(value: Decimal) -> Money {
    sdk_raw(value).map_or(Money::NONE, Money::usdt_raw)
}

pub(crate) fn decimal_to_qty(value: Decimal, scale: u8) -> Result<Qty, CoreError> {
    let mut rounded = round_half_up(value, u32::from(scale))?;
    rounded.rescale(u32::from(scale));
    let raw = i64::try_from(rounded.mantissa())
        .ok()
        .filter(|&raw| raw != i64::MIN && rounded.scale() == u32::from(scale))
        .ok_or(CoreError::DecimalOverflow)?;
    Ok(Qty::from_raw(raw, scale))
}

pub(crate) fn qty_to_decimal(qty: Qty) -> Result<Decimal, CoreError> {
    if qty.is_none() {
        return Err(CoreError::DecimalOverflow);
    }
    Ok(Decimal::new(qty.raw(), u32::from(qty.scale())))
}

#[cfg(test)]
mod tests;
