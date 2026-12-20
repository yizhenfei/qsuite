pub mod account;
mod attribution;
pub mod broker;
pub mod config;
pub mod corporate_action;
pub mod engine;
pub mod error;
pub mod market_view;
pub mod metrics;
pub mod order;
pub mod report;

pub use account::{Account, FillFees, Position, PositionLot};
pub use config::{
    BacktestConfig, DailyFactorTable, DividendTaxMode, RiskFreeDailyMethod, StampDutyMode,
};
pub use corporate_action::{CorporateActionEvent, DelistEvent, SettlementEvent};
pub use engine::{BacktestEngine, BacktestResult};
pub use error::BacktestError;
pub use market_view::{MarketSnapshotBase, MarketView, MarketWindowMeta};
pub use metrics::{BacktestMetrics, YearlyMetrics};
pub use order::{
    DailyEquityRow, FillRecord, OrderRecord, RejectStats, RejectStatsExt, StrategyLogEntry,
};
pub use report::{export_report_dir, render_text_report};

use qsuite_core::{CoreError, PRICE_SCALE, SecurityId, TradeDate};
use qsuite_strategy_sdk::{DateInt, Symbol};
use rust_decimal::Decimal;

fn date_int(date: TradeDate) -> DateInt {
    DateInt(date.days_since_epoch())
}

pub fn symbol_from_security_id(id: SecurityId) -> Symbol {
    symbol(id)
}

fn symbol(id: SecurityId) -> Symbol {
    let mut bytes = [0; 12];
    bytes[..6].copy_from_slice(id.code().as_bytes());
    bytes[6] = b'.';
    bytes[7..9].copy_from_slice(id.exchange().market_suffix().as_bytes());
    Symbol { bytes, len: 9 }
}

fn sdk_raw(value: Decimal) -> Result<i64, CoreError> {
    let mut value = qsuite_core::round_half_up(value, PRICE_SCALE)?;
    value.rescale(PRICE_SCALE);
    i64::try_from(value.mantissa())
        .ok()
        .filter(|&raw| raw != i64::MIN && value.scale() == PRICE_SCALE)
        .ok_or(CoreError::DecimalOverflow)
}

#[cfg(test)]
mod tests;
