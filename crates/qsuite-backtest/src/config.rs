use qsuite_core::{CALENDAR_START_DATE, SecurityId, TradeDate};
use qsuite_strategy_sdk::LogLevel;
use rust_decimal::Decimal;

use crate::{BacktestError, sdk_raw};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StampDutyMode {
    #[default]
    Historical,
    Fixed(Decimal),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BacktestConfig {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub lookback_days: usize,
    pub initial_cash: Decimal,
    pub benchmark: Option<SecurityId>,
    pub commission_rate: Decimal,
    pub min_commission: Decimal,
    pub etf_min_commission: Decimal,
    pub stamp_duty: StampDutyMode,
    pub transfer_fee_rate: Decimal,
    pub slippage_bps: u32,
    pub slippage_ticks: u32,
    pub max_volume_ratio: Decimal,
    pub delist_recovery_ratio: Decimal,
    pub log_level: LogLevel,
    pub log_enabled: bool,
    pub risk_free_rate: Decimal,
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            start_date: CALENDAR_START_DATE,
            end_date: CALENDAR_START_DATE,
            lookback_days: 250,
            initial_cash: Decimal::from(1_000_000),
            benchmark: Some(SecurityId::parse("000300.SH").expect("valid default benchmark")),
            commission_rate: Decimal::new(25, 5),
            min_commission: Decimal::from(5),
            etf_min_commission: Decimal::from(5),
            stamp_duty: StampDutyMode::Historical,
            transfer_fee_rate: Decimal::new(1, 5),
            slippage_bps: 0,
            slippage_ticks: 0,
            max_volume_ratio: Decimal::new(10, 2),
            delist_recovery_ratio: Decimal::ONE,
            log_level: LogLevel::Info,
            log_enabled: true,
            risk_free_rate: Decimal::ZERO,
        }
    }
}

impl BacktestConfig {
    pub fn new(start_date: TradeDate, end_date: TradeDate) -> Self {
        Self {
            start_date,
            end_date,
            ..Self::default()
        }
    }

    pub fn validate(&self) -> Result<(), BacktestError> {
        validate_dates(self.start_date, self.end_date)?;
        if !sdk_raw(self.initial_cash).is_ok_and(|cash| cash > 0) {
            return Err(BacktestError::InvalidConfig(
                "initial_cash must be positive and representable in the account view".into(),
            ));
        }
        for (name, value) in [
            ("min_commission", self.min_commission),
            ("etf_min_commission", self.etf_min_commission),
        ] {
            if value < Decimal::ZERO || sdk_raw(value).is_err() {
                return Err(BacktestError::InvalidConfig(format!(
                    "{name} must be nonnegative and representable"
                )));
            }
        }
        for (name, value) in [
            ("commission_rate", self.commission_rate),
            ("transfer_fee_rate", self.transfer_fee_rate),
            ("max_volume_ratio", self.max_volume_ratio),
            ("delist_recovery_ratio", self.delist_recovery_ratio),
        ] {
            validate_ratio(name, value)?;
        }
        if let StampDutyMode::Fixed(rate) = self.stamp_duty {
            validate_ratio("fixed stamp duty", rate)?;
        }
        if self.slippage_bps > 10_000 {
            return Err(BacktestError::InvalidConfig(
                "slippage_bps must be at most 10000".into(),
            ));
        }
        if self.risk_free_rate <= -Decimal::ONE {
            return Err(BacktestError::InvalidConfig(
                "risk_free_rate must be greater than -1".into(),
            ));
        }
        Ok(())
    }
}

pub(crate) fn validate_dates(start: TradeDate, end: TradeDate) -> Result<(), BacktestError> {
    if start > end {
        return Err(BacktestError::InvalidConfig(
            "start_date must be on or before end_date".into(),
        ));
    }
    Ok(())
}

pub(crate) fn validate_ratio(name: &str, value: Decimal) -> Result<(), BacktestError> {
    if !(Decimal::ZERO..=Decimal::ONE).contains(&value) {
        return Err(BacktestError::InvalidConfig(format!(
            "{name} must be between 0 and 1"
        )));
    }
    Ok(())
}
