use qsuite_core::{CALENDAR_START_DATE, SecurityId, TradeDate};
use qsuite_strategy_sdk::{FactorView, LogLevel};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::collections::BTreeMap;

use qsuite_factor_types::backtest::{exact_decimal, iso_date, optional_string};

use crate::{BacktestError, sdk_raw};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum StampDutyMode {
    #[default]
    Historical,
    Fixed(#[serde(with = "exact_decimal")] Decimal),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum DividendTaxMode {
    #[default]
    Statutory,
    None,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct BacktestConfig {
    #[serde(with = "iso_date")]
    pub start_date: TradeDate,
    #[serde(with = "iso_date")]
    pub end_date: TradeDate,
    pub lookback_days: usize,
    #[serde(with = "exact_decimal")]
    pub initial_cash: Decimal,
    #[serde(default, with = "optional_string")]
    pub benchmark: Option<SecurityId>,
    #[serde(with = "exact_decimal")]
    pub commission_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub min_commission: Decimal,
    #[serde(with = "exact_decimal")]
    pub etf_min_commission: Decimal,
    pub stamp_duty: StampDutyMode,
    #[serde(default)]
    pub dividend_tax: DividendTaxMode,
    #[serde(with = "exact_decimal")]
    pub transfer_fee_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub slippage_bps: Decimal,
    pub slippage_ticks: u32,
    #[serde(with = "exact_decimal")]
    pub max_volume_ratio: Decimal,
    #[serde(with = "exact_decimal")]
    pub delist_recovery_ratio: Decimal,
    #[serde(with = "LogLevelSerde")]
    pub log_level: LogLevel,
    #[serde(default = "logging_enabled")]
    pub log_enabled: bool,
    #[serde(with = "exact_decimal")]
    pub risk_free_rate: Decimal,
    #[serde(skip)]
    pub factors: BTreeMap<String, BTreeMap<TradeDate, Vec<FactorView>>>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "LogLevel")]
enum LogLevelSerde {
    Debug,
    Info,
    Warn,
    Error,
}

const fn logging_enabled() -> bool {
    true
}

impl Serialize for BacktestConfig {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        BacktestConfig::serialize(self, serializer)
    }
}

impl<'de> Deserialize<'de> for BacktestConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut value = serde_json::Value::deserialize(deserializer)?;
        if value.get("log_level").and_then(serde_json::Value::as_str) == Some("Off") {
            value["log_level"] = "Error".into();
            value["log_enabled"] = false.into();
        }
        if let Some(number) = value
            .get("slippage_bps")
            .and_then(serde_json::Value::as_number)
        {
            value["slippage_bps"] = number.to_string().into();
        }
        BacktestConfig::deserialize(value).map_err(D::Error::custom)
    }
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
            dividend_tax: DividendTaxMode::default(),
            transfer_fee_rate: Decimal::new(1, 5),
            slippage_bps: Decimal::ZERO,
            slippage_ticks: 0,
            max_volume_ratio: Decimal::new(10, 2),
            delist_recovery_ratio: Decimal::ONE,
            log_level: LogLevel::Info,
            log_enabled: true,
            risk_free_rate: Decimal::ZERO,
            factors: BTreeMap::new(),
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
        if !(Decimal::ZERO..Decimal::from(10_000)).contains(&self.slippage_bps) {
            return Err(BacktestError::InvalidConfig(
                "slippage_bps must be greater than or equal to 0 and less than 10000".into(),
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
