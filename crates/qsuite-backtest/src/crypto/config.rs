use std::collections::BTreeMap;

use qsuite_core::{BarInterval, CryptoInstrumentId};
use qsuite_factor_types::backtest::{exact_decimal, optional_string};
use qsuite_strategy_sdk::{FactorView, LogLevel};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::BacktestError;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CryptoBacktestConfig {
    #[serde(with = "qsuite_factor_types::display_serde")]
    pub interval: BarInterval,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub lookback_bars: usize,
    #[serde(with = "exact_decimal")]
    pub initial_cash: Decimal,
    #[serde(default, with = "optional_string")]
    pub benchmark: Option<CryptoInstrumentId>,
    #[serde(with = "exact_decimal")]
    pub spot_maker_fee_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub spot_taker_fee_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub perp_maker_fee_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub perp_taker_fee_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub slippage_bps: Decimal,
    pub max_leverage: u32,
    #[serde(with = "exact_decimal")]
    pub maintenance_margin_rate: Decimal,
    #[serde(with = "exact_decimal")]
    pub liquidation_fee_rate: Decimal,
    #[serde(default)]
    pub intrabar_1m: bool,
    #[serde(with = "CryptoLogLevelSerde")]
    pub log_level: LogLevel,
    #[serde(default = "logging_enabled")]
    pub log_enabled: bool,
    #[serde(with = "exact_decimal")]
    pub risk_free_rate: Decimal,
    #[serde(skip)]
    pub factors: BTreeMap<String, BTreeMap<i64, Vec<FactorView>>>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "LogLevel")]
enum CryptoLogLevelSerde {
    Debug,
    Info,
    Warn,
    Error,
}

const fn logging_enabled() -> bool {
    true
}

impl CryptoBacktestConfig {
    pub fn new(interval: BarInterval, start_time_ms: i64, end_time_ms: i64) -> Self {
        Self {
            interval,
            start_time_ms,
            end_time_ms,
            lookback_bars: 250,
            initial_cash: Decimal::from(100_000),
            benchmark: None,
            spot_maker_fee_rate: Decimal::new(10, 4), // 0.10%
            spot_taker_fee_rate: Decimal::new(10, 4), // 0.10%
            perp_maker_fee_rate: Decimal::new(2, 4),  // 0.02%
            perp_taker_fee_rate: Decimal::new(5, 4),  // 0.05%
            slippage_bps: Decimal::ZERO,
            max_leverage: 1,
            maintenance_margin_rate: Decimal::new(5, 3), // 0.5%
            liquidation_fee_rate: Decimal::new(5, 3),    // 0.5%
            intrabar_1m: false,
            log_level: LogLevel::Info,
            log_enabled: true,
            risk_free_rate: Decimal::ZERO,
            factors: BTreeMap::new(),
        }
    }

    pub fn validate(&self) -> Result<(), BacktestError> {
        if self.interval == BarInterval::M5 {
            return Err(BacktestError::InvalidConfig(
                "5m interval is reserved for OI metrics and not supported for crypto backtesting"
                    .into(),
            ));
        }
        if self.start_time_ms > self.end_time_ms {
            return Err(BacktestError::InvalidConfig(
                "start_time_ms must be on or before end_time_ms".into(),
            ));
        }
        if self.initial_cash <= Decimal::ZERO {
            return Err(BacktestError::InvalidConfig(
                "initial_cash must be positive".into(),
            ));
        }
        if !(1..=20).contains(&self.max_leverage) {
            return Err(BacktestError::InvalidConfig(
                "max_leverage must be between 1 and 20".into(),
            ));
        }
        for (name, rate) in [
            ("spot_maker_fee_rate", self.spot_maker_fee_rate),
            ("spot_taker_fee_rate", self.spot_taker_fee_rate),
            ("perp_maker_fee_rate", self.perp_maker_fee_rate),
            ("perp_taker_fee_rate", self.perp_taker_fee_rate),
            ("maintenance_margin_rate", self.maintenance_margin_rate),
            ("liquidation_fee_rate", self.liquidation_fee_rate),
        ] {
            if !(Decimal::ZERO..=Decimal::ONE).contains(&rate) {
                return Err(BacktestError::InvalidConfig(format!(
                    "{name} must be between 0 and 1"
                )));
            }
        }
        if !(Decimal::ZERO..Decimal::from(10_000)).contains(&self.slippage_bps) {
            return Err(BacktestError::InvalidConfig(
                "slippage_bps must be in [0, 10000)".into(),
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
