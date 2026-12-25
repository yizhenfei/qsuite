use qsuite_core::{CALENDAR_START_DATE, FeeType, FutureProduct, SecurityId, TradeDate};
use qsuite_strategy_sdk::{FactorView, LogLevel};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::{collections::BTreeMap, sync::Arc};

use qsuite_backtest_types::{exact_decimal, optional_decimal};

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

#[derive(Debug, PartialEq)]
struct DailyFactorStorage {
    dates: Box<[TradeDate]>,
    offsets: Box<[usize]>,
    entries: Box<[FactorView]>,
}

/// Immutable, strictly sorted (by `trade_date` ASC, `symbol` ASC) daily mounted factor table.
/// Backed by a shared contiguous CSR slice to eliminate per-day `Vec` heap fragmentation and allow
/// zero-copy `Arc` sharing (and date-windowed views) across factor slots and concurrent backtests.
#[derive(Debug, Clone)]
pub struct DailyFactorTable {
    storage: Arc<DailyFactorStorage>,
    window: Option<(TradeDate, TradeDate)>,
}

impl PartialEq for DailyFactorTable {
    fn eq(&self, other: &Self) -> bool {
        if self.window.is_none() && other.window.is_none() {
            return Arc::ptr_eq(&self.storage, &other.storage) || self.storage == other.storage;
        }
        let (s_start, s_end) = self.date_index_range();
        let (o_start, o_end) = other.date_index_range();
        if self.storage.dates[s_start..s_end] != other.storage.dates[o_start..o_end] {
            return false;
        }
        (s_start..s_end).zip(o_start..o_end).all(|(si, oi)| {
            self.storage.entries[self.storage.offsets[si]..self.storage.offsets[si + 1]]
                == other.storage.entries[other.storage.offsets[oi]..other.storage.offsets[oi + 1]]
        })
    }
}

impl DailyFactorTable {
    fn date_index_range(&self) -> (usize, usize) {
        let dates = &self.storage.dates;
        match self.window {
            None => (0, dates.len()),
            Some((min_d, max_d)) => {
                let start = dates.partition_point(|&d| d < min_d);
                let end = dates.partition_point(|&d| d <= max_d);
                (start, end.max(start))
            }
        }
    }

    pub fn from_daily_rows(rows: BTreeMap<TradeDate, Vec<(SecurityId, f64)>>) -> Self {
        let day_count = rows.len();
        let total: usize = rows.values().map(Vec::len).sum();
        let mut dates = Vec::with_capacity(day_count);
        let mut offsets = Vec::with_capacity(day_count + 1);
        let mut entries = Vec::with_capacity(total);
        offsets.push(0);
        for (date, values) in rows {
            dates.push(date);
            let start = entries.len();
            entries.extend(values.into_iter().map(|(id, value)| FactorView {
                symbol: crate::symbol_from_security_id(id),
                value,
            }));
            let slice = &mut entries[start..];
            if !slice.is_sorted_by_key(|v| v.symbol) {
                slice.sort_unstable_by_key(|v| v.symbol);
            }
            offsets.push(entries.len());
        }
        Self {
            storage: Arc::new(DailyFactorStorage {
                dates: dates.into_boxed_slice(),
                offsets: offsets.into_boxed_slice(),
                entries: entries.into_boxed_slice(),
            }),
            window: None,
        }
    }

    pub fn from_factor_map(map: BTreeMap<TradeDate, Vec<FactorView>>) -> Self {
        let day_count = map.len();
        let total: usize = map.values().map(Vec::len).sum();
        let mut dates = Vec::with_capacity(day_count);
        let mut offsets = Vec::with_capacity(day_count + 1);
        let mut entries = Vec::with_capacity(total);
        offsets.push(0);
        for (date, values) in map {
            dates.push(date);
            let start = entries.len();
            entries.extend(values);
            let slice = &mut entries[start..];
            if !slice.is_sorted_by_key(|v| v.symbol) {
                slice.sort_unstable_by_key(|v| v.symbol);
            }
            offsets.push(entries.len());
        }
        Self {
            storage: Arc::new(DailyFactorStorage {
                dates: dates.into_boxed_slice(),
                offsets: offsets.into_boxed_slice(),
                entries: entries.into_boxed_slice(),
            }),
            window: None,
        }
    }

    /// Returns a zero-copy view restricted to `[min_date, max_date]` inclusive.
    pub fn windowed(&self, min_date: TradeDate, max_date: TradeDate) -> Self {
        let window = match self.window {
            Some((cur_min, cur_max)) => Some((cur_min.max(min_date), cur_max.min(max_date))),
            None => Some((min_date, max_date)),
        };
        Self {
            storage: Arc::clone(&self.storage),
            window,
        }
    }

    /// Returns `true` when both tables share the exact same backing CSR allocation.
    pub fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.storage, &other.storage)
    }

    pub fn slice_on(&self, date: TradeDate) -> &[FactorView] {
        if let Some((min_d, max_d)) = self.window
            && (date < min_d || date > max_d)
        {
            return &[];
        }
        self.storage.dates.binary_search(&date).map_or(&[], |i| {
            &self.storage.entries[self.storage.offsets[i]..self.storage.offsets[i + 1]]
        })
    }

    pub fn heap_bytes(&self) -> usize {
        std::mem::size_of_val(&*self.storage.dates)
            + std::mem::size_of_val(&*self.storage.offsets)
            + std::mem::size_of_val(&*self.storage.entries)
    }

    pub fn is_empty(&self) -> bool {
        self.entries_len() == 0
    }

    pub fn dates_len(&self) -> usize {
        let (start, end) = self.date_index_range();
        end - start
    }

    pub fn entries_len(&self) -> usize {
        let (start, end) = self.date_index_range();
        self.storage.offsets[end] - self.storage.offsets[start]
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RiskFreeDailyMethod {
    // Configurations archived before the daily convention was recorded.
    #[default]
    #[serde(rename = "compound_252")]
    Compound252,
    #[serde(rename = "simple_252")]
    Simple252,
}

pub use qsuite_backtest_types::{
    DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_TODAY_COMMISSION_RATE,
    DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_YESTERDAY_COMMISSION_RATE,
    DEFAULT_EQUITY_INDEX_FUTURE_MAINTENANCE_MARGIN_RATE, DEFAULT_EQUITY_INDEX_FUTURE_MARGIN_RATE,
    DEFAULT_EQUITY_INDEX_FUTURE_OPEN_COMMISSION_RATE, EffectiveFutureRule,
    EquityIndexFutureDefaults, FutureCommissionMode, FutureCommissionModel,
    FutureProductRuleOverride, SubPortfolioConfig, SubPortfolioKind,
};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(remote = "Self")]
pub struct BacktestConfig {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub lookback_days: usize,
    #[serde(default)]
    pub holdings_attribution: bool,
    #[serde(with = "exact_decimal")]
    pub initial_cash: Decimal,
    #[serde(default)]
    pub subportfolios: Vec<SubPortfolioConfig>,
    #[serde(default = "default_future_margin_rate", with = "exact_decimal")]
    pub future_margin_rate: Decimal,
    #[serde(
        default = "default_future_maintenance_margin_rate",
        with = "exact_decimal"
    )]
    pub future_maintenance_margin_rate: Decimal,
    #[serde(
        default = "default_future_open_commission_rate",
        with = "exact_decimal"
    )]
    pub future_open_commission_rate: Decimal,
    #[serde(
        default = "default_future_close_yesterday_commission_rate",
        with = "exact_decimal"
    )]
    pub future_close_yesterday_commission_rate: Decimal,
    #[serde(
        default = "default_future_close_today_commission_rate",
        with = "exact_decimal"
    )]
    pub future_close_today_commission_rate: Decimal,
    #[serde(default = "default_future_slippage_ticks")]
    pub future_slippage_ticks: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub future_product_overrides: BTreeMap<FutureProduct, FutureProductRuleOverride>,
    #[serde(default)]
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
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_decimal"
    )]
    pub etf_slippage_bps: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf_slippage_ticks: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_decimal"
    )]
    pub money_market_etf_slippage_bps: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub money_market_etf_slippage_ticks: Option<u32>,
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
    #[serde(default)]
    pub risk_free_daily_method: RiskFreeDailyMethod,
    #[serde(skip)]
    pub factors: BTreeMap<String, Arc<DailyFactorTable>>,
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

fn default_future_margin_rate() -> Decimal {
    DEFAULT_EQUITY_INDEX_FUTURE_MARGIN_RATE
}

fn default_future_maintenance_margin_rate() -> Decimal {
    DEFAULT_EQUITY_INDEX_FUTURE_MAINTENANCE_MARGIN_RATE
}

fn default_future_open_commission_rate() -> Decimal {
    DEFAULT_EQUITY_INDEX_FUTURE_OPEN_COMMISSION_RATE
}

fn default_future_close_yesterday_commission_rate() -> Decimal {
    DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_YESTERDAY_COMMISSION_RATE
}

fn default_future_close_today_commission_rate() -> Decimal {
    DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_TODAY_COMMISSION_RATE
}

const fn default_future_slippage_ticks() -> u32 {
    1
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
        for key in [
            "slippage_bps",
            "etf_slippage_bps",
            "money_market_etf_slippage_bps",
        ] {
            if let Some(number) = value.get(key).and_then(serde_json::Value::as_number) {
                value[key] = number.to_string().into();
            }
        }
        if let Some(overrides) = value
            .get_mut("future_product_overrides")
            .and_then(serde_json::Value::as_object_mut)
        {
            for entry in overrides.values_mut() {
                let Some(obj) = entry.as_object_mut() else {
                    continue;
                };
                for key in [
                    "margin_rate",
                    "maintenance_margin_rate",
                    "open_commission",
                    "close_yesterday_commission",
                    "close_today_commission",
                ] {
                    if let Some(number) = obj.get(key).and_then(serde_json::Value::as_number) {
                        obj.insert(key.into(), number.to_string().into());
                    }
                }
            }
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
            holdings_attribution: false,
            initial_cash: Decimal::from(1_000_000),
            subportfolios: Vec::new(),
            future_margin_rate: default_future_margin_rate(),
            future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
            future_open_commission_rate: default_future_open_commission_rate(),
            future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(
            ),
            future_close_today_commission_rate: default_future_close_today_commission_rate(),
            future_slippage_ticks: default_future_slippage_ticks(),
            future_product_overrides: BTreeMap::new(),
            benchmark: Some(SecurityId::parse("000300.SH").expect("valid default benchmark")),
            commission_rate: Decimal::new(25, 5),
            min_commission: Decimal::from(5),
            etf_min_commission: Decimal::from(5),
            stamp_duty: StampDutyMode::Historical,
            dividend_tax: DividendTaxMode::default(),
            transfer_fee_rate: Decimal::new(1, 5),
            slippage_bps: Decimal::ZERO,
            slippage_ticks: 0,
            etf_slippage_bps: None,
            etf_slippage_ticks: None,
            money_market_etf_slippage_bps: None,
            money_market_etf_slippage_ticks: None,
            max_volume_ratio: Decimal::new(10, 2),
            delist_recovery_ratio: Decimal::ONE,
            log_level: LogLevel::Info,
            log_enabled: true,
            risk_free_rate: Decimal::ZERO,
            risk_free_daily_method: RiskFreeDailyMethod::Simple252,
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

    pub fn insert_factor_map(
        &mut self,
        slot: impl Into<String>,
        daily: BTreeMap<TradeDate, Vec<FactorView>>,
    ) {
        self.factors.insert(
            slot.into(),
            Arc::new(DailyFactorTable::from_factor_map(daily)),
        );
    }

    pub fn effective_subportfolios(&self) -> Vec<SubPortfolioConfig> {
        if self.subportfolios.is_empty() {
            vec![SubPortfolioConfig {
                kind: SubPortfolioKind::Stock,
                initial_cash: self.initial_cash,
            }]
        } else {
            self.subportfolios.clone()
        }
    }

    pub fn has_futures_subportfolio(&self) -> bool {
        self.subportfolios.iter().any(|s| s.kind.is_futures())
    }

    pub fn equity_index_future_defaults(&self) -> EquityIndexFutureDefaults {
        EquityIndexFutureDefaults {
            margin_rate: self.future_margin_rate,
            maintenance_margin_rate: self.future_maintenance_margin_rate,
            open_commission_rate: self.future_open_commission_rate,
            close_yesterday_commission_rate: self.future_close_yesterday_commission_rate,
            close_today_commission_rate: self.future_close_today_commission_rate,
        }
    }

    pub fn has_non_default_future_scalars(&self) -> bool {
        self.equity_index_future_defaults() != EquityIndexFutureDefaults::default()
            || self.future_slippage_ticks != default_future_slippage_ticks()
    }

    pub fn effective_future_rule(
        &self,
        product: FutureProduct,
    ) -> Result<EffectiveFutureRule, BacktestError> {
        qsuite_backtest_types::resolve_future_product_rule(
            product,
            self.equity_index_future_defaults(),
            self.future_product_overrides.get(&product),
        )
        .map_err(BacktestError::InvalidConfig)
    }

    pub fn effective_slippage(&self, fee_type: FeeType) -> (Decimal, u32) {
        match fee_type {
            FeeType::MoneyMarketEtf => (
                self.money_market_etf_slippage_bps
                    .or(self.etf_slippage_bps)
                    .unwrap_or(self.slippage_bps),
                self.money_market_etf_slippage_ticks
                    .or(self.etf_slippage_ticks)
                    .unwrap_or(self.slippage_ticks),
            ),
            FeeType::Etf => (
                self.etf_slippage_bps.unwrap_or(self.slippage_bps),
                self.etf_slippage_ticks.unwrap_or(self.slippage_ticks),
            ),
            _ => (self.slippage_bps, self.slippage_ticks),
        }
    }

    pub fn validate(&self) -> Result<(), BacktestError> {
        validate_dates(self.start_date, self.end_date)?;
        if !sdk_raw(self.initial_cash).is_ok_and(|cash| cash > 0) {
            return Err(BacktestError::InvalidConfig(
                "initial_cash must be positive and representable in the account view".into(),
            ));
        }
        if !self.subportfolios.is_empty() {
            if self.subportfolios.len() > 8 {
                return Err(BacktestError::InvalidConfig(
                    "at most 8 subportfolios are supported".into(),
                ));
            }
            let mut sum = Decimal::ZERO;
            for sub in &self.subportfolios {
                if !sdk_raw(sub.initial_cash).is_ok_and(|cash| cash >= 0) {
                    return Err(BacktestError::InvalidConfig(
                        "subportfolio initial_cash must be non-negative and representable".into(),
                    ));
                }
                sum += sub.initial_cash;
            }
            if sum != self.initial_cash {
                return Err(BacktestError::InvalidConfig(format!(
                    "sum of subportfolio initial_cash ({sum}) must equal initial_cash ({})",
                    self.initial_cash
                )));
            }
        }
        qsuite_backtest_types::validate_all_future_product_rules(
            self.equity_index_future_defaults(),
            &self.future_product_overrides,
        )
        .map_err(BacktestError::InvalidConfig)?;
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
        validate_slippage_bps("slippage_bps", self.slippage_bps)?;
        if let Some(bps) = self.etf_slippage_bps {
            validate_slippage_bps("etf_slippage_bps", bps)?;
        }
        if let Some(bps) = self.money_market_etf_slippage_bps {
            validate_slippage_bps("money_market_etf_slippage_bps", bps)?;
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

pub(crate) fn validate_slippage_bps(name: &str, value: Decimal) -> Result<(), BacktestError> {
    if !(Decimal::ZERO..Decimal::from(10_000)).contains(&value) {
        return Err(BacktestError::InvalidConfig(format!(
            "{name} must be greater than or equal to 0 and less than 10000"
        )));
    }
    Ok(())
}
