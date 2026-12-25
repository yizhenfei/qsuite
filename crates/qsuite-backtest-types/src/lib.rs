use qsuite_core::{CoreError, FutureProduct, PRICE_SCALE, TradeDate, round_half_up, to_scaled_i64};
use qsuite_strategy_sdk::{ABI_VERSION, ffi::LAYOUT_HASH};
pub use qsuite_strategy_sdk::{
    ABI_VERSION as STRATEGY_ABI_VERSION, ffi::LAYOUT_HASH as STRATEGY_LAYOUT_HASH,
    strategy_sdk_fingerprint,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fmt,
    io::{self, Write},
    str::FromStr,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubPortfolioKind {
    Stock,
    #[serde(alias = "cffex_futures")]
    IndexFutures,
}

impl SubPortfolioKind {
    /// Unified CFFEX financial futures margin sub-account alias.
    pub const CFFEX_FUTURES: Self = Self::IndexFutures;

    pub const fn is_futures(self) -> bool {
        matches!(self, Self::IndexFutures)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubPortfolioConfig {
    pub kind: SubPortfolioKind,
    #[serde(with = "exact_decimal")]
    pub initial_cash: Decimal,
}

pub const DEFAULT_EQUITY_INDEX_FUTURE_MARGIN_RATE: Decimal =
    Decimal::from_parts(12, 0, 0, false, 2);
pub const DEFAULT_EQUITY_INDEX_FUTURE_MAINTENANCE_MARGIN_RATE: Decimal =
    Decimal::from_parts(8, 0, 0, false, 2);
pub const DEFAULT_EQUITY_INDEX_FUTURE_OPEN_COMMISSION_RATE: Decimal =
    Decimal::from_parts(23, 0, 0, false, 6);
pub const DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_YESTERDAY_COMMISSION_RATE: Decimal =
    Decimal::from_parts(23, 0, 0, false, 6);
pub const DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_TODAY_COMMISSION_RATE: Decimal =
    Decimal::from_parts(23, 0, 0, false, 5);
pub const DEFAULT_TREASURY_FUTURE_OPEN_FEE_PER_LOT: Decimal =
    Decimal::from_parts(3, 0, 0, false, 0);
pub const DEFAULT_TREASURY_FUTURE_CLOSE_YESTERDAY_FEE_PER_LOT: Decimal =
    Decimal::from_parts(3, 0, 0, false, 0);
pub const DEFAULT_TREASURY_FUTURE_CLOSE_TODAY_FEE_PER_LOT: Decimal = Decimal::ZERO;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FutureCommissionMode {
    ByNotional,
    PerLot,
}

impl FutureCommissionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ByNotional => "by_notional",
            Self::PerLot => "per_lot",
        }
    }
}

impl fmt::Display for FutureCommissionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FutureCommissionMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "by_notional" => Ok(Self::ByNotional),
            "per_lot" => Ok(Self::PerLot),
            other => Err(format!(
                "unknown future commission mode {other:?} (expected by_notional or per_lot)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FutureCommissionModel {
    ByNotional {
        open: Decimal,
        close_yesterday: Decimal,
        close_today: Decimal,
    },
    PerLot {
        open: Decimal,
        close_yesterday: Decimal,
        close_today: Decimal,
    },
}

impl FutureCommissionModel {
    pub const fn mode(self) -> FutureCommissionMode {
        match self {
            Self::ByNotional { .. } => FutureCommissionMode::ByNotional,
            Self::PerLot { .. } => FutureCommissionMode::PerLot,
        }
    }

    pub const fn legs(self) -> (Decimal, Decimal, Decimal) {
        match self {
            Self::ByNotional {
                open,
                close_yesterday,
                close_today,
            }
            | Self::PerLot {
                open,
                close_yesterday,
                close_today,
            } => (open, close_yesterday, close_today),
        }
    }

    /// Computes opening commission rounded half-up to `PRICE_SCALE`.
    pub fn open_commission(self, notional: Decimal, qty: i64) -> Result<Decimal, CoreError> {
        let raw = match self {
            Self::ByNotional { open, .. } => notional
                .checked_mul(open)
                .ok_or(CoreError::DecimalOverflow)?,
            Self::PerLot { open, .. } => Decimal::from(qty)
                .checked_mul(open)
                .ok_or(CoreError::DecimalOverflow)?,
        };
        round_half_up(raw, PRICE_SCALE)
    }

    /// Computes closing commission across yesterday and today legs, rounding each leg half-up to
    /// `PRICE_SCALE` before summing (bit-exact with legacy equity index future settlement).
    pub fn close_commission(
        self,
        price: Decimal,
        multiplier: i32,
        k_y: i64,
        k_t: i64,
    ) -> Result<Decimal, CoreError> {
        let (raw_y, raw_t) = match self {
            Self::ByNotional {
                close_yesterday,
                close_today,
                ..
            } => {
                let mult = Decimal::from(multiplier);
                let notional_y = price
                    .checked_mul(Decimal::from(k_y))
                    .and_then(|v| v.checked_mul(mult))
                    .ok_or(CoreError::DecimalOverflow)?;
                let notional_t = price
                    .checked_mul(Decimal::from(k_t))
                    .and_then(|v| v.checked_mul(mult))
                    .ok_or(CoreError::DecimalOverflow)?;
                (
                    notional_y
                        .checked_mul(close_yesterday)
                        .ok_or(CoreError::DecimalOverflow)?,
                    notional_t
                        .checked_mul(close_today)
                        .ok_or(CoreError::DecimalOverflow)?,
                )
            }
            Self::PerLot {
                close_yesterday,
                close_today,
                ..
            } => (
                Decimal::from(k_y)
                    .checked_mul(close_yesterday)
                    .ok_or(CoreError::DecimalOverflow)?,
                Decimal::from(k_t)
                    .checked_mul(close_today)
                    .ok_or(CoreError::DecimalOverflow)?,
            ),
        };
        let mut comm_y = round_half_up(raw_y, PRICE_SCALE)?;
        comm_y.rescale(PRICE_SCALE);
        let mut comm_t = round_half_up(raw_t, PRICE_SCALE)?;
        comm_t.rescale(PRICE_SCALE);
        comm_y.checked_add(comm_t).ok_or(CoreError::DecimalOverflow)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FutureProductRuleOverride {
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_decimal")]
    pub margin_rate: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_decimal")]
    pub maintenance_margin_rate: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commission_mode: Option<FutureCommissionMode>,
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_decimal")]
    pub open_commission: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_decimal")]
    pub close_yesterday_commission: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none", with = "optional_decimal")]
    pub close_today_commission: Option<Decimal>,
}

impl FutureProductRuleOverride {
    pub const fn is_empty(&self) -> bool {
        self.margin_rate.is_none()
            && self.maintenance_margin_rate.is_none()
            && self.commission_mode.is_none()
            && self.open_commission.is_none()
            && self.close_yesterday_commission.is_none()
            && self.close_today_commission.is_none()
    }
}

/// Legacy scalar defaults applied exclusively to equity index futures (`IF/IH/IC/IM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EquityIndexFutureDefaults {
    pub margin_rate: Decimal,
    pub maintenance_margin_rate: Decimal,
    pub open_commission_rate: Decimal,
    pub close_yesterday_commission_rate: Decimal,
    pub close_today_commission_rate: Decimal,
}

impl Default for EquityIndexFutureDefaults {
    fn default() -> Self {
        Self {
            margin_rate: DEFAULT_EQUITY_INDEX_FUTURE_MARGIN_RATE,
            maintenance_margin_rate: DEFAULT_EQUITY_INDEX_FUTURE_MAINTENANCE_MARGIN_RATE,
            open_commission_rate: DEFAULT_EQUITY_INDEX_FUTURE_OPEN_COMMISSION_RATE,
            close_yesterday_commission_rate:
                DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_YESTERDAY_COMMISSION_RATE,
            close_today_commission_rate: DEFAULT_EQUITY_INDEX_FUTURE_CLOSE_TODAY_COMMISSION_RATE,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EffectiveFutureRule {
    pub margin_rate: Decimal,
    pub maintenance_margin_rate: Decimal,
    pub commission: FutureCommissionModel,
}

fn validate_unit_ratio(name: &str, value: Decimal) -> Result<(), String> {
    if !(Decimal::ZERO..=Decimal::ONE).contains(&value) {
        return Err(format!("{name} must be between 0 and 1"));
    }
    Ok(())
}

fn validate_per_lot_fee(name: &str, value: Decimal) -> Result<(), String> {
    if value < Decimal::ZERO || to_scaled_i64(value, PRICE_SCALE).is_err() {
        return Err(format!("{name} must be nonnegative and representable"));
    }
    Ok(())
}

/// Resolves and validates the effective margin and commission rule for a single CFFEX product.
pub fn resolve_future_product_rule(
    product: FutureProduct,
    equity_defaults: EquityIndexFutureDefaults,
    override_rule: Option<&FutureProductRuleOverride>,
) -> Result<EffectiveFutureRule, String> {
    let (default_init, default_maint, default_commission) = if product.is_equity_index() {
        (
            equity_defaults.margin_rate,
            equity_defaults.maintenance_margin_rate,
            FutureCommissionModel::ByNotional {
                open: equity_defaults.open_commission_rate,
                close_yesterday: equity_defaults.close_yesterday_commission_rate,
                close_today: equity_defaults.close_today_commission_rate,
            },
        )
    } else {
        (
            product.default_initial_margin_rate(),
            product.default_maintenance_margin_rate(),
            FutureCommissionModel::PerLot {
                open: DEFAULT_TREASURY_FUTURE_OPEN_FEE_PER_LOT,
                close_yesterday: DEFAULT_TREASURY_FUTURE_CLOSE_YESTERDAY_FEE_PER_LOT,
                close_today: DEFAULT_TREASURY_FUTURE_CLOSE_TODAY_FEE_PER_LOT,
            },
        )
    };

    let (margin_rate, maintenance_margin_rate, commission) = if let Some(ov) = override_rule {
        let margin_rate = ov.margin_rate.unwrap_or(default_init);
        let maintenance_margin_rate = ov.maintenance_margin_rate.unwrap_or(default_maint);
        let default_mode = default_commission.mode();
        let mode = ov.commission_mode.unwrap_or(default_mode);
        let (open, close_yesterday, close_today) = if mode != default_mode {
            match (
                ov.open_commission,
                ov.close_yesterday_commission,
                ov.close_today_commission,
            ) {
                (Some(o), Some(cy), Some(ct)) => (o, cy, ct),
                _ => {
                    return Err(format!(
                        "future_product_overrides.{product}: switching commission_mode from {default_mode} to {mode} requires open_commission, close_yesterday_commission, and close_today_commission"
                    ));
                }
            }
        } else {
            let (def_o, def_cy, def_ct) = default_commission.legs();
            (
                ov.open_commission.unwrap_or(def_o),
                ov.close_yesterday_commission.unwrap_or(def_cy),
                ov.close_today_commission.unwrap_or(def_ct),
            )
        };
        let commission = match mode {
            FutureCommissionMode::ByNotional => FutureCommissionModel::ByNotional {
                open,
                close_yesterday,
                close_today,
            },
            FutureCommissionMode::PerLot => FutureCommissionModel::PerLot {
                open,
                close_yesterday,
                close_today,
            },
        };
        (margin_rate, maintenance_margin_rate, commission)
    } else {
        (default_init, default_maint, default_commission)
    };

    let prefix = if override_rule.is_some() {
        format!("future_product_overrides.{product}.")
    } else {
        String::new()
    };
    validate_unit_ratio(&format!("{prefix}margin_rate"), margin_rate)?;
    validate_unit_ratio(
        &format!("{prefix}maintenance_margin_rate"),
        maintenance_margin_rate,
    )?;
    if maintenance_margin_rate <= Decimal::ZERO
        || maintenance_margin_rate > margin_rate
        || margin_rate > Decimal::ONE
    {
        return Err(if override_rule.is_some() {
            format!(
                "future_product_overrides.{product}: must satisfy 0 < maintenance_margin_rate <= margin_rate <= 1"
            )
        } else {
            "must satisfy 0 < future_maintenance_margin_rate <= future_margin_rate <= 1".into()
        });
    }
    match commission {
        FutureCommissionModel::ByNotional {
            open,
            close_yesterday,
            close_today,
        } => {
            validate_unit_ratio(&format!("{prefix}open_commission"), open)?;
            validate_unit_ratio(
                &format!("{prefix}close_yesterday_commission"),
                close_yesterday,
            )?;
            validate_unit_ratio(&format!("{prefix}close_today_commission"), close_today)?;
        }
        FutureCommissionModel::PerLot {
            open,
            close_yesterday,
            close_today,
        } => {
            validate_per_lot_fee(&format!("{prefix}open_commission"), open)?;
            validate_per_lot_fee(
                &format!("{prefix}close_yesterday_commission"),
                close_yesterday,
            )?;
            validate_per_lot_fee(&format!("{prefix}close_today_commission"), close_today)?;
        }
    }

    Ok(EffectiveFutureRule {
        margin_rate,
        maintenance_margin_rate,
        commission,
    })
}

/// Validates legacy equity index scalar defaults and all 8 CFFEX products with optional overrides.
pub fn validate_all_future_product_rules(
    equity_defaults: EquityIndexFutureDefaults,
    overrides: &BTreeMap<FutureProduct, FutureProductRuleOverride>,
) -> Result<(), String> {
    validate_unit_ratio("future_margin_rate", equity_defaults.margin_rate)?;
    validate_unit_ratio(
        "future_maintenance_margin_rate",
        equity_defaults.maintenance_margin_rate,
    )?;
    validate_unit_ratio(
        "future_open_commission_rate",
        equity_defaults.open_commission_rate,
    )?;
    validate_unit_ratio(
        "future_close_yesterday_commission_rate",
        equity_defaults.close_yesterday_commission_rate,
    )?;
    validate_unit_ratio(
        "future_close_today_commission_rate",
        equity_defaults.close_today_commission_rate,
    )?;
    if equity_defaults.maintenance_margin_rate <= Decimal::ZERO
        || equity_defaults.maintenance_margin_rate > equity_defaults.margin_rate
        || equity_defaults.margin_rate > Decimal::ONE
    {
        return Err(
            "must satisfy 0 < future_maintenance_margin_rate <= future_margin_rate <= 1".into(),
        );
    }
    for product in FutureProduct::ALL {
        let _ = resolve_future_product_rule(product, equity_defaults, overrides.get(&product))?;
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyFactorSlot {
    pub slot: String,
    pub description: String,
    pub required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StrategyParamSpec {
    pub key: String,
    pub default_value: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub choices: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompilerDiagnostic {
    pub level: String,
    pub message: String,
    pub line: Option<usize>,
    pub column: Option<usize>,
    pub rendered: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct WorkerTargetAbi {
    pub os: String,
    pub arch: String,
    pub strategy_abi_key: String,
}

impl WorkerTargetAbi {
    pub fn current() -> Self {
        Self::for_target(std::env::consts::OS, std::env::consts::ARCH)
    }

    pub fn for_target(os: &str, arch: &str) -> Self {
        Self {
            os: os.to_owned(),
            arch: arch.to_owned(),
            strategy_abi_key: format!("abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-{os}-{arch}"),
        }
    }

    pub fn is_host(&self) -> bool {
        *self == Self::current()
    }

    pub fn dll_extension(&self) -> Result<&'static str, String> {
        match self.os.as_str() {
            "linux" | "freebsd" | "netbsd" | "openbsd" => Ok("so"),
            "macos" => Ok("dylib"),
            "windows" => Ok("dll"),
            other => Err(format!(
                "unsupported target OS for strategy plugin: {other}"
            )),
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        let valid_ident = |s: &str| {
            !s.is_empty()
                && s.len() <= 32
                && s.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        };
        if !valid_ident(&self.os) || !valid_ident(&self.arch) {
            return Err(format!(
                "invalid worker target ABI '{}/{}'",
                self.os, self.arch
            ));
        }
        let _ = self.dll_extension()?;
        let expected = format!(
            "abi-v{ABI_VERSION}-{LAYOUT_HASH:016x}-{}-{}",
            self.os, self.arch
        );
        if self.strategy_abi_key != expected {
            return Err(format!(
                "worker target ABI key mismatch: expected '{expected}', found '{}'",
                self.strategy_abi_key
            ));
        }
        Ok(())
    }
}

impl Default for WorkerTargetAbi {
    fn default() -> Self {
        Self::current()
    }
}

impl fmt::Display for WorkerTargetAbi {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{} ({})", self.os, self.arch, self.strategy_abi_key)
    }
}

fn default_liquidity_role() -> String {
    "taker".to_string()
}

fn default_market_cn_a() -> String {
    "cn_a".to_string()
}

fn default_bar_interval_1d() -> String {
    "1d".to_string()
}

fn default_quote_cny() -> String {
    "CNY".to_string()
}

fn default_one() -> Decimal {
    Decimal::ONE
}

pub mod decimal_or_i64 {
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Int(i64),
        Str(String),
    }

    pub fn serialize<S: Serializer>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
        match Repr::deserialize(deserializer)? {
            Repr::Int(v) => Ok(Decimal::from(v)),
            Repr::Str(s) => s.parse().map_err(D::Error::custom),
        }
    }
}

pub mod exact_decimal {
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(value: &Decimal, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Decimal, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(D::Error::custom)
    }
}

pub mod optional_decimal {
    use rust_decimal::Decimal;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub fn serialize<S: Serializer>(
        value: &Option<Decimal>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value
            .as_ref()
            .map(ToString::to_string)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Decimal>, D::Error> {
        Option::<String>::deserialize(deserializer)?
            .map(|value| value.parse().map_err(D::Error::custom))
            .transpose()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTradeInput {
    pub order_id: u64,
    pub trade_date: TradeDate,
    pub security_id: String,
    pub side: String,
    #[serde(with = "decimal_or_i64")]
    pub qty: Decimal,
    pub price: Decimal,
    pub amount: Decimal,
    pub commission: Decimal,
    pub stamp_duty: Decimal,
    pub transfer_fee: Decimal,
    pub slippage_cost: Decimal,
    #[serde(default = "default_liquidity_role")]
    pub liquidity_role: String,
    #[serde(default, with = "optional_decimal")]
    pub realized_pnl: Option<Decimal>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CacheLookupStatus {
    #[default]
    Miss,
    Hit,
    SingleFlightShared,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FactorSignalTiming {
    pub slots: Vec<String>,
    pub kind: String,
    pub duration_ms: u64,
    pub cache_status: CacheLookupStatus,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BacktestTiming {
    pub worker_total_ms: u64,
    pub factor_signal_ms: u64,
    pub market_load_ms: u64,
    pub engine_exec_ms: u64,
    pub mounted_factor_count: usize,
    pub factor_cache_hits: usize,
    pub factor_single_flight_waits: usize,
    pub market_cache_status: CacheLookupStatus,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_details: Vec<FactorSignalTiming>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct IndexExposure {
    pub pairs: usize,
    pub correlation: Option<f64>,
    pub beta: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct HoldingsAttribution {
    pub invested_days: usize,
    pub cap_coverage: Option<f64>,
    pub mean_circ_cap_yi: Option<Decimal>,
    pub median_circ_cap_yi: Option<Decimal>,
    /// Daily weights for [0,50), [50,200), [200,500) and [500,+inf) in 100M yuan.
    pub cap_weights: Option<[f64; 4]>,
    pub sector_coverage: Option<f64>,
    pub mean_top3_sector_weight: Option<f64>,
    pub peak_sector_weight: Option<f64>,
    pub mean_sector_count: Option<f64>,
    #[serde(default)]
    pub ownership_coverage: Option<f64>,
    #[serde(default)]
    pub ownership_weights: Option<BTreeMap<String, f64>>,
    pub amount_coverage: Option<f64>,
    pub mean_amount_20d_wan: Option<Decimal>,
    pub p10_amount_20d_wan: Option<Decimal>,
    pub capacity_wan: Option<Decimal>,
    pub capacity_limit_date: Option<String>,
    pub capacity_limit_symbol: Option<String>,
    pub capacity_unavailable: Option<String>,
    pub index_exposures: BTreeMap<String, IndexExposure>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BacktestRunInput {
    #[serde(default = "default_market_cn_a")]
    pub market: String,
    #[serde(default = "default_bar_interval_1d")]
    pub bar_interval: String,
    #[serde(default = "default_quote_cny")]
    pub quote_currency: String,
    #[serde(default = "default_one", with = "exact_decimal")]
    pub max_leverage: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub total_funding_pnl: Decimal,
    #[serde(default)]
    pub liquidation_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdings_attribution: Option<HoldingsAttribution>,
    pub strategy_name: String,
    pub strategy_version: String,
    pub strategy_description: String,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub data_latest_date: TradeDate,
    pub benchmark: Option<String>,
    pub initial_cash: Decimal,
    pub config_json: serde_json::Value,
    pub params: BTreeMap<String, String>,
    pub metrics: BacktestMetrics,
    pub equity_curve: Vec<DailyEquityRow>,
    pub trades: Vec<StoredTradeInput>,
    #[serde(default)]
    pub timing: Option<BacktestTiming>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DailyEquityRow {
    pub trade_date: TradeDate,
    #[serde(with = "exact_decimal")]
    pub cash: Decimal,
    #[serde(with = "exact_decimal")]
    pub market_value: Decimal,
    #[serde(with = "exact_decimal")]
    pub total_equity: Decimal,
    pub daily_return: Option<f64>,
    #[serde(with = "optional_decimal")]
    pub benchmark_close: Option<Decimal>,
    pub benchmark_nav: Option<f64>,
    pub drawdown: f64,
    pub position_count: usize,
    #[serde(with = "exact_decimal")]
    pub turnover_amount: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub unrealized_pnl: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub margin_used: Decimal,
    #[serde(default, with = "exact_decimal")]
    pub cumulative_funding: Decimal,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectStats {
    pub not_listed_or_delisted: usize,
    pub suspended: usize,
    pub invalid_lot_size: usize,
    pub insufficient_sellable_qty: usize,
    pub insufficient_cash: usize,
    pub limit_up_blocked: usize,
    pub limit_down_blocked: usize,
    pub price_out_of_limit: usize,
    pub zero_volume: usize,
    pub invalid_phase: usize,
    #[serde(default)]
    pub currency_mismatch: usize,
    #[serde(default)]
    pub reduce_only_rejected: usize,
    #[serde(default)]
    pub post_only_rejected: usize,
    #[serde(default)]
    pub insufficient_margin: usize,
    #[serde(default)]
    pub subportfolio_mismatch: usize,
    pub total_rejected: usize,
    pub partial_fill_count: usize,
}

macro_rules! metrics_types {
    ($($(#[$attr:meta])* $field:ident: $ty:ty),+ $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct BacktestMetrics {
            $($(#[$attr])* pub $field: $ty,)+
            #[serde(default, skip_serializing_if = "Vec::is_empty")]
            pub notices: Vec<String>,
            pub yearly: Vec<YearlyMetrics>,
        }

        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        pub struct YearlyMetrics {
            pub year: i32,
            $($(#[$attr])* pub $field: $ty,)+
        }

        impl YearlyMetrics {
            pub fn with_years(self, yearly: Vec<Self>) -> BacktestMetrics {
                BacktestMetrics { $($field: self.$field,)+ notices: Vec::new(), yearly }
            }
        }
    };
}

metrics_types! {
    trading_days: usize,
    start_date: TradeDate,
    end_date: TradeDate,
    #[serde(with = "exact_decimal")]
    initial_cash: Decimal,
    #[serde(with = "exact_decimal")]
    final_equity: Decimal,
    total_return: Option<f64>,
    #[serde(alias = "annualized_return")]
    cagr: Option<f64>,
    benchmark_total_return: Option<f64>,
    benchmark_annualized_return: Option<f64>,
    excess_return: Option<f64>,
    annualized_excess_return: Option<f64>,
    #[serde(alias = "annualized_volatility")]
    volatility: Option<f64>,
    #[serde(alias = "sharpe_ratio")]
    sharpe: Option<f64>,
    #[serde(alias = "sortino_ratio")]
    sortino: Option<f64>,
    max_drawdown: f64,
    max_drawdown_peak_date: Option<TradeDate>,
    max_drawdown_trough_date: Option<TradeDate>,
    max_drawdown_recovery_date: Option<TradeDate>,
    max_drawdown_days: usize,
    #[serde(alias = "calmar_ratio")]
    calmar: Option<f64>,
    information_ratio: Option<f64>,
    daily_win_rate: Option<f64>,
    total_fills: usize,
    closed_trades: usize,
    trade_win_rate: Option<f64>,
    profit_loss_ratio: Option<f64>,
    avg_daily_turnover: Option<f64>,
    #[serde(alias = "annualized_turnover")]
    turnover: Option<f64>,
    #[serde(alias = "avg_utilization")]
    utilization: Option<f64>,
    min_utilization: Option<f64>,
    utilization_error: Option<String>,
    #[serde(default)]
    capacity_wan: Option<f64>,
    #[serde(alias = "total_cost_ratio")]
    cost_ratio: Option<f64>,
    trades_per_year: Option<f64>,
    #[serde(with = "exact_decimal")]
    total_commission: Decimal,
    #[serde(with = "exact_decimal")]
    total_stamp_duty: Decimal,
    #[serde(default, with = "exact_decimal")]
    total_dividend_tax: Decimal,
    #[serde(with = "exact_decimal")]
    total_transfer_fee: Decimal,
    #[serde(with = "exact_decimal")]
    total_slippage_cost: Decimal,
    reject_stats: RejectStats,
}

pub fn write_equity_csv<W: Write>(equity: &[DailyEquityRow], out: &mut W) -> io::Result<()> {
    write_csv_rows(
        out,
        "trade_date,cash,market_value,total_equity,daily_return,benchmark_close,benchmark_nav,drawdown,position_count,turnover_amount",
        equity.iter().map(|row| {
            [
                row.trade_date.to_string(),
                fixed(row.cash),
                fixed(row.market_value),
                fixed(row.total_equity),
                display(row.daily_return, ""),
                row.benchmark_close.map_or_else(String::new, fixed),
                display(row.benchmark_nav, ""),
                row.drawdown.to_string(),
                row.position_count.to_string(),
                fixed(row.turnover_amount),
            ]
        }),
    )
}

pub fn write_csv_rows<W: Write, const N: usize>(
    out: &mut W,
    header: &str,
    rows: impl IntoIterator<Item = [String; N]>,
) -> io::Result<()> {
    writeln!(out, "{header}")?;
    for row in rows {
        for (index, field) in row.iter().enumerate() {
            if index > 0 {
                out.write_all(b",")?;
            }
            if field.contains([',', '"', '\n', '\r']) {
                write!(out, "\"{}\"", field.replace('"', "\"\""))?;
            } else {
                out.write_all(field.as_bytes())?;
            }
        }
        writeln!(out)?;
    }
    out.flush()
}

fn display(value: Option<impl ToString>, missing: &str) -> String {
    value.map_or_else(|| missing.to_owned(), |value| value.to_string())
}

fn fixed(value: Decimal) -> String {
    format!("{value:.4}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_target_abi_validate_and_display() {
        let abi = WorkerTargetAbi::current();
        assert!(abi.is_host());
        abi.validate().unwrap();
        assert_eq!(WorkerTargetAbi::default(), abi);
        assert!(abi.to_string().contains(&abi.strategy_abi_key));

        let linux = WorkerTargetAbi::for_target("linux", "x86_64");
        assert_eq!(linux.dll_extension().unwrap(), "so");
        assert_eq!(
            WorkerTargetAbi::for_target("macos", "aarch64")
                .dll_extension()
                .unwrap(),
            "dylib"
        );
        assert_eq!(
            WorkerTargetAbi::for_target("windows", "x86_64")
                .dll_extension()
                .unwrap(),
            "dll"
        );
        assert!(
            WorkerTargetAbi::for_target("plan9", "x86_64")
                .validate()
                .is_err()
        );
        assert!(
            WorkerTargetAbi::for_target("BAD OS", "x86_64")
                .validate()
                .is_err()
        );
        let mut bad_key = linux;
        bad_key.strategy_abi_key = "wrong".into();
        assert!(bad_key.validate().is_err());
    }

    #[test]
    fn exact_and_optional_decimal_reject_json_floats() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Sample {
            #[serde(with = "exact_decimal")]
            req: Decimal,
            #[serde(with = "optional_decimal")]
            opt: Option<Decimal>,
            #[serde(with = "decimal_or_i64")]
            qty: Decimal,
        }

        let s = Sample {
            req: "123.4500".parse().unwrap(),
            opt: Some("0.5".parse().unwrap()),
            qty: Decimal::from(100),
        };
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(json, r#"{"req":"123.4500","opt":"0.5","qty":"100"}"#);
        assert_eq!(serde_json::from_str::<Sample>(&json).unwrap(), s);
        assert_eq!(
            serde_json::from_str::<Sample>(r#"{"req":"1","opt":null,"qty":50}"#)
                .unwrap()
                .qty,
            Decimal::from(50)
        );
        assert!(serde_json::from_str::<Sample>(r#"{"req":1.23,"opt":null,"qty":"1"}"#).is_err());
        assert!(serde_json::from_str::<Sample>(r#"{"req":"1","opt":0.5,"qty":"1"}"#).is_err());
    }

    #[test]
    fn write_equity_csv_and_quoting() {
        let row = DailyEquityRow {
            trade_date: "2025-01-02".parse().unwrap(),
            cash: Decimal::from(1000),
            market_value: Decimal::from(500),
            total_equity: Decimal::from(1500),
            daily_return: Some(0.01),
            benchmark_close: Some("3900.25".parse().unwrap()),
            benchmark_nav: None,
            drawdown: -0.02,
            position_count: 3,
            turnover_amount: Decimal::from(200),
            unrealized_pnl: Decimal::ZERO,
            margin_used: Decimal::ZERO,
            cumulative_funding: Decimal::ZERO,
        };
        let mut buf = Vec::new();
        write_equity_csv(&[row], &mut buf).unwrap();
        let text = String::from_utf8(buf).unwrap();
        assert!(text.starts_with("trade_date,cash,market_value,total_equity,daily_return,"));
        assert!(
            text.contains(
                "2025-01-02,1000.0000,500.0000,1500.0000,0.01,3900.2500,,-0.02,3,200.0000"
            )
        );

        let mut quoted = Vec::new();
        write_csv_rows(
            &mut quoted,
            "a,b",
            [[
                String::from("plain"),
                String::from("has,comma and \"quote\""),
            ]],
        )
        .unwrap();
        assert_eq!(
            String::from_utf8(quoted).unwrap(),
            "a,b\nplain,\"has,comma and \"\"quote\"\"\"\n"
        );
    }

    #[test]
    fn backtest_run_input_defaults_and_roundtrip() {
        let date: TradeDate = "2025-01-02".parse().unwrap();
        let yearly = YearlyMetrics {
            year: 2025,
            trading_days: 1,
            start_date: date,
            end_date: date,
            initial_cash: Decimal::from(100000),
            final_equity: Decimal::from(101000),
            total_return: Some(0.01),
            cagr: Some(0.01),
            benchmark_total_return: None,
            benchmark_annualized_return: None,
            excess_return: None,
            annualized_excess_return: None,
            volatility: None,
            sharpe: None,
            sortino: None,
            max_drawdown: 0.0,
            max_drawdown_peak_date: Some(date),
            max_drawdown_trough_date: None,
            max_drawdown_recovery_date: None,
            max_drawdown_days: 0,
            calmar: None,
            information_ratio: None,
            daily_win_rate: None,
            total_fills: 1,
            closed_trades: 0,
            trade_win_rate: None,
            profit_loss_ratio: None,
            avg_daily_turnover: None,
            turnover: None,
            utilization: None,
            min_utilization: None,
            utilization_error: None,
            capacity_wan: None,
            cost_ratio: None,
            trades_per_year: None,
            total_commission: Decimal::ZERO,
            total_stamp_duty: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            reject_stats: RejectStats::default(),
        };
        let input = BacktestRunInput {
            market: default_market_cn_a(),
            bar_interval: default_bar_interval_1d(),
            quote_currency: default_quote_cny(),
            max_leverage: default_one(),
            total_funding_pnl: Decimal::ZERO,
            liquidation_count: 0,
            holdings_attribution: None,
            strategy_name: "demo".into(),
            strategy_version: "1".into(),
            strategy_description: "desc".into(),
            start_date: date,
            end_date: date,
            data_latest_date: date,
            benchmark: None,
            initial_cash: Decimal::from(100000),
            config_json: serde_json::json!({}),
            params: BTreeMap::new(),
            metrics: yearly.clone().with_years(vec![yearly]),
            equity_curve: Vec::new(),
            trades: vec![StoredTradeInput {
                order_id: 1,
                trade_date: date,
                security_id: "000001.SZ".into(),
                side: "buy".into(),
                qty: Decimal::from(100),
                price: Decimal::TEN,
                amount: Decimal::from(1000),
                commission: Decimal::ZERO,
                stamp_duty: Decimal::ZERO,
                transfer_fee: Decimal::ZERO,
                slippage_cost: Decimal::ZERO,
                liquidity_role: default_liquidity_role(),
                realized_pnl: None,
            }],
            timing: Some(BacktestTiming::default()),
        };
        let json = serde_json::to_string(&input).unwrap();
        let decoded: BacktestRunInput = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, input);
    }

    #[test]
    fn subportfolio_alias_and_future_product_rules() {
        assert_eq!(
            SubPortfolioKind::CFFEX_FUTURES,
            SubPortfolioKind::IndexFutures
        );
        assert!(SubPortfolioKind::IndexFutures.is_futures());
        assert!(!SubPortfolioKind::Stock.is_futures());
        assert_eq!(
            serde_json::from_str::<SubPortfolioKind>("\"cffex_futures\"").unwrap(),
            SubPortfolioKind::IndexFutures
        );
        assert_eq!(
            serde_json::to_string(&SubPortfolioKind::IndexFutures).unwrap(),
            "\"index_futures\""
        );
        assert_eq!(
            "by_notional".parse::<FutureCommissionMode>().unwrap(),
            FutureCommissionMode::ByNotional
        );
        assert_eq!(
            "per_lot".parse::<FutureCommissionMode>().unwrap(),
            FutureCommissionMode::PerLot
        );
        assert_eq!(FutureCommissionMode::PerLot.to_string(), "per_lot");
        assert!("flat".parse::<FutureCommissionMode>().is_err());

        let defaults = EquityIndexFutureDefaults::default();
        assert!(validate_all_future_product_rules(defaults, &BTreeMap::new()).is_ok());

        for p in FutureProduct::ALL {
            let rule = resolve_future_product_rule(p, defaults, None).unwrap();
            if p.is_equity_index() {
                assert_eq!(rule.margin_rate, "0.12".parse::<Decimal>().unwrap());
                assert_eq!(
                    rule.maintenance_margin_rate,
                    "0.08".parse::<Decimal>().unwrap()
                );
                assert_eq!(rule.commission.mode(), FutureCommissionMode::ByNotional);
                // 3510 * 300 = 1,053,000 -> open/cy = 24.2190, ct = 242.1900
                assert_eq!(
                    rule.commission
                        .open_commission("1053000".parse().unwrap(), 1)
                        .unwrap(),
                    "24.2190".parse::<Decimal>().unwrap()
                );
                assert_eq!(
                    rule.commission
                        .close_commission("3510".parse().unwrap(), 300, 1, 1)
                        .unwrap(),
                    "266.4090".parse::<Decimal>().unwrap()
                );
            } else {
                assert_eq!(rule.margin_rate, p.default_initial_margin_rate());
                assert_eq!(
                    rule.maintenance_margin_rate,
                    p.default_maintenance_margin_rate()
                );
                assert_eq!(rule.commission.mode(), FutureCommissionMode::PerLot);
                assert_eq!(
                    rule.commission
                        .open_commission("1040000".parse().unwrap(), 2)
                        .unwrap(),
                    Decimal::from(6)
                );
                assert_eq!(
                    rule.commission
                        .close_commission("104".parse().unwrap(), 10_000, 2, 3)
                        .unwrap(),
                    Decimal::from(6)
                );
            }
        }

        // Cross-mode override without all 3 legs must fail.
        let missing_legs = FutureProductRuleOverride {
            commission_mode: Some(FutureCommissionMode::ByNotional),
            open_commission: Some("0.00001".parse().unwrap()),
            ..FutureProductRuleOverride::default()
        };
        assert!(
            resolve_future_product_rule(FutureProduct::T, defaults, Some(&missing_legs)).is_err()
        );

        // Cross-mode override with all 3 legs succeeds.
        let full_cross = FutureProductRuleOverride {
            margin_rate: Some("0.04".parse().unwrap()),
            maintenance_margin_rate: Some("0.025".parse().unwrap()),
            commission_mode: Some(FutureCommissionMode::ByNotional),
            open_commission: Some("0.00001".parse().unwrap()),
            close_yesterday_commission: Some("0.00001".parse().unwrap()),
            close_today_commission: Some(Decimal::ZERO),
        };
        assert!(!full_cross.is_empty());
        assert!(FutureProductRuleOverride::default().is_empty());
        let resolved =
            resolve_future_product_rule(FutureProduct::T, defaults, Some(&full_cross)).unwrap();
        assert_eq!(resolved.commission.mode(), FutureCommissionMode::ByNotional);
        assert_eq!(resolved.margin_rate, "0.04".parse::<Decimal>().unwrap());

        // Negative per-lot fee and maint > init rejected.
        let bad_fee = FutureProductRuleOverride {
            open_commission: Some("-1".parse().unwrap()),
            ..FutureProductRuleOverride::default()
        };
        assert!(resolve_future_product_rule(FutureProduct::Ts, defaults, Some(&bad_fee)).is_err());
        let bad_maint = FutureProductRuleOverride {
            margin_rate: Some("0.02".parse().unwrap()),
            maintenance_margin_rate: Some("0.03".parse().unwrap()),
            ..FutureProductRuleOverride::default()
        };
        assert!(
            resolve_future_product_rule(FutureProduct::Tf, defaults, Some(&bad_maint)).is_err()
        );

        // Legacy scalar invalid order rejected.
        let bad_eq = EquityIndexFutureDefaults {
            margin_rate: "0.05".parse().unwrap(),
            maintenance_margin_rate: "0.08".parse().unwrap(),
            ..defaults
        };
        assert!(validate_all_future_product_rules(bad_eq, &BTreeMap::new()).is_err());

        // Unknown field denied.
        assert!(
            serde_json::from_str::<FutureProductRuleOverride>(r#"{"unknown_field":"1"}"#).is_err()
        );
    }
}
