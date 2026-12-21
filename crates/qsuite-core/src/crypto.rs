use std::fmt;
use std::str::FromStr;

use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};

use crate::{CoreError, Decimal, TradeDate, to_scaled_i64};

/// Price and quote amount scale for crypto Parquet columns (`DECIMAL(18, 4)`).
pub const CRYPTO_PRICE_SCALE: u32 = 4;
/// Base quantity and open interest scale for crypto Parquet columns (`DECIMAL(18, 8)`).
pub const CRYPTO_QTY_SCALE: u32 = 8;
/// Funding rate, margin rate, and ratio scale for crypto Parquet columns (`DECIMAL(18, 8)`).
pub const CRYPTO_RATE_SCALE: u32 = 8;
/// Maximum byte length of a canonical [`CryptoInstrumentId`].
pub const CRYPTO_INSTRUMENT_MAX_LEN: usize = 24;
/// China A-share daily bar open offset from UTC midnight (`09:30+08:00` = `01:30Z`).
pub const CN_A_OPEN_OFFSET_MS: i64 = 90 * 60 * 1_000;
/// China A-share daily bar close offset from UTC midnight (`15:00+08:00` = `07:00Z`).
pub const CN_A_CLOSE_OFFSET_MS: i64 = 7 * 3_600 * 1_000;
/// UTC+8 timezone offset in milliseconds.
pub const UTC_PLUS_8_MS: i64 = 8 * 3_600 * 1_000;
/// Milliseconds in one UTC calendar day.
pub const DAY_MS: i64 = 86_400_000;
/// Milliseconds in one minute.
pub const MINUTE_MS: i64 = 60_000;
/// Maximum allowed absolute funding rate (`5%` = `0.05`).
pub const MAX_ABS_FUNDING_RATE_BPS_SCALED: i64 = 5_000_000; // 0.05 at scale 8

macro_rules! crypto_enum {
    ($doc:literal, $name:ident, { $($variant:ident => $lit:expr),+ $(,)? }) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($variant,)+ }

        impl $name {
            /// Returns the canonical string literal used in Parquet, SQLite, and JSON.
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $lit,)+ }
            }

            /// Returns the Parquet dictionary string literal for this variant.
            pub const fn as_parquet_str(self) -> &'static str {
                self.as_str()
            }

            /// Parses a canonical string literal into `Self`.
            pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
                match s {
                    $($lit => Ok(Self::$variant),)+
                    _ => Err(CoreError::InvalidEnumValue {
                        kind: stringify!($name),
                        value: s.to_owned(),
                    }),
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = CoreError;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::from_parquet_str(s)
            }
        }
    };
}

/// Top-level market domain separating China A-share equities from cryptocurrency markets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MarketDomain {
    CnA,
    Crypto,
}

impl MarketDomain {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CnA => "cn_a",
            Self::Crypto => "crypto",
        }
    }

    pub const fn as_parquet_str(self) -> &'static str {
        self.as_str()
    }

    pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "cn_a" | "cn-a" => Ok(Self::CnA),
            "crypto" => Ok(Self::Crypto),
            _ => Err(CoreError::InvalidEnumValue {
                kind: "MarketDomain",
                value: s.to_owned(),
            }),
        }
    }
}

impl fmt::Display for MarketDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MarketDomain {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_parquet_str(s)
    }
}

crypto_enum!("Supported cryptocurrency exchange.", CryptoExchange, {
    Binance => "BINANCE",
});

crypto_enum!("Cryptocurrency product kind.", CryptoProductKind, {
    Spot => "Spot",
    UsdtPerp => "UsdtPerp",
});

crypto_enum!("Trading status for a cryptocurrency bar.", CryptoTradeStatus, {
    Trading => "Trading",
    Halted => "Halted",
});

crypto_enum!("Supported bar aggregation intervals.", BarInterval, {
    M1 => "1m",
    M5 => "5m",
    M15 => "15m",
    H1 => "1h",
    H4 => "4h",
    D1 => "1d",
});

impl BarInterval {
    /// Materialized kline and mark/index intervals in ascending order.
    pub const KLINE_INTERVALS: [Self; 5] = [Self::M1, Self::M15, Self::H1, Self::H4, Self::D1];
    /// Materialized open interest metrics intervals in ascending order.
    pub const OI_INTERVALS: [Self; 5] = [Self::M5, Self::M15, Self::H1, Self::H4, Self::D1];
    /// Intervals selectable for crypto research studies.
    pub const STUDY_INTERVALS: [Self; 4] = [Self::M15, Self::H1, Self::H4, Self::D1];

    /// Interval duration in exact milliseconds.
    pub const fn millis(self) -> i64 {
        match self {
            Self::M1 => MINUTE_MS,
            Self::M5 => 5 * MINUTE_MS,
            Self::M15 => 15 * MINUTE_MS,
            Self::H1 => 60 * MINUTE_MS,
            Self::H4 => 240 * MINUTE_MS,
            Self::D1 => DAY_MS,
        }
    }

    /// Returns true if `ms` falls on an exact UTC boundary for this interval.
    pub const fn is_aligned(self, ms: i64) -> bool {
        ms.rem_euclid(self.millis()) == 0
    }

    /// Floors `ms` to the start of the enclosing UTC bar bucket.
    pub const fn align_floor(self, ms: i64) -> i64 {
        ms.div_euclid(self.millis()) * self.millis()
    }

    /// Ceils `ms` to the nearest UTC bar bucket boundary at or after `ms`.
    pub fn align_ceil(self, ms: i64) -> Result<i64, CoreError> {
        let step = self.millis();
        let rem = ms.rem_euclid(step);
        if rem == 0 {
            Ok(ms)
        } else {
            ms.checked_add(step - rem)
                .ok_or_else(|| CoreError::InvalidBarTime(format!("timestamp overflow: {ms}")))
        }
    }

    /// Returns the number of `1m` sub-bars contained in one bucket of this interval.
    pub const fn minutes(self) -> i64 {
        self.millis() / MINUTE_MS
    }

    /// Returns the number of bars per 365-day year for crypto annualization.
    pub const fn crypto_bars_per_year(self) -> u64 {
        (365 * DAY_MS / self.millis()) as u64
    }
}

/// Unified in-memory bar open timestamp in UTC milliseconds since Unix epoch.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BarTime(pub i64);

impl BarTime {
    pub const fn from_millis(ms: i64) -> Self {
        Self(ms)
    }

    pub const fn as_millis(self) -> i64 {
        self.0
    }

    /// Maps a China A-share `TradeDate` deterministically to `09:30:00+08:00` (`01:30:00Z`).
    pub const fn from_cn_a_trade_date(date: TradeDate) -> Self {
        Self((date.days_since_epoch() as i64) * DAY_MS + CN_A_OPEN_OFFSET_MS)
    }

    /// Converts an in-memory `BarTime` back to its China A-share calendar `TradeDate` (`UTC+8`).
    pub fn to_cn_a_trade_date(self) -> Result<TradeDate, CoreError> {
        let shifted = self
            .0
            .checked_add(UTC_PLUS_8_MS)
            .ok_or_else(|| CoreError::InvalidBarTime(format!("overflow converting {}", self.0)))?;
        let days = i32::try_from(shifted.div_euclid(DAY_MS))
            .map_err(|_| CoreError::InvalidBarTime(format!("date out of range: {}", self.0)))?;
        TradeDate::from_days_since_epoch(days)
    }

    /// Returns the bar close ready timestamp in UTC milliseconds.
    pub const fn close_ms(self, market: MarketDomain, interval: BarInterval) -> i64 {
        match (market, interval) {
            (MarketDomain::CnA, BarInterval::D1) => {
                self.0 - CN_A_OPEN_OFFSET_MS + CN_A_CLOSE_OFFSET_MS
            }
            _ => self.0 + interval.millis(),
        }
    }

    /// Extracts the UTC Gregorian year for year-partitioned Parquet storage.
    pub fn year_utc(self) -> Result<i32, CoreError> {
        Utc.timestamp_millis_opt(self.0)
            .single()
            .map(|dt| dt.year())
            .ok_or_else(|| CoreError::InvalidBarTime(format!("invalid UTC millis: {}", self.0)))
    }

    /// Formats the UTC timestamp as RFC 3339 seconds (`YYYY-MM-DDTHH:MM:SSZ`) or with millis if non-zero.
    pub fn format_utc_iso(self) -> String {
        let Some(dt) = Utc.timestamp_millis_opt(self.0).single() else {
            return format!("{}", self.0);
        };
        if self.0.rem_euclid(1_000) == 0 {
            dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
        } else {
            dt.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
        }
    }

    /// Parses either `YYYY-MM-DD` (interpreted as UTC `00:00:00Z`) or an RFC 3339 timestamp string.
    pub fn parse_utc_iso(s: &str) -> Result<Self, CoreError> {
        let trimmed = s.trim();
        if trimmed.len() == 10
            && let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d")
            && let Some(dt) = date.and_hms_opt(0, 0, 0)
        {
            return Ok(Self(dt.and_utc().timestamp_millis()));
        }
        DateTime::parse_from_rfc3339(trimmed)
            .map(|dt| Self(dt.timestamp_millis()))
            .map_err(|_| CoreError::InvalidBarTime(trimmed.to_owned()))
    }

    /// Formats this timestamp for user-facing reports (`YYYY-MM-DD` for A-share daily, ISO UTC otherwise).
    pub fn format_for_market(self, market: MarketDomain, interval: BarInterval) -> String {
        if market == MarketDomain::CnA
            && interval == BarInterval::D1
            && let Ok(date) = self.to_cn_a_trade_date()
        {
            return date.to_string();
        }
        self.format_utc_iso()
    }
}

impl fmt::Display for BarTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_utc_iso())
    }
}

fn is_valid_crypto_symbol(symbol: &str) -> bool {
    (2..=16).contains(&symbol.len())
        && symbol
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// Canonical crypto instrument identifier:
/// - Spot: `<SYMBOL>.<EXCHANGE>` (e.g. `BTCUSDT.BINANCE`)
/// - USDT-M Perpetual: `<SYMBOL>-PERP.<EXCHANGE>` (e.g. `BTCUSDT-PERP.BINANCE`)
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CryptoInstrumentId {
    bytes: [u8; CRYPTO_INSTRUMENT_MAX_LEN],
    len: u8,
    symbol_len: u8,
    kind: CryptoProductKind,
    exchange: CryptoExchange,
}

impl CryptoInstrumentId {
    pub fn new(
        symbol: &str,
        kind: CryptoProductKind,
        exchange: CryptoExchange,
    ) -> Result<Self, CoreError> {
        if !is_valid_crypto_symbol(symbol) {
            return Err(CoreError::InvalidCryptoInstrument(symbol.to_owned()));
        }
        let suffix = match kind {
            CryptoProductKind::Spot => "",
            CryptoProductKind::UsdtPerp => "-PERP",
        };
        let formatted = format!("{symbol}{suffix}.{}", exchange.as_str());
        if formatted.len() > CRYPTO_INSTRUMENT_MAX_LEN {
            return Err(CoreError::InvalidCryptoInstrument(formatted));
        }
        let mut bytes = [0_u8; CRYPTO_INSTRUMENT_MAX_LEN];
        bytes[..formatted.len()].copy_from_slice(formatted.as_bytes());
        Ok(Self {
            bytes,
            len: formatted.len() as u8,
            symbol_len: symbol.len() as u8,
            kind,
            exchange,
        })
    }

    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let Some((lhs, exch_str)) = s.split_once('.') else {
            return Err(CoreError::InvalidCryptoInstrument(s.to_owned()));
        };
        let exchange = CryptoExchange::from_parquet_str(exch_str)
            .map_err(|_| CoreError::InvalidCryptoInstrument(s.to_owned()))?;
        let (symbol, kind) = if let Some(base) = lhs.strip_suffix("-PERP") {
            (base, CryptoProductKind::UsdtPerp)
        } else {
            (lhs, CryptoProductKind::Spot)
        };
        Self::new(symbol, kind, exchange)
    }

    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..usize::from(self.len)])
            .expect("CryptoInstrumentId bytes are validated ASCII")
    }

    pub fn symbol(&self) -> &str {
        std::str::from_utf8(&self.bytes[..usize::from(self.symbol_len)])
            .expect("CryptoInstrumentId symbol bytes are validated ASCII")
    }

    pub const fn product_kind(self) -> CryptoProductKind {
        self.kind
    }

    pub const fn exchange(self) -> CryptoExchange {
        self.exchange
    }

    pub fn spot_counterpart(self) -> Self {
        Self::new(self.symbol(), CryptoProductKind::Spot, self.exchange)
            .expect("spot counterpart is shorter or equal in length")
    }

    pub fn perp_counterpart(self) -> Result<Self, CoreError> {
        Self::new(self.symbol(), CryptoProductKind::UsdtPerp, self.exchange)
    }
}

impl fmt::Debug for CryptoInstrumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CryptoInstrumentId")
            .field(&self.as_str())
            .finish()
    }
}

impl fmt::Display for CryptoInstrumentId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CryptoInstrumentId {
    type Err = CoreError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

fn split_usdt_symbol(symbol: &str) -> Result<(String, String), CoreError> {
    if !is_valid_crypto_symbol(symbol) {
        return Err(CoreError::InvalidCryptoInstrument(symbol.to_owned()));
    }
    let Some(base) = symbol.strip_suffix("USDT") else {
        return Err(CoreError::InvalidCryptoInstrument(format!(
            "unsupported quote asset (expected USDT): {symbol}"
        )));
    };
    if base.is_empty() {
        return Err(CoreError::InvalidCryptoInstrument(symbol.to_owned()));
    }
    Ok((base.to_owned(), "USDT".to_owned()))
}

fn check_scale(
    value: Decimal,
    scale: u32,
    field: &str,
    err: fn(String) -> CoreError,
) -> Result<(), CoreError> {
    to_scaled_i64(value, scale)
        .map(|_| ())
        .map_err(|e| err(format!("{field}: {e}")))
}

fn check_ohlc(
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    label: &str,
) -> Result<(), CoreError> {
    check_scale(
        open,
        CRYPTO_PRICE_SCALE,
        "open",
        CoreError::InvalidCryptoBar,
    )?;
    check_scale(
        high,
        CRYPTO_PRICE_SCALE,
        "high",
        CoreError::InvalidCryptoBar,
    )?;
    check_scale(low, CRYPTO_PRICE_SCALE, "low", CoreError::InvalidCryptoBar)?;
    check_scale(
        close,
        CRYPTO_PRICE_SCALE,
        "close",
        CoreError::InvalidCryptoBar,
    )?;
    if low <= Decimal::ZERO
        || high < low
        || open < low
        || open > high
        || close < low
        || close > high
    {
        return Err(CoreError::InvalidCryptoBar(format!(
            "{label}: invalid OHLC ({open}, {high}, {low}, {close})"
        )));
    }
    Ok(())
}

/// Static instrument metadata and trading parameters for a crypto spot or perpetual pair.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoInstrument {
    pub instrument_id: CryptoInstrumentId,
    pub product_kind: CryptoProductKind,
    pub exchange: CryptoExchange,
    pub symbol: String,
    pub base_asset: String,
    pub quote_asset: String,
    pub list_time_ms: i64,
    pub delist_time_ms: Option<i64>,
    pub tick_size: Decimal,
    pub min_order_qty: Decimal,
    pub order_qty_step: Decimal,
    pub default_maker_fee_rate: Decimal,
    pub default_taker_fee_rate: Decimal,
    pub maintenance_margin_rate: Decimal,
}

impl CryptoInstrument {
    pub fn binance_spot_default(symbol: &str, list_time_ms: i64) -> Result<Self, CoreError> {
        let (base_asset, quote_asset) = split_usdt_symbol(symbol)?;
        let instrument_id =
            CryptoInstrumentId::new(symbol, CryptoProductKind::Spot, CryptoExchange::Binance)?;
        let (tick_size, min_order_qty, order_qty_step) = match symbol {
            "BTCUSDT" => (Decimal::new(1, 2), Decimal::new(1, 5), Decimal::new(1, 5)),
            "ETHUSDT" => (Decimal::new(1, 2), Decimal::new(1, 4), Decimal::new(1, 4)),
            _ => (Decimal::new(1, 4), Decimal::new(1, 5), Decimal::new(1, 5)),
        };
        let inst = Self {
            instrument_id,
            product_kind: CryptoProductKind::Spot,
            exchange: CryptoExchange::Binance,
            symbol: symbol.to_owned(),
            base_asset,
            quote_asset,
            list_time_ms,
            delist_time_ms: None,
            tick_size,
            min_order_qty,
            order_qty_step,
            default_maker_fee_rate: Decimal::new(10, 4), // 10 bps
            default_taker_fee_rate: Decimal::new(10, 4), // 10 bps
            maintenance_margin_rate: Decimal::ZERO,
        };
        inst.validate()?;
        Ok(inst)
    }

    pub fn binance_usdt_perp_default(symbol: &str, list_time_ms: i64) -> Result<Self, CoreError> {
        let (base_asset, quote_asset) = split_usdt_symbol(symbol)?;
        let instrument_id =
            CryptoInstrumentId::new(symbol, CryptoProductKind::UsdtPerp, CryptoExchange::Binance)?;
        let (tick_size, min_order_qty, order_qty_step, mmr) = match symbol {
            "BTCUSDT" => (
                Decimal::new(1, 1),
                Decimal::new(1, 3),
                Decimal::new(1, 3),
                Decimal::new(5, 3), // 0.5%
            ),
            "ETHUSDT" => (
                Decimal::new(1, 2),
                Decimal::new(1, 3),
                Decimal::new(1, 3),
                Decimal::new(5, 3),
            ),
            _ => (
                Decimal::new(1, 4),
                Decimal::new(1, 3),
                Decimal::new(1, 3),
                Decimal::new(1, 2), // 1.0% conservative fallback
            ),
        };
        let inst = Self {
            instrument_id,
            product_kind: CryptoProductKind::UsdtPerp,
            exchange: CryptoExchange::Binance,
            symbol: symbol.to_owned(),
            base_asset,
            quote_asset,
            list_time_ms,
            delist_time_ms: None,
            tick_size,
            min_order_qty,
            order_qty_step,
            default_maker_fee_rate: Decimal::new(2, 4), // 2 bps
            default_taker_fee_rate: Decimal::new(5, 4), // 5 bps
            maintenance_margin_rate: mmr,
        };
        inst.validate()?;
        Ok(inst)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.product_kind != self.instrument_id.product_kind()
            || self.exchange != self.instrument_id.exchange()
            || self.symbol != self.instrument_id.symbol()
        {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "metadata mismatch for {}",
                self.instrument_id
            )));
        }
        if self.base_asset.is_empty() || self.quote_asset.is_empty() {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "empty asset name for {}",
                self.instrument_id
            )));
        }
        if !BarInterval::M1.is_aligned(self.list_time_ms) {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "list_time_ms {} not aligned to 1m",
                self.list_time_ms
            )));
        }
        if let Some(delist) = self.delist_time_ms
            && delist <= self.list_time_ms
        {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "delist_time_ms {delist} must be after list_time_ms {}",
                self.list_time_ms
            )));
        }
        check_scale(
            self.tick_size,
            CRYPTO_PRICE_SCALE,
            "tick_size",
            CoreError::InvalidCryptoInstrument,
        )?;
        check_scale(
            self.min_order_qty,
            CRYPTO_QTY_SCALE,
            "min_order_qty",
            CoreError::InvalidCryptoInstrument,
        )?;
        check_scale(
            self.order_qty_step,
            CRYPTO_QTY_SCALE,
            "order_qty_step",
            CoreError::InvalidCryptoInstrument,
        )?;
        check_scale(
            self.default_maker_fee_rate,
            CRYPTO_RATE_SCALE,
            "default_maker_fee_rate",
            CoreError::InvalidCryptoInstrument,
        )?;
        check_scale(
            self.default_taker_fee_rate,
            CRYPTO_RATE_SCALE,
            "default_taker_fee_rate",
            CoreError::InvalidCryptoInstrument,
        )?;
        check_scale(
            self.maintenance_margin_rate,
            CRYPTO_RATE_SCALE,
            "maintenance_margin_rate",
            CoreError::InvalidCryptoInstrument,
        )?;
        if self.tick_size <= Decimal::ZERO
            || self.min_order_qty <= Decimal::ZERO
            || self.order_qty_step <= Decimal::ZERO
            || self.default_maker_fee_rate < Decimal::ZERO
            || self.default_taker_fee_rate < Decimal::ZERO
            || self.maintenance_margin_rate < Decimal::ZERO
        {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "non-positive step or negative rate for {}",
                self.instrument_id
            )));
        }
        if self.product_kind == CryptoProductKind::Spot && !self.maintenance_margin_rate.is_zero() {
            return Err(CoreError::InvalidCryptoInstrument(format!(
                "spot instrument {} must have zero maintenance_margin_rate",
                self.instrument_id
            )));
        }
        Ok(())
    }
}

/// Multi-interval crypto spot or perpetual OHLCV bar with taker-buy order flow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoKline {
    pub instrument_id: CryptoInstrumentId,
    pub open_time_ms: i64,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: Decimal,
    pub quote_amount: Decimal,
    pub trade_count: i64,
    pub taker_buy_volume: Decimal,
    pub taker_buy_quote_amount: Decimal,
    pub trade_status: CryptoTradeStatus,
}

impl CryptoKline {
    pub fn validate(&self, interval: BarInterval, tick_size: Decimal) -> Result<(), CoreError> {
        let label = format!("{}@{}", self.instrument_id, self.open_time_ms);
        if !interval.is_aligned(self.open_time_ms) {
            return Err(CoreError::InvalidCryptoBar(format!(
                "{label}: open_time_ms not aligned to {interval}"
            )));
        }
        check_ohlc(self.open, self.high, self.low, self.close, &label)?;
        check_scale(
            self.volume,
            CRYPTO_QTY_SCALE,
            "volume",
            CoreError::InvalidCryptoBar,
        )?;
        check_scale(
            self.quote_amount,
            CRYPTO_PRICE_SCALE,
            "quote_amount",
            CoreError::InvalidCryptoBar,
        )?;
        check_scale(
            self.taker_buy_volume,
            CRYPTO_QTY_SCALE,
            "taker_buy_volume",
            CoreError::InvalidCryptoBar,
        )?;
        check_scale(
            self.taker_buy_quote_amount,
            CRYPTO_PRICE_SCALE,
            "taker_buy_quote_amount",
            CoreError::InvalidCryptoBar,
        )?;
        if self.volume < Decimal::ZERO
            || self.quote_amount < Decimal::ZERO
            || self.trade_count < 0
            || self.taker_buy_volume < Decimal::ZERO
            || self.taker_buy_quote_amount < Decimal::ZERO
        {
            return Err(CoreError::InvalidCryptoBar(format!(
                "{label}: negative volume/amount/count"
            )));
        }
        if self.taker_buy_volume > self.volume || self.taker_buy_quote_amount > self.quote_amount {
            return Err(CoreError::InvalidCryptoBar(format!(
                "{label}: taker buy exceeds total volume/amount"
            )));
        }
        if self.trade_status == CryptoTradeStatus::Halted {
            if self.open != self.high
                || self.open != self.low
                || self.open != self.close
                || !self.volume.is_zero()
                || !self.quote_amount.is_zero()
                || self.trade_count != 0
                || !self.taker_buy_volume.is_zero()
                || !self.taker_buy_quote_amount.is_zero()
            {
                return Err(CoreError::InvalidCryptoBar(format!(
                    "{label}: halted bar must be flat with zero activity"
                )));
            }
            return Ok(());
        }
        if self.volume > Decimal::ZERO {
            // Exact envelope check: (low - tick) * vol - amount_tol <= quote_amount <= (high + tick) * vol + amount_tol.
            // `amount_tol` covers 1 quote-amount LSB (0.0001 USDT) rounding on Binance aggregated bars.
            let tol = tick_size.max(Decimal::new(1, CRYPTO_PRICE_SCALE));
            let lower_price = (self.low - tol).max(Decimal::ZERO);
            let upper_price = self.high + tol;
            let amt_tol = Decimal::new(1, CRYPTO_PRICE_SCALE);
            let min_amount = lower_price
                .checked_mul(self.volume)
                .ok_or(CoreError::DecimalOverflow)?
                - amt_tol;
            let max_amount = upper_price
                .checked_mul(self.volume)
                .ok_or(CoreError::DecimalOverflow)?
                + amt_tol;
            if self.quote_amount < min_amount || self.quote_amount > max_amount {
                return Err(CoreError::InvalidCryptoBar(format!(
                    "{label}: quote_amount {} outside VWAP envelope [{min_amount}, {max_amount}]",
                    self.quote_amount
                )));
            }
        }
        Ok(())
    }
}

/// Perpetual mark price and underlying spot index price multi-interval bar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoMarkIndexKline {
    pub instrument_id: CryptoInstrumentId,
    pub open_time_ms: i64,
    pub mark_open: Decimal,
    pub mark_high: Decimal,
    pub mark_low: Decimal,
    pub mark_close: Decimal,
    pub index_open: Option<Decimal>,
    pub index_high: Option<Decimal>,
    pub index_low: Option<Decimal>,
    pub index_close: Option<Decimal>,
}

impl CryptoMarkIndexKline {
    pub fn validate(&self, interval: BarInterval) -> Result<(), CoreError> {
        let label = format!("mark_index {}@{}", self.instrument_id, self.open_time_ms);
        if self.instrument_id.product_kind() != CryptoProductKind::UsdtPerp {
            return Err(CoreError::InvalidCryptoBar(format!(
                "{label}: mark/index only applies to UsdtPerp"
            )));
        }
        if !interval.is_aligned(self.open_time_ms) {
            return Err(CoreError::InvalidCryptoBar(format!(
                "{label}: open_time_ms not aligned to {interval}"
            )));
        }
        check_ohlc(
            self.mark_open,
            self.mark_high,
            self.mark_low,
            self.mark_close,
            &label,
        )?;
        match (
            self.index_open,
            self.index_high,
            self.index_low,
            self.index_close,
        ) {
            (None, None, None, None) => Ok(()),
            (Some(o), Some(h), Some(l), Some(c)) => {
                check_ohlc(o, h, l, c, &format!("{label} index"))
            }
            _ => Err(CoreError::InvalidCryptoBar(format!(
                "{label}: partial null index OHLC"
            ))),
        }
    }
}

/// Perpetual contract funding rate settlement event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoFundingRate {
    pub instrument_id: CryptoInstrumentId,
    pub funding_time_ms: i64,
    pub funding_rate: Decimal,
    pub mark_price: Option<Decimal>,
}

impl CryptoFundingRate {
    pub fn validate(&self) -> Result<(), CoreError> {
        let label = format!("{}@{}", self.instrument_id, self.funding_time_ms);
        if self.instrument_id.product_kind() != CryptoProductKind::UsdtPerp {
            return Err(CoreError::InvalidCryptoFundingRate(format!(
                "{label}: funding rate only applies to UsdtPerp"
            )));
        }
        if self.funding_time_ms.rem_euclid(MINUTE_MS) != 0 {
            return Err(CoreError::InvalidCryptoFundingRate(format!(
                "{label}: funding_time_ms must be normalized to exact minute boundary"
            )));
        }
        check_scale(
            self.funding_rate,
            CRYPTO_RATE_SCALE,
            "funding_rate",
            CoreError::InvalidCryptoFundingRate,
        )?;
        let limit = Decimal::new(MAX_ABS_FUNDING_RATE_BPS_SCALED, CRYPTO_RATE_SCALE);
        if self.funding_rate.abs() > limit {
            return Err(CoreError::InvalidCryptoFundingRate(format!(
                "{label}: funding_rate {} exceeds physical bound ±{limit}",
                self.funding_rate
            )));
        }
        if let Some(mark) = self.mark_price {
            check_scale(
                mark,
                CRYPTO_PRICE_SCALE,
                "mark_price",
                CoreError::InvalidCryptoFundingRate,
            )?;
            if mark <= Decimal::ZERO {
                return Err(CoreError::InvalidCryptoFundingRate(format!(
                    "{label}: mark_price must be positive"
                )));
            }
        }
        Ok(())
    }
}

/// Perpetual contract open interest and long/short sentiment snapshot (`5m` canonical).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CryptoOiMetrics {
    pub instrument_id: CryptoInstrumentId,
    pub sample_time_ms: i64,
    pub open_interest: Decimal,
    pub open_interest_value: Decimal,
    pub top_trader_ls_acc_ratio: Option<Decimal>,
    pub top_trader_ls_pos_ratio: Option<Decimal>,
    pub global_ls_acc_ratio: Option<Decimal>,
    pub taker_ls_vol_ratio: Option<Decimal>,
}

impl CryptoOiMetrics {
    pub fn validate(&self, interval: BarInterval) -> Result<(), CoreError> {
        let label = format!("{}@{}", self.instrument_id, self.sample_time_ms);
        if self.instrument_id.product_kind() != CryptoProductKind::UsdtPerp {
            return Err(CoreError::InvalidCryptoOiMetrics(format!(
                "{label}: OI metrics only applies to UsdtPerp"
            )));
        }
        if !interval.is_aligned(self.sample_time_ms) {
            return Err(CoreError::InvalidCryptoOiMetrics(format!(
                "{label}: sample_time_ms not aligned to {interval}"
            )));
        }
        check_scale(
            self.open_interest,
            CRYPTO_QTY_SCALE,
            "open_interest",
            CoreError::InvalidCryptoOiMetrics,
        )?;
        check_scale(
            self.open_interest_value,
            CRYPTO_PRICE_SCALE,
            "open_interest_value",
            CoreError::InvalidCryptoOiMetrics,
        )?;
        if self.open_interest < Decimal::ZERO || self.open_interest_value < Decimal::ZERO {
            return Err(CoreError::InvalidCryptoOiMetrics(format!(
                "{label}: negative open interest"
            )));
        }
        for (name, val) in [
            ("top_trader_ls_acc_ratio", self.top_trader_ls_acc_ratio),
            ("top_trader_ls_pos_ratio", self.top_trader_ls_pos_ratio),
            ("global_ls_acc_ratio", self.global_ls_acc_ratio),
            ("taker_ls_vol_ratio", self.taker_ls_vol_ratio),
        ] {
            if let Some(ratio) = val {
                check_scale(
                    ratio,
                    CRYPTO_RATE_SCALE,
                    name,
                    CoreError::InvalidCryptoOiMetrics,
                )?;
                if ratio < Decimal::ZERO {
                    return Err(CoreError::InvalidCryptoOiMetrics(format!(
                        "{label}: {name} must be non-negative"
                    )));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_domain_and_interval_round_trip() {
        assert_eq!("cn_a".parse::<MarketDomain>().unwrap(), MarketDomain::CnA);
        assert_eq!("cn-a".parse::<MarketDomain>().unwrap(), MarketDomain::CnA);
        assert_eq!(
            "crypto".parse::<MarketDomain>().unwrap(),
            MarketDomain::Crypto
        );
        assert!("us".parse::<MarketDomain>().is_err());

        for &iv in &BarInterval::KLINE_INTERVALS {
            assert_eq!(iv.as_str().parse::<BarInterval>().unwrap(), iv);
            assert!(iv.is_aligned(0));
            assert!(iv.is_aligned(iv.millis() * 17));
        }
        assert_eq!(BarInterval::H1.align_floor(3_600_001), 3_600_000);
        assert_eq!(BarInterval::H1.align_ceil(3_600_001).unwrap(), 7_200_000);
        assert_eq!(BarInterval::H1.align_ceil(3_600_000).unwrap(), 3_600_000);
        assert_eq!(BarInterval::H1.crypto_bars_per_year(), 8_760);
        assert_eq!(BarInterval::D1.crypto_bars_per_year(), 365);
    }

    #[test]
    fn bar_time_cn_a_and_utc_conversions() {
        let d = TradeDate::from_ymd(2026, 12, 18).unwrap();
        let bt = BarTime::from_cn_a_trade_date(d);
        assert_eq!(bt.to_cn_a_trade_date().unwrap(), d);
        assert_eq!(bt.format_utc_iso(), "2026-12-18T01:30:00Z");
        assert_eq!(
            BarTime::from_millis(bt.close_ms(MarketDomain::CnA, BarInterval::D1)).format_utc_iso(),
            "2026-12-18T07:00:00Z"
        );
        assert_eq!(
            bt.format_for_market(MarketDomain::CnA, BarInterval::D1),
            "2026-12-18"
        );

        let cbt = BarTime::parse_utc_iso("2026-12-19").unwrap();
        assert_eq!(cbt.format_utc_iso(), "2026-12-19T00:00:00Z");
        assert_eq!(cbt.year_utc().unwrap(), 2026);
        assert_eq!(
            BarTime::from_millis(cbt.close_ms(MarketDomain::Crypto, BarInterval::H1))
                .format_utc_iso(),
            "2026-12-19T01:00:00Z"
        );
    }

    #[test]
    fn instrument_id_parse_and_counterparts() {
        let spot = CryptoInstrumentId::parse("BTCUSDT.BINANCE").unwrap();
        assert_eq!(spot.symbol(), "BTCUSDT");
        assert_eq!(spot.product_kind(), CryptoProductKind::Spot);
        assert_eq!(spot.exchange(), CryptoExchange::Binance);
        assert_eq!(spot.to_string(), "BTCUSDT.BINANCE");

        let perp = spot.perp_counterpart().unwrap();
        assert_eq!(perp.to_string(), "BTCUSDT-PERP.BINANCE");
        assert_eq!(perp.spot_counterpart(), spot);
        assert_eq!(
            CryptoInstrumentId::parse("BTCUSDT-PERP.BINANCE").unwrap(),
            perp
        );

        for bad in [
            "",
            "BTCUSDT",
            "btcusdt.BINANCE",
            "BTCUSDT.OKX",
            "BTCUSDT-SWAP.BINANCE",
            "ABCDEFGHIJKLMNOPQ.BINANCE",
            "ABCDEFGHIJKLMNOPQ-PERP.BINANCE",
        ] {
            assert!(
                CryptoInstrumentId::parse(bad).is_err(),
                "expected err for {bad:?}"
            );
        }
    }

    #[test]
    fn crypto_domain_validation_invariants() {
        let spot_inst = CryptoInstrument::binance_spot_default("BTCUSDT", 0).unwrap();
        let perp_inst = CryptoInstrument::binance_usdt_perp_default("BTCUSDT", 0).unwrap();
        assert!(CryptoInstrument::binance_spot_default("BTCUSDC", 0).is_err());

        let bar = CryptoKline {
            instrument_id: spot_inst.instrument_id,
            open_time_ms: 0,
            open: Decimal::new(100_000, 0),
            high: Decimal::new(100_500, 0),
            low: Decimal::new(99_800, 0),
            close: Decimal::new(100_200, 0),
            volume: Decimal::new(1_5000_0000, CRYPTO_QTY_SCALE),
            quote_amount: Decimal::new(150_200, 0),
            trade_count: 120,
            taker_buy_volume: Decimal::new(8000_0000, CRYPTO_QTY_SCALE),
            taker_buy_quote_amount: Decimal::new(80_100, 0),
            trade_status: CryptoTradeStatus::Trading,
        };
        bar.validate(BarInterval::M1, spot_inst.tick_size).unwrap();

        let mut bad_taker = bar.clone();
        bad_taker.taker_buy_volume = Decimal::new(2_0000_0000, CRYPTO_QTY_SCALE);
        assert!(
            bad_taker
                .validate(BarInterval::M1, spot_inst.tick_size)
                .is_err()
        );

        let mut bad_vwap = bar;
        bad_vwap.quote_amount = Decimal::new(200_000, 0);
        assert!(
            bad_vwap
                .validate(BarInterval::M1, spot_inst.tick_size)
                .is_err()
        );

        let halted = CryptoKline {
            instrument_id: perp_inst.instrument_id,
            open_time_ms: MINUTE_MS,
            open: Decimal::new(100_200, 0),
            high: Decimal::new(100_200, 0),
            low: Decimal::new(100_200, 0),
            close: Decimal::new(100_200, 0),
            volume: Decimal::ZERO,
            quote_amount: Decimal::ZERO,
            trade_count: 0,
            taker_buy_volume: Decimal::ZERO,
            taker_buy_quote_amount: Decimal::ZERO,
            trade_status: CryptoTradeStatus::Halted,
        };
        halted
            .validate(BarInterval::M1, perp_inst.tick_size)
            .unwrap();

        let fund = CryptoFundingRate {
            instrument_id: perp_inst.instrument_id,
            funding_time_ms: 8 * 3_600 * 1_000,
            funding_rate: Decimal::new(10_000, CRYPTO_RATE_SCALE), // 0.0001 = 1 bp
            mark_price: Some(Decimal::new(100_200, 0)),
        };
        fund.validate().unwrap();
        assert!(
            CryptoFundingRate {
                instrument_id: spot_inst.instrument_id,
                ..fund.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            CryptoFundingRate {
                funding_time_ms: 8 * 3_600 * 1_000 + 3,
                ..fund.clone()
            }
            .validate()
            .is_err()
        );
        assert!(
            CryptoFundingRate {
                funding_rate: Decimal::new(6, 2),
                ..fund
            }
            .validate()
            .is_err()
        );
    }
}
