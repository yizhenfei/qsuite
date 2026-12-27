use crate::ffi::{AbiLayout, hash_bytes, hash_numbers, struct_layout, type_layout};
use std::{
    cmp::Ordering,
    error::Error,
    fmt,
    hash::{Hash, Hasher},
    str,
};

pub const ABI_VERSION: u32 = 6;
pub const PRICE_SCALE_FACTOR: i64 = 10_000;
pub const CRYPTO_PRICE_SCALE: u8 = 4;
pub const CRYPTO_QTY_SCALE: u8 = 8;
pub const CRYPTO_RATE_SCALE: u8 = 8;
pub const PRICE_NONE: i64 = i64::MIN;
pub const MONEY_NONE: i64 = i64::MIN;
pub const QTY_NONE: i64 = i64::MIN;
pub const RATE_NONE: i64 = i64::MIN;
pub const TIME_NONE: i64 = i64::MIN;
pub const DATE_NONE: i32 = i32::MIN;
pub const MAX_FIXED_SCALE: u8 = 12;
pub type OrderId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SdkError {
    CurrencyMismatch { lhs: Currency, rhs: Currency },
    Overflow,
    InvalidScale,
    InvalidFormat,
    DivisionByZero,
    MissingValue,
}

impl fmt::Display for SdkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CurrencyMismatch { lhs, rhs } => {
                write!(f, "currency mismatch: {lhs} vs {rhs}")
            }
            Self::Overflow => f.write_str("fixed-point overflow"),
            Self::InvalidScale => f.write_str("invalid decimal scale"),
            Self::InvalidFormat => f.write_str("invalid decimal format"),
            Self::DivisionByZero => f.write_str("division by zero"),
            Self::MissingValue => f.write_str("missing fixed-point value"),
        }
    }
}

impl Error for SdkError {}

impl From<SdkError> for String {
    fn from(err: SdkError) -> Self {
        err.to_string()
    }
}

const fn pow10_i128(scale: u8) -> Option<i128> {
    if scale > 38 {
        return None;
    }
    Some(10_i128.pow(scale as u32))
}

fn div_round_half_up_i128(num: i128, den: i128) -> Result<i128, SdkError> {
    if den == 0 {
        return Err(SdkError::DivisionByZero);
    }
    let sign = if (num < 0) ^ (den < 0) {
        -1_i128
    } else {
        1_i128
    };
    let abs_num = num.unsigned_abs();
    let abs_den = den.unsigned_abs();
    let q = abs_num / abs_den;
    let r = abs_num % abs_den;
    let rounded = if r >= abs_den - r {
        q.checked_add(1).ok_or(SdkError::Overflow)?
    } else {
        q
    };
    let signed = i128::try_from(rounded).map_err(|_| SdkError::Overflow)?;
    signed.checked_mul(sign).ok_or(SdkError::Overflow)
}

fn scale_i128_half_up(value: i128, from_scale: u8, to_scale: u8) -> Result<i128, SdkError> {
    if from_scale > MAX_FIXED_SCALE || to_scale > MAX_FIXED_SCALE {
        return Err(SdkError::InvalidScale);
    }
    if from_scale == to_scale {
        return Ok(value);
    }
    if to_scale > from_scale {
        let factor = pow10_i128(to_scale - from_scale).ok_or(SdkError::InvalidScale)?;
        value.checked_mul(factor).ok_or(SdkError::Overflow)
    } else {
        let factor = pow10_i128(from_scale - to_scale).ok_or(SdkError::InvalidScale)?;
        div_round_half_up_i128(value, factor)
    }
}

fn align_pair_i128(a: i64, sa: u8, b: i64, sb: u8) -> Result<(i128, i128, u8), SdkError> {
    if sa > MAX_FIXED_SCALE || sb > MAX_FIXED_SCALE {
        return Err(SdkError::InvalidScale);
    }
    let target = sa.max(sb);
    let av = scale_i128_half_up(i128::from(a), sa, target)?;
    let bv = scale_i128_half_up(i128::from(b), sb, target)?;
    Ok((av, bv, target))
}

fn checked_i64_non_none(value: i128) -> Result<i64, SdkError> {
    let out = i64::try_from(value).map_err(|_| SdkError::Overflow)?;
    if out == i64::MIN {
        Err(SdkError::Overflow)
    } else {
        Ok(out)
    }
}

fn parse_decimal_scaled(s: &str, scale: u8) -> Result<i64, SdkError> {
    if scale > MAX_FIXED_SCALE {
        return Err(SdkError::InvalidScale);
    }
    let s = s.trim();
    if s.is_empty() {
        return Err(SdkError::InvalidFormat);
    }
    let (negative, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    if rest.is_empty() {
        return Err(SdkError::InvalidFormat);
    }
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => {
            if f.contains('.') || f.is_empty() && i.is_empty() {
                return Err(SdkError::InvalidFormat);
            }
            (i, f)
        }
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(SdkError::InvalidFormat);
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(SdkError::InvalidFormat);
    }
    let mut acc: i128 = 0;
    for b in int_part.bytes() {
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(b - b'0')))
            .ok_or(SdkError::Overflow)?;
    }
    let target = usize::from(scale);
    let mut round_up = false;
    for idx in 0..target {
        let d = frac_part.as_bytes().get(idx).copied().unwrap_or(b'0') - b'0';
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(d)))
            .ok_or(SdkError::Overflow)?;
    }
    if let Some(&next_byte) = frac_part.as_bytes().get(target)
        && next_byte >= b'5'
    {
        round_up = true;
    }
    if round_up {
        acc = acc.checked_add(1).ok_or(SdkError::Overflow)?;
    }
    let signed = if negative {
        acc.checked_neg().ok_or(SdkError::Overflow)?
    } else {
        acc
    };
    checked_i64_non_none(signed)
}

fn format_scaled_decimal(raw: i64, scale: u8, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let neg = raw < 0;
    let mag = raw.unsigned_abs();
    if scale == 0 {
        return if neg {
            write!(f, "-{mag}")
        } else {
            write!(f, "{mag}")
        };
    }
    let div = 10_u64.pow(u32::from(scale));
    let whole = mag / div;
    let frac = mag % div;
    if neg {
        write!(f, "-{whole}.{frac:0width$}", width = usize::from(scale))
    } else {
        write!(f, "{whole}.{frac:0width$}", width = usize::from(scale))
    }
}

fn normalize_for_hash(raw: i64, scale: u8) -> i128 {
    let mut v = i128::from(raw);
    let mut s = scale;
    while s > 0 && v % 10 == 0 {
        v /= 10;
        s -= 1;
    }
    if v == 0 {
        return 0;
    }
    // Combine reduced value with canonical scale so equal cross-scale values hash identically.
    v.wrapping_mul(100).wrapping_add(i128::from(s))
}

pub(crate) fn write_prefix(buf: &mut [u8], text: &str) -> usize {
    let mut len = buf.len().min(text.len());
    while !text.is_char_boundary(len) {
        len -= 1;
    }
    buf[..len].copy_from_slice(&text.as_bytes()[..len]);
    len
}

fn read_prefix(buf: &[u8], len: u8) -> &str {
    buf.get(..usize::from(len))
        .and_then(|bytes| str::from_utf8(bytes).ok())
        .unwrap_or_default()
}

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Symbol {
    pub bytes: [u8; 24],
    pub len: u8,
}

impl AbiLayout for Symbol {
    const FINGERPRINT: u64 = struct_layout!(Self; bytes: [u8; 24], len: u8);
}

impl Symbol {
    /// Empty sentinel symbol (`len == 0`), e.g. for physical-basket treasury bond futures
    /// whose `FutureInfoView::underlying_index` has no cash equity index.
    pub const NONE: Self = Self {
        bytes: [0; 24],
        len: 0,
    };

    pub const fn is_none(&self) -> bool {
        self.len == 0
    }

    pub const fn is_some(&self) -> bool {
        self.len > 0
    }

    #[expect(clippy::should_implement_trait)]
    pub fn from_str(text: &str) -> Self {
        Self::parse(text).expect("invalid symbol")
    }

    pub fn parse(text: &str) -> Option<Self> {
        let mut bytes = [0; 24];
        if text.is_empty()
            || text.len() > bytes.len()
            || !text.bytes().all(|b| b.is_ascii_graphic())
        {
            return None;
        }
        let len = write_prefix(&mut bytes, text) as u8;
        Some(Self { bytes, len })
    }

    pub fn as_str(&self) -> &str {
        read_prefix(&self.bytes, self.len)
    }
}

impl str::FromStr for Symbol {
    type Err = &'static str;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Self::parse(text).ok_or("invalid symbol")
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Symbol").field(&self.as_str()).finish()
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FactorView {
    pub symbol: Symbol,
    pub value: f64,
}

impl AbiLayout for FactorView {
    const FINGERPRINT: u64 = struct_layout!(Self; symbol: Symbol, value: f64);
}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateInt(pub i32);

impl AbiLayout for DateInt {
    const FINGERPRINT: u64 = struct_layout!(Self; 0: i32);
}

impl DateInt {
    pub fn from_ymd(year: i32, month: u32, day: u32) -> Option<Self> {
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let days_in_month = match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => 28 + u32::from(leap),
            _ => return None,
        };
        if !(1..=days_in_month).contains(&day) {
            return None;
        }
        let year = i64::from(year) - i64::from(month <= 2);
        let (era, year_of_era) = (year.div_euclid(400), year.rem_euclid(400));
        let march_month = i64::from(month) + if month > 2 { -3 } else { 9 };
        let day_of_year = (153 * march_month + 2) / 5 + i64::from(day) - 1;
        let day_of_era = 365 * year_of_era + year_of_era / 4 - year_of_era / 100 + day_of_year;
        let offset = i32::try_from(era * 146_097 + day_of_era - 719_468).ok()?;
        (offset != DATE_NONE).then_some(Self(offset))
    }

    pub fn to_ymd(self) -> (i32, u32, u32) {
        if self.is_none() {
            return (0, 0, 0);
        }
        let days = i64::from(self.0) + 719_468;
        let (era, day_of_era) = (days.div_euclid(146_097), days.rem_euclid(146_097));
        let year_of_era =
            (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
        let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
        let march_month = (5 * day_of_year + 2) / 153;
        let day = day_of_year - (153 * march_month + 2) / 5 + 1;
        let month = march_month + if march_month < 10 { 3 } else { -9 };
        let year = era * 400 + year_of_era + i64::from(month <= 2);
        (year as i32, month as u32, day as u32)
    }

    pub const fn is_none(self) -> bool {
        self.0 == DATE_NONE
    }

    pub fn format_iso(self) -> String {
        if self.is_none() {
            return String::new();
        }
        let (year, month, day) = self.to_ymd();
        if (0..=9999).contains(&year) {
            format!("{year:04}-{month:02}-{day:02}")
        } else {
            format!("{year:+05}-{month:02}-{day:02}")
        }
    }
}

macro_rules! abi_enums {
    ($(enum $name:ident { $($variant:ident = $value:literal),+ $(,)? })+) => {
        $(
            #[repr(u8)]
            #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
            pub enum $name { $($variant = $value),+ }
            impl AbiLayout for $name {
                const FINGERPRINT: u64 = {
                    let mut hash = type_layout::<Self>();
                    $(
                        hash = hash_bytes(hash, stringify!($variant).as_bytes());
                        hash = hash_numbers(hash, &[Self::$variant as u64]);
                    )+
                    hash
                };
            }
            abi_enums!(@decode $name { $($variant = $value),+ });
        )+
    };
    (@decode RejectReason { $($variant:ident = $value:literal),+ }) => {
        impl RejectReason {
            pub const fn from_u8(value: u8) -> Option<Self> {
                match value { $($value => Some(Self::$variant),)+ _ => None }
            }
        }
    };
    (@decode $other:ident { $($variants:tt)* }) => {};
}

abi_enums! {
    enum Currency {
        None = 0,
        Cny = 1,
        Usdt = 2,
        Usd = 3,
        Btc = 4,
    }
    enum BarIntervalView {
        M1 = 1,
        M15 = 2,
        H1 = 3,
        H4 = 4,
        D1 = 5,
    }
    enum LiquidityRole {
        Unknown = 0,
        Maker = 1,
        Taker = 2,
        Liquidation = 3,
    }
    enum TradingPhase {
        Init = 0, BeforeTrading = 1, OnBarOpen = 2, OnBarClose = 3, AfterTrading = 4, Finish = 5,
    }
    enum AdjustMode { Forward = 0, Raw = 1 }
    enum Side { Buy = 0, Sell = 1 }
    enum OrderKind { Market = 0, Limit = 1, StopMarket = 2 }
    enum OrderStatus { Pending = 0, PartiallyFilled = 1, Filled = 2, Cancelled = 3, Rejected = 4 }
    enum RejectReason {
        None = 0, NotListedOrDelisted = 1, Suspended = 2, InvalidLotSize = 3,
        InsufficientSellableQty = 4, InsufficientCash = 5, LimitUpBlocked = 6,
        LimitDownBlocked = 7, PriceOutOfLimit = 8, ZeroVolume = 9, InvalidPhase = 10,
        CurrencyMismatch = 11, ReduceOnlyRejected = 12, PostOnlyRejected = 13,
        InsufficientMargin = 14, SubPortfolioMismatch = 15,
    }
    enum LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 }
    enum SecurityType { Stock = 1, Etf = 2, Index = 3, CryptoSpot = 4, CryptoPerp = 8, IndexFuture = 16 }
    enum Exchange { Sse = 1, Szse = 2, Binance = 3, Cffex = 4 }
    enum Board { Main = 1, ChiNext = 2, Star = 3, Etf = 4, Index = 5, CryptoSpot = 6, CryptoPerp = 7, IndexFuture = 8 }
    enum SettlementCycle { T0 = 0, T1 = 1 }
    enum FeeType { Stock = 1, Etf = 2, MoneyMarketEtf = 3, CryptoSpot = 4, CryptoPerp = 5, IndexFuture = 6 }
    enum TradeStatus { Trading = 1, Suspended = 2, Halted = 3 }
    enum RiskStatus { Normal = 0, St = 1, Delisting = 2 }
    enum FutureProduct {
        If = 1, Ih = 2, Ic = 3, Im = 4,
        Ts = 5, Tf = 6, T = 7, Tl = 8,
    }
    enum SubPortfolioKind { Stock = 1, IndexFutures = 2 }
    enum PositionSide { Long = 0, Short = 1 }
    enum PositionEffect { Auto = 0, Open = 1, Close = 2, CloseToday = 3, CloseYesterday = 4 }
    enum OwnershipType {
        CentralSoe = 1,
        LocalSoe = 2,
        Private = 3,
        Foreign = 4,
        NoController = 5,
        Other = 6,
    }
}

impl OwnershipType {
    pub const ALL: [Self; 6] = [
        Self::CentralSoe,
        Self::LocalSoe,
        Self::Private,
        Self::Foreign,
        Self::NoController,
        Self::Other,
    ];

    pub const MASK_CENTRAL_SOE: u8 = 1 << 0;
    pub const MASK_LOCAL_SOE: u8 = 1 << 1;
    pub const MASK_PRIVATE: u8 = 1 << 2;
    pub const MASK_FOREIGN: u8 = 1 << 3;
    pub const MASK_NO_CONTROLLER: u8 = 1 << 4;
    pub const MASK_OTHER: u8 = 1 << 5;
    pub const MASK_SOE: u8 = Self::MASK_CENTRAL_SOE | Self::MASK_LOCAL_SOE;
    pub const MASK_ALL: u8 = Self::MASK_CENTRAL_SOE
        | Self::MASK_LOCAL_SOE
        | Self::MASK_PRIVATE
        | Self::MASK_FOREIGN
        | Self::MASK_NO_CONTROLLER
        | Self::MASK_OTHER;

    pub const fn bit(self) -> u8 {
        1 << (self as u8 - 1)
    }

    pub const fn is_soe(self) -> bool {
        matches!(self, Self::CentralSoe | Self::LocalSoe)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CentralSoe => "central_soe",
            Self::LocalSoe => "local_soe",
            Self::Private => "private",
            Self::Foreign => "foreign",
            Self::NoController => "no_controller",
            Self::Other => "other",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "central_soe" => Some(Self::CentralSoe),
            "local_soe" => Some(Self::LocalSoe),
            "private" => Some(Self::Private),
            "foreign" => Some(Self::Foreign),
            "no_controller" => Some(Self::NoController),
            "other" => Some(Self::Other),
            _ => None,
        }
    }
}

impl str::FromStr for OwnershipType {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or("invalid ownership type")
    }
}

impl fmt::Display for OwnershipType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Currency {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::Cny => "CNY",
            Self::Usdt => "USDT",
            Self::Usd => "USD",
            Self::Btc => "BTC",
        }
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FutureProduct {
    pub const ALL: [Self; 8] = [
        Self::If,
        Self::Ih,
        Self::Ic,
        Self::Im,
        Self::Ts,
        Self::Tf,
        Self::T,
        Self::Tl,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::If => "IF",
            Self::Ih => "IH",
            Self::Ic => "IC",
            Self::Im => "IM",
            Self::Ts => "TS",
            Self::Tf => "TF",
            Self::T => "T",
            Self::Tl => "TL",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "IF" => Some(Self::If),
            "IH" => Some(Self::Ih),
            "IC" => Some(Self::Ic),
            "IM" => Some(Self::Im),
            "TS" => Some(Self::Ts),
            "TF" => Some(Self::Tf),
            "T" => Some(Self::T),
            "TL" => Some(Self::Tl),
            _ => None,
        }
    }

    pub const fn is_equity_index(self) -> bool {
        matches!(self, Self::If | Self::Ih | Self::Ic | Self::Im)
    }

    pub const fn is_treasury(self) -> bool {
        matches!(self, Self::Ts | Self::Tf | Self::T | Self::Tl)
    }

    /// Standard CFFEX contract multiplier in CNY per 1.00 quoted price unit.
    pub const fn default_multiplier(self) -> i32 {
        match self {
            Self::If | Self::Ih => 300,
            Self::Ic | Self::Im => 200,
            Self::Ts => 20_000,
            Self::Tf | Self::T | Self::Tl => 10_000,
        }
    }

    /// Default initial margin ratio expressed in basis points (1 bps = 0.01%).
    pub const fn default_initial_margin_rate_bps(self) -> i64 {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => 1_200,
            Self::Ts => 100,
            Self::Tf => 200,
            Self::T => 350,
            Self::Tl => 450,
        }
    }

    /// Default maintenance margin ratio expressed in basis points (1 bps = 0.01%).
    pub const fn default_maintenance_margin_rate_bps(self) -> i64 {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => 800,
            Self::Ts => 50,
            Self::Tf => 120,
            Self::T => 200,
            Self::Tl => 350,
        }
    }
}

impl str::FromStr for FutureProduct {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s).ok_or("invalid future product")
    }
}

impl SubPortfolioKind {
    /// Unified CFFEX financial futures margin sub-account alias (equity index + treasury bond).
    pub const CFFEX_FUTURES: Self = Self::IndexFutures;

    pub const fn is_stock(self) -> bool {
        matches!(self, Self::Stock)
    }

    pub const fn is_futures(self) -> bool {
        matches!(self, Self::IndexFutures)
    }
}

impl fmt::Display for FutureProduct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl BarIntervalView {
    pub const fn millis(self) -> i64 {
        match self {
            Self::M1 => 60_000,
            Self::M15 => 15 * 60_000,
            Self::H1 => 3_600_000,
            Self::H4 => 4 * 3_600_000,
            Self::D1 => 86_400_000,
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType {
    Market,
    Limit { price: Price },
    StopMarket { trigger_price: Price },
}

macro_rules! currency_value_type {
    ($name:ident, $none_raw:expr) => {
        #[repr(C)]
        #[derive(Debug, Clone, Copy)]
        pub struct $name {
            raw: i64,
            pub currency: Currency,
            pub scale: u8,
            _pad: [u8; 6],
        }

        impl AbiLayout for $name {
            const FINGERPRINT: u64 = struct_layout!(Self; raw: i64, currency: Currency, scale: u8);
        }

        impl $name {
            pub const NONE: Self = Self {
                raw: $none_raw,
                currency: Currency::None,
                scale: 0,
                _pad: [0; 6],
            };

            pub const fn from_raw(raw: i64, currency: Currency, scale: u8) -> Self {
                Self {
                    raw,
                    currency,
                    scale,
                    _pad: [0; 6],
                }
            }

            pub const fn zero(currency: Currency, scale: u8) -> Self {
                Self::from_raw(0, currency, scale)
            }

            pub const fn cny_raw(raw: i64) -> Self {
                if raw == $none_raw {
                    Self::NONE
                } else {
                    Self::from_raw(raw, Currency::Cny, 4)
                }
            }

            pub const fn usdt_raw(raw: i64) -> Self {
                if raw == $none_raw {
                    Self::NONE
                } else {
                    Self::from_raw(raw, Currency::Usdt, CRYPTO_PRICE_SCALE)
                }
            }

            pub fn cny_yuan(yuan: i64) -> Self {
                match yuan.checked_mul(PRICE_SCALE_FACTOR) {
                    Some(raw) if raw != $none_raw => Self::from_raw(raw, Currency::Cny, 4),
                    _ => Self::NONE,
                }
            }

            pub fn from_decimal_str(
                text: &str,
                currency: Currency,
                scale: u8,
            ) -> Result<Self, SdkError> {
                if currency == Currency::None {
                    return Err(SdkError::MissingValue);
                }
                Ok(Self::from_raw(
                    parse_decimal_scaled(text, scale)?,
                    currency,
                    scale,
                ))
            }

            pub fn cny_str(text: &str) -> Result<Self, SdkError> {
                Self::from_decimal_str(text, Currency::Cny, 4)
            }

            pub fn usdt_str(text: &str) -> Result<Self, SdkError> {
                Self::from_decimal_str(text, Currency::Usdt, CRYPTO_PRICE_SCALE)
            }

            pub const fn raw(self) -> i64 {
                self.raw
            }

            pub const fn is_none(self) -> bool {
                self.raw == $none_raw || matches!(self.currency, Currency::None)
            }

            pub const fn is_zero(self) -> bool {
                !self.is_none() && self.raw == 0
            }

            pub const fn is_positive(self) -> bool {
                !self.is_none() && self.raw > 0
            }

            pub const fn is_negative(self) -> bool {
                !self.is_none() && self.raw < 0
            }

            #[expect(
                clippy::float_arithmetic,
                reason = "Explicit SDK conversion for strategy analytics only"
            )]
            pub fn to_f64(self) -> f64 {
                self.raw as f64 / 10_f64.powi(i32::from(self.scale))
            }

            pub fn rescale(self, target_scale: u8) -> Result<Self, SdkError> {
                if self.is_none() {
                    return Err(SdkError::MissingValue);
                }
                let scaled = scale_i128_half_up(i128::from(self.raw), self.scale, target_scale)?;
                Ok(Self::from_raw(
                    checked_i64_non_none(scaled)?,
                    self.currency,
                    target_scale,
                ))
            }

            pub fn checked_add(self, rhs: Self) -> Result<Self, SdkError> {
                if self.is_none() || rhs.is_none() {
                    return Err(SdkError::MissingValue);
                }
                if self.currency != rhs.currency {
                    return Err(SdkError::CurrencyMismatch {
                        lhs: self.currency,
                        rhs: rhs.currency,
                    });
                }
                let (a, b, scale) = align_pair_i128(self.raw, self.scale, rhs.raw, rhs.scale)?;
                let sum = a.checked_add(b).ok_or(SdkError::Overflow)?;
                Ok(Self::from_raw(
                    checked_i64_non_none(sum)?,
                    self.currency,
                    scale,
                ))
            }

            pub fn checked_sub(self, rhs: Self) -> Result<Self, SdkError> {
                if self.is_none() || rhs.is_none() {
                    return Err(SdkError::MissingValue);
                }
                if self.currency != rhs.currency {
                    return Err(SdkError::CurrencyMismatch {
                        lhs: self.currency,
                        rhs: rhs.currency,
                    });
                }
                let (a, b, scale) = align_pair_i128(self.raw, self.scale, rhs.raw, rhs.scale)?;
                let diff = a.checked_sub(b).ok_or(SdkError::Overflow)?;
                Ok(Self::from_raw(
                    checked_i64_non_none(diff)?,
                    self.currency,
                    scale,
                ))
            }

            pub fn checked_cmp(self, rhs: Self) -> Result<Ordering, SdkError> {
                if self.is_none() || rhs.is_none() {
                    return Err(SdkError::MissingValue);
                }
                if self.currency != rhs.currency {
                    return Err(SdkError::CurrencyMismatch {
                        lhs: self.currency,
                        rhs: rhs.currency,
                    });
                }
                let (a, b, _) = align_pair_i128(self.raw, self.scale, rhs.raw, rhs.scale)?;
                Ok(a.cmp(&b))
            }

            pub fn checked_gt(self, rhs: Self) -> Result<bool, SdkError> {
                Ok(self.checked_cmp(rhs)? == Ordering::Greater)
            }

            pub fn checked_ge(self, rhs: Self) -> Result<bool, SdkError> {
                Ok(matches!(
                    self.checked_cmp(rhs)?,
                    Ordering::Greater | Ordering::Equal
                ))
            }

            pub fn checked_lt(self, rhs: Self) -> Result<bool, SdkError> {
                Ok(self.checked_cmp(rhs)? == Ordering::Less)
            }

            pub fn checked_le(self, rhs: Self) -> Result<bool, SdkError> {
                Ok(matches!(
                    self.checked_cmp(rhs)?,
                    Ordering::Less | Ordering::Equal
                ))
            }

            pub fn checked_mul_bps(self, bps: i64) -> Result<Self, SdkError> {
                if self.is_none() {
                    return Err(SdkError::MissingValue);
                }
                let num = i128::from(self.raw)
                    .checked_mul(i128::from(bps))
                    .ok_or(SdkError::Overflow)?;
                let scaled = div_round_half_up_i128(num, 10_000)?;
                Ok(Self::from_raw(
                    checked_i64_non_none(scaled)?,
                    self.currency,
                    self.scale,
                ))
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                if self.is_none() || other.is_none() {
                    return self.is_none() && other.is_none();
                }
                if self.currency != other.currency {
                    return false;
                }
                match align_pair_i128(self.raw, self.scale, other.raw, other.scale) {
                    Ok((a, b, _)) => a == b,
                    Err(_) => self.raw == other.raw && self.scale == other.scale,
                }
            }
        }

        impl Eq for $name {}

        impl Hash for $name {
            fn hash<H: Hasher>(&self, state: &mut H) {
                if self.is_none() {
                    Currency::None.hash(state);
                    0_i128.hash(state);
                } else {
                    self.currency.hash(state);
                    normalize_for_hash(self.raw, self.scale).hash(state);
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                if self.is_none() {
                    return f.write_str("NONE");
                }
                format_scaled_decimal(self.raw, self.scale, f)?;
                write!(f, " {}", self.currency)
            }
        }
    };
}

currency_value_type!(Price, PRICE_NONE);
currency_value_type!(Money, MONEY_NONE);

impl Price {
    pub fn round_to_tick(self, tick: Price) -> Result<Price, SdkError> {
        if self.is_none() || tick.is_none() {
            return Err(SdkError::MissingValue);
        }
        if self.currency != tick.currency {
            return Err(SdkError::CurrencyMismatch {
                lhs: self.currency,
                rhs: tick.currency,
            });
        }
        let (value, step, scale) = align_pair_i128(self.raw, self.scale, tick.raw, tick.scale)?;
        if step <= 0 {
            return Err(SdkError::DivisionByZero);
        }
        let abs_val = value.unsigned_abs();
        let abs_step = step.unsigned_abs();
        let rounded_units = abs_val
            .checked_add(abs_step / 2)
            .ok_or(SdkError::Overflow)?
            / abs_step;
        let mag = rounded_units
            .checked_mul(abs_step)
            .ok_or(SdkError::Overflow)?;
        let signed = i128::try_from(mag)
            .map_err(|_| SdkError::Overflow)?
            .checked_mul(if value < 0 { -1 } else { 1 })
            .ok_or(SdkError::Overflow)?;
        Ok(Price::from_raw(
            checked_i64_non_none(signed)?,
            self.currency,
            scale,
        ))
    }

    /// Computes signed notional `self * qty`, inheriting `self.currency` and `self.scale`.
    pub fn notional(self, qty: Qty) -> Result<Money, SdkError> {
        if self.is_none() || qty.is_none() {
            return Err(SdkError::MissingValue);
        }
        let prod = i128::from(self.raw)
            .checked_mul(i128::from(qty.raw))
            .ok_or(SdkError::Overflow)?;
        let den = pow10_i128(qty.scale).ok_or(SdkError::InvalidScale)?;
        let rounded = div_round_half_up_i128(prod, den)?;
        Ok(Money::from_raw(
            checked_i64_non_none(rounded)?,
            self.currency,
            self.scale,
        ))
    }
}

impl Money {
    /// Computes the maximum quantity affordable by `self` at `price`, floored to `step`.
    pub fn affordable_qty(self, price: Price, step: Qty) -> Result<Qty, SdkError> {
        if self.is_none() || price.is_none() || step.is_none() {
            return Err(SdkError::MissingValue);
        }
        if self.currency != price.currency {
            return Err(SdkError::CurrencyMismatch {
                lhs: self.currency,
                rhs: price.currency,
            });
        }
        if !price.is_positive() || !step.is_positive() {
            return Err(SdkError::DivisionByZero);
        }
        let (budget, px, _) = align_pair_i128(self.raw, self.scale, price.raw, price.scale)?;
        if budget <= 0 {
            return Ok(Qty::from_raw(0, step.scale));
        }
        let scale_mul = pow10_i128(step.scale).ok_or(SdkError::InvalidScale)?;
        let denom = px
            .checked_mul(i128::from(step.raw))
            .ok_or(SdkError::Overflow)?;
        let units = budget.checked_mul(scale_mul).ok_or(SdkError::Overflow)? / denom;
        let raw = units
            .checked_mul(i128::from(step.raw))
            .ok_or(SdkError::Overflow)?;
        Ok(Qty::from_raw(checked_i64_non_none(raw)?, step.scale))
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
pub struct Qty {
    raw: i64,
    pub scale: u8,
    _pad: [u8; 7],
}

impl AbiLayout for Qty {
    const FINGERPRINT: u64 = struct_layout!(Self; raw: i64, scale: u8);
}

impl Qty {
    pub const ZERO: Self = Self {
        raw: 0,
        scale: 0,
        _pad: [0; 7],
    };

    pub const NONE: Self = Self {
        raw: QTY_NONE,
        scale: 0,
        _pad: [0; 7],
    };

    pub const fn shares(count: i64) -> Self {
        Self {
            raw: count,
            scale: 0,
            _pad: [0; 7],
        }
    }

    pub const fn from_raw(raw: i64, scale: u8) -> Self {
        Self {
            raw,
            scale,
            _pad: [0; 7],
        }
    }

    pub fn from_decimal_str(text: &str, scale: u8) -> Result<Self, SdkError> {
        Ok(Self::from_raw(parse_decimal_scaled(text, scale)?, scale))
    }

    pub const fn raw(self) -> i64 {
        self.raw
    }

    pub const fn scale(self) -> u8 {
        self.scale
    }

    pub const fn is_none(self) -> bool {
        self.raw == QTY_NONE
    }

    pub const fn is_zero(self) -> bool {
        !self.is_none() && self.raw == 0
    }

    pub const fn is_positive(self) -> bool {
        !self.is_none() && self.raw > 0
    }

    pub const fn is_negative(self) -> bool {
        !self.is_none() && self.raw < 0
    }

    pub fn abs(self) -> Result<Self, SdkError> {
        if self.is_none() {
            return Err(SdkError::MissingValue);
        }
        Ok(Self::from_raw(
            self.raw.checked_abs().ok_or(SdkError::Overflow)?,
            self.scale,
        ))
    }

    pub fn checked_neg(self) -> Result<Self, SdkError> {
        if self.is_none() {
            return Err(SdkError::MissingValue);
        }
        Ok(Self::from_raw(
            checked_i64_non_none(
                i128::from(self.raw)
                    .checked_neg()
                    .ok_or(SdkError::Overflow)?,
            )?,
            self.scale,
        ))
    }

    pub fn rescale(self, target_scale: u8) -> Result<Self, SdkError> {
        if self.is_none() {
            return Err(SdkError::MissingValue);
        }
        let scaled = scale_i128_half_up(i128::from(self.raw), self.scale, target_scale)?;
        Ok(Self::from_raw(checked_i64_non_none(scaled)?, target_scale))
    }

    pub fn to_whole_shares(self) -> Result<i64, SdkError> {
        if self.is_none() {
            return Err(SdkError::MissingValue);
        }
        if self.scale == 0 {
            return Ok(self.raw);
        }
        let div = pow10_i128(self.scale).ok_or(SdkError::InvalidScale)?;
        let v = i128::from(self.raw);
        if v % div != 0 {
            return Err(SdkError::InvalidScale);
        }
        checked_i64_non_none(v / div)
    }

    pub fn checked_add(self, rhs: Self) -> Result<Self, SdkError> {
        if self.is_none() || rhs.is_none() {
            return Err(SdkError::MissingValue);
        }
        let (a, b, scale) = align_pair_i128(self.raw, self.scale, rhs.raw, rhs.scale)?;
        Ok(Self::from_raw(
            checked_i64_non_none(a.checked_add(b).ok_or(SdkError::Overflow)?)?,
            scale,
        ))
    }

    pub fn checked_sub(self, rhs: Self) -> Result<Self, SdkError> {
        if self.is_none() || rhs.is_none() {
            return Err(SdkError::MissingValue);
        }
        let (a, b, scale) = align_pair_i128(self.raw, self.scale, rhs.raw, rhs.scale)?;
        Ok(Self::from_raw(
            checked_i64_non_none(a.checked_sub(b).ok_or(SdkError::Overflow)?)?,
            scale,
        ))
    }

    pub fn checked_floor_step(self, step: Qty) -> Result<Self, SdkError> {
        if self.is_none() || step.is_none() {
            return Err(SdkError::MissingValue);
        }
        let (a, s, scale) = align_pair_i128(self.raw, self.scale, step.raw, step.scale)?;
        if s <= 0 {
            return Err(SdkError::DivisionByZero);
        }
        let floored = (a.abs() / s) * s * if a < 0 { -1 } else { 1 };
        Ok(Self::from_raw(checked_i64_non_none(floored)?, scale))
    }

    #[expect(
        clippy::float_arithmetic,
        reason = "Explicit SDK conversion for strategy analytics only"
    )]
    pub fn to_f64(self) -> f64 {
        self.raw as f64 / 10_f64.powi(i32::from(self.scale))
    }
}

impl PartialEq for Qty {
    fn eq(&self, other: &Self) -> bool {
        if self.is_none() || other.is_none() {
            return self.is_none() && other.is_none();
        }
        match align_pair_i128(self.raw, self.scale, other.raw, other.scale) {
            Ok((a, b, _)) => a == b,
            Err(_) => self.raw == other.raw && self.scale == other.scale,
        }
    }
}

impl Eq for Qty {}

impl PartialOrd for Qty {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Qty {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self.is_none(), other.is_none()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (false, false) => match align_pair_i128(self.raw, self.scale, other.raw, other.scale) {
                Ok((a, b, _)) => a.cmp(&b),
                Err(_) => (self.scale, self.raw).cmp(&(other.scale, other.raw)),
            },
        }
    }
}

impl Hash for Qty {
    fn hash<H: Hasher>(&self, state: &mut H) {
        if self.is_none() {
            i128::MIN.hash(state);
        } else {
            normalize_for_hash(self.raw, self.scale).hash(state);
        }
    }
}

impl fmt::Display for Qty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_none() {
            return f.write_str("NONE");
        }
        format_scaled_decimal(self.raw, self.scale, f)
    }
}

pub fn round_buy_qty(raw_qty: Qty, min_order_qty: Qty, order_qty_step: Qty) -> Qty {
    if raw_qty.is_none() || min_order_qty.is_none() || order_qty_step.is_none() {
        return Qty::ZERO;
    }
    let scale = raw_qty
        .scale
        .max(min_order_qty.scale)
        .max(order_qty_step.scale);
    let (Ok(q), Ok(min_q), Ok(step)) = (
        raw_qty.rescale(scale),
        min_order_qty.rescale(scale),
        order_qty_step.rescale(scale),
    ) else {
        return Qty::ZERO;
    };
    if min_q.raw < 0 || q.raw < min_q.raw || step.raw <= 0 {
        return Qty::ZERO;
    }
    Qty::from_raw(q.raw - (q.raw - min_q.raw) % step.raw, scale)
}

macro_rules! abi_structs {
    ($($(#[$struct_attr:meta])* struct $name:ident { $($(#[$attr:meta])* $field:ident: $ty:ty),+ $(,)? })+) => {
        $(
            $(#[$struct_attr])*
            #[repr(C)]
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
            pub struct $name { $($(#[$attr])* pub $field: $ty,)+ }
            impl AbiLayout for $name {
                const FINGERPRINT: u64 = struct_layout!(Self; $($field: $ty),+);
            }
        )+
    };
}

abi_structs! {
    struct SecurityFilter {
        security_type_mask: u8, exclude_st: bool, exclude_delisting: bool, exclude_suspended: bool,
        ownership_mask: u8, min_list_days: i32,
    }
    struct SecurityInfoView {
        symbol: Symbol, security_type: SecurityType, exchange: Exchange, board: Board,
        quote_currency: Currency,
        list_date: DateInt, delist_date: DateInt, tick_size: Price,
        min_order_qty: Qty, order_qty_step: Qty, settlement_cycle: SettlementCycle, fee_type: FeeType,
    }
    struct BarView {
        symbol: Symbol, trade_date: DateInt, time_ms: i64, pre_close: Price,
        open: Price, high: Price, low: Price, close: Price, volume: Qty, amount: Money,
        trade_status: TradeStatus, risk_status: RiskStatus,
        has_price_limit: bool, limit_up: Price, limit_down: Price, unit_nav: Price,
    }
    struct HistoryBar {
        trade_date: DateInt, time_ms: i64, pre_close: Price, open: Price, high: Price, low: Price, close: Price,
        volume: Qty, amount: Money, trade_status: TradeStatus, unit_nav: Price,
    }
    struct CryptoQuoteView {
        symbol: Symbol, time_ms: i64, mark_price: Price, index_price: Price,
        funding_rate_1e8: i64, open_interest: Qty,
    }
    struct IndexBarView {
        symbol: Symbol, trade_date: DateInt, pre_close: Price,
        open: Price, high: Price, low: Price, close: Price, volume: Qty, amount: Money,
    }
    struct IndustryView {
        symbol: Symbol, sector_code: [u8; 16], sector_len: u8, industry_code: [u8; 16], industry_len: u8,
    }
    struct ShareCapitalView {
        symbol: Symbol, total_shares: Qty, circulating_shares: Qty,
        total_market_cap: Money, circulating_market_cap: Money,
        prev_total_market_cap: Money, prev_circulating_market_cap: Money,
    }
    struct AccountView {
        initial_cash: Money, available_cash: Money, frozen_cash: Money, market_value: Money,
        total_equity: Money, realized_pnl: Money, unrealized_pnl: Money,
        margin_used: Money, available_margin: Money, effective_leverage_bps: i64,
        cumulative_funding: Money,
    }
    struct PositionView {
        symbol: Symbol, total_qty: Qty,
        /// 沪深股票除权日盘前已包含登记日持仓派生的送转股，当日可卖。
        /// 当日新买入的 T+1 股份须等下一交易日解锁。
        sellable_qty: Qty, today_bought_qty: Qty, frozen_sell_qty: Qty,
        avg_cost: Price, last_price: Price, market_value: Money, unrealized_pnl: Money,
    }
    struct OrderRequest {
        symbol: Symbol, side: Side, qty: Qty, order_kind: OrderKind, limit_price: Price,
        reduce_only: bool, post_only: bool,
        subportfolio_index: u8, position_side: PositionSide, position_effect: PositionEffect,
        tag: [u8; 32], tag_len: u8,
    }
    struct OrderView {
        order_id: OrderId, symbol: Symbol, side: Side, order_kind: OrderKind, limit_price: Price,
        order_qty: Qty, filled_qty: Qty, avg_fill_price: Price, status: OrderStatus,
        reject_reason: u8, reduce_only: bool, post_only: bool,
        subportfolio_index: u8, position_side: PositionSide, position_effect: PositionEffect,
        tag: [u8; 32], tag_len: u8,
    }
    struct FillView {
        order_id: OrderId, trade_date: DateInt, time_ms: i64, symbol: Symbol, side: Side, qty: Qty,
        price: Price, amount: Money, commission: Money, stamp_duty: Money, transfer_fee: Money,
        liquidity_role: LiquidityRole, realized_pnl: Money,
    }
    struct SubPortfolioView {
        index: u8, kind: SubPortfolioKind,
        initial_cash: Money, available_cash: Money, frozen_cash: Money,
        margin_used: Money, available_margin: Money, market_value: Money,
        long_notional: Money, short_notional: Money,
        total_equity: Money, realized_pnl: Money, unrealized_pnl: Money,
    }
    struct FutureInfoView {
        symbol: Symbol, product: FutureProduct, underlying_index: Symbol,
        multiplier: i32, tick_size: Price,
        list_date: DateInt, delist_date: DateInt, last_delivery_date: DateInt,
    }
    struct FutureBarView {
        symbol: Symbol, trade_date: DateInt,
        pre_close: Price, pre_settle: Price,
        open: Price, high: Price, low: Price, close: Price, settle: Price,
        volume: Qty, amount: Money, open_interest: Qty,
        limit_up: Price, limit_down: Price,
    }
    /// 中金所金融期货单方向持仓视图（按当日无负债盯市制度维护）。
    ///
    /// # 盘前与盘后阶段语义差异
    ///
    /// - **`on_before_trading` / `on_bar_open`（盘前与开盘）**：当日尚未执行盘后盯市结算，
    ///   `pre_settle` 与 `last_price` 均为**昨日结算价 $S_{T-1}$**，`yesterday_qty` 为昨日结转持仓，
    ///   `today_qty == 0`，`unrealized_pnl == 0`。
    /// - **`on_bar_close` / `on_after_trading`（收盘与盘后）**：引擎已在回调前完成当日撮合与
    ///   当日无负债盯市结算（`settle_eod`），因此 `pre_settle` 与 `last_price` 均已原地结转为
    ///   **当日结算价 $S_T$**（取自 `FutureDailyBar::settle`，若行情源缺失结算价则入库时已回退为当日 `close`），
    ///   当日新开仓已滚转并入 `yesterday_qty`（`today_qty == 0`），且 `unrealized_pnl == 0`
    ///   （当日盯市盈亏已结转入 `available_cash` 与 `realized_pnl`）。
    ///
    /// > **提示**：若在 `on_bar_close` 或 `on_after_trading` 中需要读取交易日 $T$ 的
    /// > 真实**昨日结算价 $S_{T-1}$** 或 **当日收盘价 $C_T$**，请直接调用
    /// > `ctx.future_bar(symbol)` 读取 `FutureBarView::pre_settle` / `close` / `settle`。
    struct FuturePositionView {
        subportfolio_index: u8, symbol: Symbol, side: PositionSide,
        total_qty: Qty,
        /// 昨仓手数。`on_bar_close` / `on_after_trading` 阶段已包含当日新开仓结转后的全部持仓。
        yesterday_qty: Qty,
        /// 今仓手数。盘前/开盘与盘后（`settle_eod` 结转后）均为 `0`。
        today_qty: Qty,
        multiplier: i32,
        /// 全量持仓加权开仓均价（不含开仓手续费，跨日盯市不重置）。
        avg_open_price: Price,
        /// 昨仓盯市结算基准价：
        /// - `on_before_trading` / `on_bar_open` 返回**昨日结算价 $S_{T-1}$**；
        /// - `on_bar_close` / `on_after_trading` 因已完成当日无负债盯市结算（`settle_eod`），
        ///   已原地结转为**当日结算价 $S_T$**（即次日盯市基准价；数据源缺 `settle` 时入库已回退为当日 `close`）。
        /// - 盘后如需读取昨日结算价 $S_{T-1}$，请使用 `let y = ctx.future_bar(symbol).ok_or("missing bar")?.pre_settle;`。
        pre_settle: Price,
        /// 最新持仓估值参考价：盘前/开盘为昨日结算价 $S_{T-1}$，盘后（`settle_eod` 后）为当日结算价 $S_T$。
        last_price: Price,
        notional_value: Money, margin_used: Money,
        /// 相对当日盯市基准的未实现盈亏；盘前/开盘与盘后（`settle_eod` 结转后）均为 `0`。
        unrealized_pnl: Money,
    }
}

impl FutureInfoView {
    /// Returns `Some(underlying_index)` for equity index futures, or `None` when
    /// `underlying_index == Symbol::NONE` (physical-basket treasury bond futures).
    pub const fn underlying_index_opt(&self) -> Option<Symbol> {
        if self.underlying_index.is_none() {
            None
        } else {
            Some(self.underlying_index)
        }
    }
}

impl SecurityFilter {
    pub const fn all_tradable() -> Self {
        Self {
            security_type_mask: SecurityType::Stock as u8
                | SecurityType::Etf as u8
                | SecurityType::CryptoSpot as u8
                | SecurityType::CryptoPerp as u8,
            exclude_st: false,
            exclude_delisting: true,
            exclude_suspended: true,
            ownership_mask: 0,
            min_list_days: 0,
        }
    }

    pub const fn stocks_only() -> Self {
        Self {
            security_type_mask: SecurityType::Stock as u8,
            ..Self::all_tradable()
        }
    }

    pub const fn etfs_only() -> Self {
        Self {
            security_type_mask: SecurityType::Etf as u8,
            ..Self::all_tradable()
        }
    }

    pub const fn crypto_all() -> Self {
        Self {
            security_type_mask: SecurityType::CryptoSpot as u8 | SecurityType::CryptoPerp as u8,
            exclude_st: false,
            exclude_delisting: false,
            exclude_suspended: true,
            ownership_mask: 0,
            min_list_days: 0,
        }
    }

    pub const fn with_ownership_mask(mut self, ownership_mask: u8) -> Self {
        self.ownership_mask = ownership_mask;
        self
    }

    pub const fn crypto_spot_only() -> Self {
        Self {
            security_type_mask: SecurityType::CryptoSpot as u8,
            ..Self::crypto_all()
        }
    }

    pub const fn crypto_perp_only() -> Self {
        Self {
            security_type_mask: SecurityType::CryptoPerp as u8,
            ..Self::crypto_all()
        }
    }
}

impl Default for SecurityFilter {
    fn default() -> Self {
        Self::all_tradable()
    }
}

impl AccountView {
    pub const fn equity(self) -> Money {
        self.total_equity
    }
}

impl CryptoQuoteView {
    #[expect(
        clippy::float_arithmetic,
        reason = "Explicit SDK conversion for strategy analytics only"
    )]
    pub fn funding_rate_opt(&self) -> Option<f64> {
        (self.funding_rate_1e8 != RATE_NONE).then_some(self.funding_rate_1e8 as f64 / 1e8)
    }

    pub const fn open_interest_opt(&self) -> Option<Qty> {
        if self.open_interest.is_none() {
            None
        } else {
            Some(self.open_interest)
        }
    }
}

macro_rules! bar_accessors {
    ($($method:ident: $field:ident -> $ty:ty;)*) => {
        impl BarView {
            $(pub const fn $method(&self) -> Option<$ty> {
                if self.$field.is_none() {
                    None
                } else {
                    Some(self.$field)
                }
            })*
        }
    };
}

bar_accessors! {
    pre_close_opt: pre_close -> Price;
    open_opt: open -> Price;
    high_opt: high -> Price;
    low_opt: low -> Price;
    close_opt: close -> Price;
    volume_opt: volume -> Qty;
    amount_opt: amount -> Money;
    limit_up_opt: limit_up -> Price;
    limit_down_opt: limit_down -> Price;
}

impl HistoryBar {
    pub const fn unit_nav_opt(self) -> Option<Price> {
        if self.unit_nav.is_none() {
            None
        } else {
            Some(self.unit_nav)
        }
    }
}

impl BarView {
    pub const fn unit_nav_opt(self) -> Option<Price> {
        if self.unit_nav.is_none() {
            None
        } else {
            Some(self.unit_nav)
        }
    }

    pub const fn ref_price(&self) -> Option<Price> {
        if let Some(p) = self.close_opt() {
            Some(p)
        } else if let Some(p) = self.open_opt() {
            Some(p)
        } else {
            self.pre_close_opt()
        }
    }
}

impl IndustryView {
    pub fn sector_str(&self) -> &str {
        read_prefix(&self.sector_code, self.sector_len)
    }

    pub fn industry_str(&self) -> &str {
        read_prefix(&self.industry_code, self.industry_len)
    }
}

impl OrderRequest {
    pub const fn new(symbol: Symbol, side: Side, qty: Qty, order_type: OrderType) -> Self {
        let (order_kind, limit_price) = match order_type {
            OrderType::Market => (OrderKind::Market, Price::NONE),
            OrderType::Limit { price } => (OrderKind::Limit, price),
            OrderType::StopMarket { trigger_price } => (OrderKind::StopMarket, trigger_price),
        };
        Self {
            symbol,
            side,
            qty,
            order_kind,
            limit_price,
            reduce_only: false,
            post_only: false,
            subportfolio_index: 0,
            position_side: PositionSide::Long,
            position_effect: PositionEffect::Auto,
            tag: [0; 32],
            tag_len: 0,
        }
    }

    pub const fn with_subportfolio(mut self, subportfolio_index: u8) -> Self {
        self.subportfolio_index = subportfolio_index;
        self
    }

    pub const fn future_open(
        symbol: Symbol,
        position_side: PositionSide,
        lots: i64,
        order_type: OrderType,
    ) -> Self {
        let side = match position_side {
            PositionSide::Long => Side::Buy,
            PositionSide::Short => Side::Sell,
        };
        let mut req = Self::new(symbol, side, Qty::shares(lots), order_type);
        req.position_side = position_side;
        req.position_effect = PositionEffect::Open;
        req
    }

    pub const fn future_close(
        symbol: Symbol,
        position_side: PositionSide,
        lots: i64,
        order_type: OrderType,
    ) -> Self {
        Self::future_close_with_effect(
            symbol,
            position_side,
            PositionEffect::Close,
            lots,
            order_type,
        )
    }

    pub const fn future_close_today(
        symbol: Symbol,
        position_side: PositionSide,
        lots: i64,
        order_type: OrderType,
    ) -> Self {
        Self::future_close_with_effect(
            symbol,
            position_side,
            PositionEffect::CloseToday,
            lots,
            order_type,
        )
    }

    pub const fn future_close_yesterday(
        symbol: Symbol,
        position_side: PositionSide,
        lots: i64,
        order_type: OrderType,
    ) -> Self {
        Self::future_close_with_effect(
            symbol,
            position_side,
            PositionEffect::CloseYesterday,
            lots,
            order_type,
        )
    }

    const fn future_close_with_effect(
        symbol: Symbol,
        position_side: PositionSide,
        effect: PositionEffect,
        lots: i64,
        order_type: OrderType,
    ) -> Self {
        let side = match position_side {
            PositionSide::Long => Side::Sell,
            PositionSide::Short => Side::Buy,
        };
        let mut req = Self::new(symbol, side, Qty::shares(lots), order_type);
        req.position_side = position_side;
        req.position_effect = effect;
        req
    }

    pub const fn with_reduce_only(mut self, reduce_only: bool) -> Self {
        self.reduce_only = reduce_only;
        self
    }

    pub const fn with_post_only(mut self, post_only: bool) -> Self {
        self.post_only = post_only;
        self
    }

    pub fn with_tag(mut self, tag: &str) -> Self {
        self.tag = [0; 32];
        self.tag_len = write_prefix(&mut self.tag, tag) as u8;
        self
    }

    pub fn tag_str(&self) -> &str {
        read_prefix(&self.tag, self.tag_len)
    }
}

/// 策略参数元数据，由 `#[derive(StrategyParams)]` 单一数据源生成。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParamSpec {
    pub key: String,
    pub default_value: String,
    pub description: String,
    pub value_type: Option<String>,
    pub range: Option<String>,
    pub choices: Option<Vec<String>>,
}

fn push_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// 将参数规格编码为紧凑 JSON（SDK 保持零外部依赖）。
pub fn encode_param_specs_json(specs: &[ParamSpec]) -> String {
    let mut out = String::from("[");
    for (idx, spec) in specs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"key\":");
        push_json_string(&mut out, &spec.key);
        out.push_str(",\"default_value\":");
        push_json_string(&mut out, &spec.default_value);
        out.push_str(",\"description\":");
        push_json_string(&mut out, &spec.description);
        if let Some(vt) = &spec.value_type {
            out.push_str(",\"value_type\":");
            push_json_string(&mut out, vt);
        }
        if let Some(range) = &spec.range {
            out.push_str(",\"range\":");
            push_json_string(&mut out, range);
        }
        if let Some(choices) = &spec.choices {
            out.push_str(",\"choices\":[");
            for (ci, choice) in choices.iter().enumerate() {
                if ci > 0 {
                    out.push(',');
                }
                push_json_string(&mut out, choice);
            }
            out.push(']');
        }
        out.push('}');
    }
    out.push(']');
    out
}

/// 跨阶段共享的只读行情状态与涨跌停视图（不包含任何当日未来价格字段）。
pub trait BarStatusView {
    fn symbol(&self) -> Symbol;
    fn trade_date(&self) -> DateInt;
    fn time_ms(&self) -> i64;
    fn pre_close(&self) -> Price;
    fn pre_close_opt(&self) -> Option<Price>;
    fn trade_status(&self) -> TradeStatus;
    fn risk_status(&self) -> RiskStatus;
    fn has_price_limit(&self) -> bool;
    fn limit_up(&self) -> Price;
    fn limit_up_opt(&self) -> Option<Price>;
    fn limit_down(&self) -> Price;
    fn limit_down_opt(&self) -> Option<Price>;
}

impl BarStatusView for BarView {
    fn symbol(&self) -> Symbol {
        self.symbol
    }
    fn trade_date(&self) -> DateInt {
        self.trade_date
    }
    fn time_ms(&self) -> i64 {
        self.time_ms
    }
    fn pre_close(&self) -> Price {
        self.pre_close
    }
    fn pre_close_opt(&self) -> Option<Price> {
        self.pre_close_opt()
    }
    fn trade_status(&self) -> TradeStatus {
        self.trade_status
    }
    fn risk_status(&self) -> RiskStatus {
        self.risk_status
    }
    fn has_price_limit(&self) -> bool {
        self.has_price_limit
    }
    fn limit_up(&self) -> Price {
        self.limit_up
    }
    fn limit_up_opt(&self) -> Option<Price> {
        self.limit_up_opt()
    }
    fn limit_down(&self) -> Price {
        self.limit_down
    }
    fn limit_down_opt(&self) -> Option<Price> {
        self.limit_down_opt()
    }
}

/// 盘前行情视图：编译器阻断 `open` / `high` / `low` / `close` / `volume` / `amount` / `unit_nav` 读取。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreOpenBarView(BarView);

impl PreOpenBarView {
    pub(crate) const fn from_bar(bar: BarView) -> Self {
        Self(bar)
    }
}

impl From<BarView> for PreOpenBarView {
    fn from(bar: BarView) -> Self {
        Self(bar)
    }
}

impl BarStatusView for PreOpenBarView {
    fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    fn time_ms(&self) -> i64 {
        self.0.time_ms
    }
    fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    fn pre_close_opt(&self) -> Option<Price> {
        self.0.pre_close_opt()
    }
    fn trade_status(&self) -> TradeStatus {
        self.0.trade_status
    }
    fn risk_status(&self) -> RiskStatus {
        self.0.risk_status
    }
    fn has_price_limit(&self) -> bool {
        self.0.has_price_limit
    }
    fn limit_up(&self) -> Price {
        self.0.limit_up
    }
    fn limit_up_opt(&self) -> Option<Price> {
        self.0.limit_up_opt()
    }
    fn limit_down(&self) -> Price {
        self.0.limit_down
    }
    fn limit_down_opt(&self) -> Option<Price> {
        self.0.limit_down_opt()
    }
}

/// 开盘行情视图：开放 `pre_close` 与当日 `open`，阻断 `high` / `low` / `close` / `volume` / `amount` / `unit_nav`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarOpenView(BarView);

impl BarOpenView {
    pub(crate) const fn from_bar(bar: BarView) -> Self {
        Self(bar)
    }
    pub const fn open(&self) -> Price {
        self.0.open
    }
    pub const fn open_opt(&self) -> Option<Price> {
        self.0.open_opt()
    }
}

impl From<BarView> for BarOpenView {
    fn from(bar: BarView) -> Self {
        Self(bar)
    }
}

impl BarStatusView for BarOpenView {
    fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    fn time_ms(&self) -> i64 {
        self.0.time_ms
    }
    fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    fn pre_close_opt(&self) -> Option<Price> {
        self.0.pre_close_opt()
    }
    fn trade_status(&self) -> TradeStatus {
        self.0.trade_status
    }
    fn risk_status(&self) -> RiskStatus {
        self.0.risk_status
    }
    fn has_price_limit(&self) -> bool {
        self.0.has_price_limit
    }
    fn limit_up(&self) -> Price {
        self.0.limit_up
    }
    fn limit_up_opt(&self) -> Option<Price> {
        self.0.limit_up_opt()
    }
    fn limit_down(&self) -> Price {
        self.0.limit_down
    }
    fn limit_down_opt(&self) -> Option<Price> {
        self.0.limit_down_opt()
    }
}

/// 零拷贝受限行情切片包装器。
#[derive(Debug, Clone, Copy)]
pub struct BarViewSlice<'a, V> {
    raw: &'a [BarView],
    _marker: std::marker::PhantomData<V>,
}

impl<'a, V: From<BarView> + Copy + 'a> BarViewSlice<'a, V> {
    pub(crate) const fn new(raw: &'a [BarView]) -> Self {
        Self {
            raw,
            _marker: std::marker::PhantomData,
        }
    }
    pub const fn len(&self) -> usize {
        self.raw.len()
    }
    pub const fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }
    pub fn get(&self, index: usize) -> Option<V> {
        self.raw.get(index).copied().map(V::from)
    }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = V> + 'a {
        self.raw.iter().copied().map(V::from)
    }
}

impl<'a, V: From<BarView> + Copy + 'a> IntoIterator for BarViewSlice<'a, V> {
    type Item = V;
    type IntoIter =
        std::iter::Map<std::iter::Copied<std::slice::Iter<'a, BarView>>, fn(BarView) -> V>;

    fn into_iter(self) -> Self::IntoIter {
        self.raw.iter().copied().map(V::from)
    }
}

/// 盘前/开盘股本与无前视前收盘市值视图（阻断当日收盘市值 `total_market_cap` / `circulating_market_cap`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreOpenShareCapitalView(ShareCapitalView);

impl PreOpenShareCapitalView {
    pub(crate) const fn from_view(view: ShareCapitalView) -> Self {
        Self(view)
    }
    pub const fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    pub const fn total_shares(&self) -> Qty {
        self.0.total_shares
    }
    pub const fn circulating_shares(&self) -> Qty {
        self.0.circulating_shares
    }
    pub const fn prev_total_market_cap(&self) -> Money {
        self.0.prev_total_market_cap
    }
    pub const fn prev_circulating_market_cap(&self) -> Money {
        self.0.prev_circulating_market_cap
    }
    pub const fn prev_total_market_cap_opt(&self) -> Option<Money> {
        if self.0.prev_total_market_cap.is_none() {
            None
        } else {
            Some(self.0.prev_total_market_cap)
        }
    }
    pub const fn prev_circulating_market_cap_opt(&self) -> Option<Money> {
        if self.0.prev_circulating_market_cap.is_none() {
            None
        } else {
            Some(self.0.prev_circulating_market_cap)
        }
    }
}

/// 盘前指数视图（仅暴露 `pre_close`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreOpenIndexBarView(IndexBarView);

impl PreOpenIndexBarView {
    pub(crate) const fn from_view(view: IndexBarView) -> Self {
        Self(view)
    }
    pub const fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    pub const fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    pub const fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    pub const fn pre_close_opt(&self) -> Option<Price> {
        if self.0.pre_close.is_none() {
            None
        } else {
            Some(self.0.pre_close)
        }
    }
}

/// 开盘指数视图（暴露 `pre_close` 与 `open`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexBarOpenView(IndexBarView);

impl IndexBarOpenView {
    pub(crate) const fn from_view(view: IndexBarView) -> Self {
        Self(view)
    }
    pub const fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    pub const fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    pub const fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    pub const fn pre_close_opt(&self) -> Option<Price> {
        if self.0.pre_close.is_none() {
            None
        } else {
            Some(self.0.pre_close)
        }
    }
    pub const fn open(&self) -> Price {
        self.0.open
    }
    pub const fn open_opt(&self) -> Option<Price> {
        if self.0.open.is_none() {
            None
        } else {
            Some(self.0.open)
        }
    }
}

macro_rules! opt_accessor {
    ($method:ident: $field:ident -> $ty:ty) => {
        pub const fn $method(&self) -> Option<$ty> {
            if self.$field.is_none() {
                None
            } else {
                Some(self.$field)
            }
        }
    };
}

impl FutureBarView {
    opt_accessor!(pre_close_opt: pre_close -> Price);
    opt_accessor!(pre_settle_opt: pre_settle -> Price);
    opt_accessor!(open_opt: open -> Price);
    opt_accessor!(high_opt: high -> Price);
    opt_accessor!(low_opt: low -> Price);
    opt_accessor!(close_opt: close -> Price);
    opt_accessor!(settle_opt: settle -> Price);
    opt_accessor!(volume_opt: volume -> Qty);
    opt_accessor!(amount_opt: amount -> Money);
    opt_accessor!(open_interest_opt: open_interest -> Qty);
    opt_accessor!(limit_up_opt: limit_up -> Price);
    opt_accessor!(limit_down_opt: limit_down -> Price);

    pub const fn ref_price(&self) -> Option<Price> {
        if let Some(p) = self.settle_opt() {
            Some(p)
        } else if let Some(p) = self.close_opt() {
            Some(p)
        } else if let Some(p) = self.open_opt() {
            Some(p)
        } else {
            self.pre_settle_opt()
        }
    }
}

/// 盘前股指期货视图：阻断 `open/high/low/close/settle/volume/amount/open_interest` 读取。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreOpenFutureBarView(FutureBarView);

impl PreOpenFutureBarView {
    pub(crate) const fn from_view(view: FutureBarView) -> Self {
        Self(view)
    }
    pub const fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    pub const fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    pub const fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    pub const fn pre_close_opt(&self) -> Option<Price> {
        self.0.pre_close_opt()
    }
    pub const fn pre_settle(&self) -> Price {
        self.0.pre_settle
    }
    pub const fn pre_settle_opt(&self) -> Option<Price> {
        self.0.pre_settle_opt()
    }
    pub const fn limit_up(&self) -> Price {
        self.0.limit_up
    }
    pub const fn limit_up_opt(&self) -> Option<Price> {
        self.0.limit_up_opt()
    }
    pub const fn limit_down(&self) -> Price {
        self.0.limit_down
    }
    pub const fn limit_down_opt(&self) -> Option<Price> {
        self.0.limit_down_opt()
    }
}

/// 开盘股指期货视图：开放 `pre_close / pre_settle / open / limit_up / limit_down`。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FutureBarOpenView(FutureBarView);

impl FutureBarOpenView {
    pub(crate) const fn from_view(view: FutureBarView) -> Self {
        Self(view)
    }
    pub const fn symbol(&self) -> Symbol {
        self.0.symbol
    }
    pub const fn trade_date(&self) -> DateInt {
        self.0.trade_date
    }
    pub const fn pre_close(&self) -> Price {
        self.0.pre_close
    }
    pub const fn pre_close_opt(&self) -> Option<Price> {
        self.0.pre_close_opt()
    }
    pub const fn pre_settle(&self) -> Price {
        self.0.pre_settle
    }
    pub const fn pre_settle_opt(&self) -> Option<Price> {
        self.0.pre_settle_opt()
    }
    pub const fn open(&self) -> Price {
        self.0.open
    }
    pub const fn open_opt(&self) -> Option<Price> {
        self.0.open_opt()
    }
    pub const fn limit_up(&self) -> Price {
        self.0.limit_up
    }
    pub const fn limit_up_opt(&self) -> Option<Price> {
        self.0.limit_up_opt()
    }
    pub const fn limit_down(&self) -> Price {
        self.0.limit_down
    }
    pub const fn limit_down_opt(&self) -> Option<Price> {
        self.0.limit_down_opt()
    }
}
