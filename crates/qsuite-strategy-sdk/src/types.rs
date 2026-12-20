use crate::ffi::{AbiLayout, hash_bytes, hash_numbers, struct_layout, type_layout};
use std::{fmt, str};

pub const ABI_VERSION: u32 = 2;
pub const PRICE_SCALE_FACTOR: i64 = 10_000;
pub const PRICE_NONE: i64 = i64::MIN;
pub const MONEY_NONE: i64 = i64::MIN;
pub const QTY_NONE: Qty = i64::MIN;
pub const DATE_NONE: i32 = i32::MIN;
pub type Qty = i64;
pub type OrderId = u64;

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
    pub bytes: [u8; 12],
    pub len: u8,
}
impl AbiLayout for Symbol {
    const FINGERPRINT: u64 = struct_layout!(Self; bytes: [u8; 12], len: u8);
}
impl Symbol {
    #[expect(clippy::should_implement_trait)]
    pub fn from_str(text: &str) -> Self {
        Self::parse(text).expect("invalid symbol")
    }
    pub fn parse(text: &str) -> Option<Self> {
        let mut bytes = [0; 12];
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

macro_rules! fixed_point {
    ($name:ident, $none:expr) => {
        #[repr(C)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(pub i64);
        impl AbiLayout for $name {
            const FINGERPRINT: u64 = struct_layout!(Self; 0: i64);
        }
        impl $name {
            pub const fn from_raw(value: i64) -> Self {
                Self(value)
            }
            pub const fn raw(self) -> i64 {
                self.0
            }
            pub const fn is_none(self) -> bool {
                self.0 == $none
            }
            pub fn from_yuan(yuan: i64) -> Self {
                Self(yuan.checked_mul(PRICE_SCALE_FACTOR).unwrap_or($none))
            }
            #[expect(
                clippy::float_arithmetic,
                reason = "Explicit SDK conversion for strategy analytics only"
            )]
            pub fn to_f64(self) -> f64 {
                self.0 as f64 / PRICE_SCALE_FACTOR as f64
            }
            pub fn round_to_tick(self, tick: Price) -> Price {
                if self.is_none() || tick.0 <= 0 {
                    return Price(PRICE_NONE);
                }
                let (value, step) = (i128::from(self.0), i128::from(tick.0));
                let magnitude = (value.abs() + step / 2) / step * step;
                Price(i64::try_from(value.signum() * magnitude).unwrap_or(PRICE_NONE))
            }
        }
    };
}
fixed_point!(Price, PRICE_NONE);
fixed_point!(Money, MONEY_NONE);

pub fn round_buy_qty(raw_qty: Qty, min_order_qty: Qty, order_qty_step: Qty) -> Qty {
    if min_order_qty < 0 || raw_qty < min_order_qty || order_qty_step <= 0 {
        return 0;
    }
    raw_qty - (raw_qty - min_order_qty) % order_qty_step
}

macro_rules! abi_enums {
    ($(enum $name:ident { $($variant:ident = $value:literal),+ $(,)? })+) => {
        $(
            #[repr(u8)]
            #[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    enum TradingPhase {
        Init = 0, BeforeTrading = 1, OnBarOpen = 2, OnBarClose = 3, AfterTrading = 4, Finish = 5,
    }
    enum AdjustMode { Forward = 0, Raw = 1 }
    enum Side { Buy = 0, Sell = 1 }
    enum OrderKind { Market = 0, Limit = 1 }
    enum OrderStatus { Pending = 0, PartiallyFilled = 1, Filled = 2, Cancelled = 3, Rejected = 4 }
    enum RejectReason {
        None = 0, NotListedOrDelisted = 1, Suspended = 2, InvalidLotSize = 3,
        InsufficientSellableQty = 4, InsufficientCash = 5, LimitUpBlocked = 6,
        LimitDownBlocked = 7, PriceOutOfLimit = 8, ZeroVolume = 9, InvalidPhase = 10,
    }
    enum LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 }
    enum SecurityType { Stock = 1, Etf = 2, Index = 3 }
    enum Exchange { Sse = 1, Szse = 2 }
    enum Board { Main = 1, ChiNext = 2, Star = 3, Etf = 4, Index = 5 }
    enum SettlementCycle { T0 = 0, T1 = 1 }
    enum FeeType { Stock = 1, Etf = 2, MoneyMarketEtf = 3 }
    enum TradeStatus { Trading = 1, Suspended = 2 }
    enum RiskStatus { Normal = 0, St = 1, Delisting = 2 }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderType {
    Market,
    Limit { price: Price },
}

macro_rules! abi_structs {
    ($(struct $name:ident { $($(#[$attr:meta])* $field:ident: $ty:ty),+ $(,)? })+) => {
        $(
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
        min_list_days: i32,
    }
    struct SecurityInfoView {
        symbol: Symbol, security_type: SecurityType, exchange: Exchange, board: Board,
        list_date: DateInt, delist_date: DateInt, tick_size: Price,
        min_order_qty: Qty, order_qty_step: Qty, settlement_cycle: SettlementCycle, fee_type: FeeType,
    }
    struct BarView {
        symbol: Symbol, trade_date: DateInt, pre_close: Price,
        open: Price, high: Price, low: Price, close: Price, volume: Qty, amount: Money,
        trade_status: TradeStatus, risk_status: RiskStatus,
        has_price_limit: bool, limit_up: Price, limit_down: Price, unit_nav: Price,
    }
    struct HistoryBar {
        trade_date: DateInt, pre_close: Price, open: Price, high: Price, low: Price, close: Price,
        volume: Qty, amount: Money, trade_status: TradeStatus, unit_nav: Price,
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
    }
    struct AccountView {
        initial_cash: Money, available_cash: Money, frozen_cash: Money, market_value: Money,
        total_equity: Money, realized_pnl: Money, unrealized_pnl: Money,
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
        tag: [u8; 32], tag_len: u8,
    }
    struct OrderView {
        order_id: OrderId, symbol: Symbol, side: Side, order_kind: OrderKind, limit_price: Price,
        order_qty: Qty, filled_qty: Qty, avg_fill_price: Price, status: OrderStatus,
        reject_reason: u8, tag: [u8; 32], tag_len: u8,
    }
    struct FillView {
        order_id: OrderId, trade_date: DateInt, symbol: Symbol, side: Side, qty: Qty,
        price: Price, amount: Money, commission: Money, stamp_duty: Money, transfer_fee: Money,
    }
}

impl SecurityFilter {
    pub const fn all_tradable() -> Self {
        Self {
            security_type_mask: SecurityType::Stock as u8 | SecurityType::Etf as u8,
            exclude_st: false,
            exclude_delisting: true,
            exclude_suspended: true,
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
}
impl Default for SecurityFilter {
    fn default() -> Self {
        Self::all_tradable()
    }
}

macro_rules! bar_accessors {
    ($($method:ident: $field:ident -> $ty:ty, $raw:expr, $none:expr;)*) => {
        impl BarView {
            $(pub fn $method(&self) -> Option<$ty> {
                ($raw(self.$field) != $none).then_some(self.$field)
            })*
        }
    };
}
bar_accessors! {
    pre_close_opt: pre_close -> Price, Price::raw, PRICE_NONE;
    open_opt: open -> Price, Price::raw, PRICE_NONE;
    high_opt: high -> Price, Price::raw, PRICE_NONE;
    low_opt: low -> Price, Price::raw, PRICE_NONE;
    close_opt: close -> Price, Price::raw, PRICE_NONE;
    volume_opt: volume -> Qty, std::convert::identity, QTY_NONE;
    amount_opt: amount -> Money, Money::raw, MONEY_NONE;
    limit_up_opt: limit_up -> Price, Price::raw, PRICE_NONE;
    limit_down_opt: limit_down -> Price, Price::raw, PRICE_NONE;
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

    pub fn ref_price(&self) -> Option<Price> {
        self.close_opt()
            .or_else(|| self.open_opt())
            .or_else(|| self.pre_close_opt())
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
            OrderType::Market => (OrderKind::Market, Price(PRICE_NONE)),
            OrderType::Limit { price } => (OrderKind::Limit, price),
        };
        Self {
            symbol,
            side,
            qty,
            order_kind,
            limit_price,
            tag: [0; 32],
            tag_len: 0,
        }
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
