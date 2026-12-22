//! CFFEX equity index futures domain types (`IF`, `IH`, `IC`, `IM`).

use std::fmt;
use std::str::FromStr;

use rust_decimal::RoundingStrategy;

use crate::{CoreError, Decimal, Exchange, PRICE_SCALE, SecurityId, TradeDate};

/// Supported CFFEX equity index futures products (aligned with JoinQuant `.CCFX` codes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FutureProduct {
    /// CSI 300 index futures (`IF`).
    If,
    /// SSE 50 index futures (`IH`).
    Ih,
    /// CSI 500 index futures (`IC`).
    Ic,
    /// CSI 1000 index futures (`IM`).
    Im,
}

impl FutureProduct {
    pub const ALL: [Self; 4] = [Self::If, Self::Ih, Self::Ic, Self::Im];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::If => "IF",
            Self::Ih => "IH",
            Self::Ic => "IC",
            Self::Im => "IM",
        }
    }

    pub const fn as_parquet_str(self) -> &'static str {
        self.as_str()
    }

    pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
        Self::from_str(s)
    }

    /// Underlying cash equity index tracked by this futures product.
    pub fn underlying_index(self) -> SecurityId {
        match self {
            Self::If => SecurityId::parse("000300.SH").expect("valid index id"),
            Self::Ih => SecurityId::parse("000016.SH").expect("valid index id"),
            Self::Ic => SecurityId::parse("000905.SH").expect("valid index id"),
            Self::Im => SecurityId::parse("000852.SH").expect("valid index id"),
        }
    }

    /// Standard CFFEX contract multiplier (CNY per index point).
    pub const fn default_multiplier(self) -> i32 {
        match self {
            Self::If | Self::Ih => 300,
            Self::Ic | Self::Im => 200,
        }
    }

    /// Standard CFFEX minimum price movement (0.2 index points).
    pub const fn default_tick_size(self) -> Decimal {
        Decimal::from_parts(2, 0, 0, false, 1)
    }

    /// Tushare Pro continuous main-contract code for `fut_mapping`.
    pub const fn tushare_continuous_code(self) -> &'static str {
        match self {
            Self::If => "IF.CFX",
            Self::Ih => "IH.CFX",
            Self::Ic => "IC.CFX",
            Self::Im => "IM.CFX",
        }
    }

    /// First trading date on CFFEX.
    pub fn launch_date(self) -> TradeDate {
        match self {
            Self::If => TradeDate::from_ymd(2010, 4, 16).expect("valid launch date"),
            Self::Ih | Self::Ic => TradeDate::from_ymd(2015, 4, 16).expect("valid launch date"),
            Self::Im => TradeDate::from_ymd(2022, 7, 22).expect("valid launch date"),
        }
    }
}

impl fmt::Display for FutureProduct {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for FutureProduct {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "IF" => Ok(Self::If),
            "IH" => Ok(Self::Ih),
            "IC" => Ok(Self::Ic),
            "IM" => Ok(Self::Im),
            _ => Err(CoreError::InvalidEnumValue {
                kind: "FutureProduct",
                value: s.to_owned(),
            }),
        }
    }
}

/// Canonical CFFEX index futures contract identifier (`<PRODUCT><YYMM>.CCFX`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FutureContractId {
    product: FutureProduct,
    yymm: [u8; 4],
}

impl FutureContractId {
    /// Constructs a validated contract id from product and 4-digit `YYMM` delivery code.
    pub fn new(product: FutureProduct, yymm: &str) -> Result<Self, CoreError> {
        let Ok(bytes) = <[u8; 4]>::try_from(yymm.as_bytes()) else {
            return Err(CoreError::InvalidFuture(format!(
                "invalid contract month in {product}{yymm}"
            )));
        };
        if !bytes.iter().all(u8::is_ascii_digit) {
            return Err(CoreError::InvalidFuture(format!(
                "non-digit contract month in {product}{yymm}"
            )));
        }
        let month = (bytes[2] - b'0') * 10 + (bytes[3] - b'0');
        if !(1..=12).contains(&month) {
            return Err(CoreError::InvalidFuture(format!(
                "month out of range in {product}{yymm}"
            )));
        }
        Ok(Self {
            product,
            yymm: bytes,
        })
    }

    fn parse_stem(stem: &str, raw: &str) -> Result<Self, CoreError> {
        if stem.len() != 6 {
            return Err(CoreError::InvalidFuture(raw.to_owned()));
        }
        let product = FutureProduct::from_str(&stem[..2])
            .map_err(|_| CoreError::InvalidFuture(raw.to_owned()))?;
        Self::new(product, &stem[2..]).map_err(|_| CoreError::InvalidFuture(raw.to_owned()))
    }

    /// Parses canonical `<PRODUCT><YYMM>.CCFX` format (e.g. `"IF2406.CCFX"`).
    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let Some((stem, suffix)) = s.split_once('.') else {
            return Err(CoreError::InvalidFuture(s.to_owned()));
        };
        if suffix != Exchange::Cffex.market_suffix() {
            return Err(CoreError::InvalidFuture(s.to_owned()));
        }
        Self::parse_stem(stem, s)
    }

    /// Parses Tushare `.CFX` contract codes (e.g. `"IF2406.CFX"` -> `"IF2406.CCFX"`).
    /// Rejects continuous codes (e.g. `"IF.CFX"`, `"IFL.CFX"`, `"IFL1.CFX"`) and non-equity futures.
    pub fn from_tushare(ts_code: &str) -> Result<Self, CoreError> {
        let Some((stem, suffix)) = ts_code.split_once('.') else {
            return Err(CoreError::InvalidFuture(ts_code.to_owned()));
        };
        if suffix != "CFX" {
            return Err(CoreError::InvalidFuture(ts_code.to_owned()));
        }
        Self::parse_stem(stem, ts_code)
    }

    pub const fn product(self) -> FutureProduct {
        self.product
    }

    pub fn yymm(&self) -> &str {
        std::str::from_utf8(&self.yymm).expect("FutureContractId yymm is ASCII digits")
    }

    pub const fn exchange(self) -> Exchange {
        Exchange::Cffex
    }
}

impl fmt::Display for FutureContractId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}{}.{}",
            self.product.as_str(),
            self.yymm(),
            Exchange::Cffex.market_suffix()
        )
    }
}

impl FromStr for FutureContractId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Static contract metadata for a CFFEX equity index future.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureContract {
    pub contract_id: FutureContractId,
    pub product: FutureProduct,
    pub underlying_index: SecurityId,
    pub name: String,
    pub multiplier: i32,
    pub tick_size: Decimal,
    pub list_date: TradeDate,
    pub delist_date: TradeDate,
    pub last_delivery_date: TradeDate,
}

/// Daily OHLC, settlement price, volume, turnover (CNY), open interest, and price limits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureDailyBar {
    pub contract_id: FutureContractId,
    pub trade_date: TradeDate,
    pub pre_close: Decimal,
    pub pre_settle: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub settle: Decimal,
    pub volume: i64,
    pub amount: Decimal,
    pub open_interest: i64,
    pub limit_up: Decimal,
    pub limit_down: Decimal,
}

/// Daily dominant (main) contract mapping per product.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureDominant {
    pub product: FutureProduct,
    pub trade_date: TradeDate,
    pub dominant_contract_id: FutureContractId,
}

/// Computes standard CFFEX ±10% daily price limits from `pre_settle` and `tick_size`.
///
/// Upper limit is floored to the nearest tick inside `+10%`; lower limit is ceiled to the
/// nearest tick inside `-10%`. Both values are returned with scale `PRICE_SCALE` (4).
pub fn cffex_index_future_limits(
    pre_settle: Decimal,
    tick_size: Decimal,
) -> Result<(Decimal, Decimal), CoreError> {
    if pre_settle <= Decimal::ZERO || tick_size <= Decimal::ZERO {
        return Err(CoreError::InvalidFuture(
            "pre_settle and tick_size must be positive".into(),
        ));
    }
    let up_raw = pre_settle
        .checked_mul(Decimal::from_parts(11, 0, 0, false, 1))
        .ok_or(CoreError::DecimalOverflow)?;
    let down_raw = pre_settle
        .checked_mul(Decimal::from_parts(9, 0, 0, false, 1))
        .ok_or(CoreError::DecimalOverflow)?;

    let up_ticks = up_raw
        .checked_div(tick_size)
        .ok_or(CoreError::DivisionByZero)?
        .round_dp_with_strategy(0, RoundingStrategy::ToZero);
    let down_ticks = down_raw
        .checked_div(tick_size)
        .ok_or(CoreError::DivisionByZero)?
        .round_dp_with_strategy(0, RoundingStrategy::AwayFromZero);

    let mut limit_up = up_ticks
        .checked_mul(tick_size)
        .ok_or(CoreError::DecimalOverflow)?;
    let mut limit_down = down_ticks
        .checked_mul(tick_size)
        .ok_or(CoreError::DecimalOverflow)?;
    limit_up.rescale(PRICE_SCALE);
    limit_down.rescale(PRICE_SCALE);
    Ok((limit_up, limit_down))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn product_metadata_and_round_trips() {
        for (p, code, idx, mult, ts, launch) in [
            (
                FutureProduct::If,
                "IF",
                "000300.SH",
                300,
                "IF.CFX",
                "2010-04-16",
            ),
            (
                FutureProduct::Ih,
                "IH",
                "000016.SH",
                300,
                "IH.CFX",
                "2015-04-16",
            ),
            (
                FutureProduct::Ic,
                "IC",
                "000905.SH",
                200,
                "IC.CFX",
                "2015-04-16",
            ),
            (
                FutureProduct::Im,
                "IM",
                "000852.SH",
                200,
                "IM.CFX",
                "2022-07-22",
            ),
        ] {
            assert_eq!(p.as_str(), code);
            assert_eq!(p.to_string(), code);
            assert_eq!(FutureProduct::from_str(code).unwrap(), p);
            assert_eq!(FutureProduct::from_parquet_str(code).unwrap(), p);
            assert_eq!(p.underlying_index().to_string(), idx);
            assert_eq!(p.default_multiplier(), mult);
            assert_eq!(p.default_tick_size(), Decimal::new(2, 1));
            assert_eq!(p.tushare_continuous_code(), ts);
            assert_eq!(p.launch_date().to_string(), launch);
        }
        assert!(FutureProduct::from_str("T").is_err());
    }

    #[test]
    fn contract_id_parsing_and_tushare_normalization() {
        let id = FutureContractId::from_tushare("IF2406.CFX").unwrap();
        assert_eq!(id.to_string(), "IF2406.CCFX");
        assert_eq!(id.product(), FutureProduct::If);
        assert_eq!(id.yymm(), "2406");
        assert_eq!(id.exchange(), Exchange::Cffex);
        assert_eq!(FutureContractId::parse("IF2406.CCFX").unwrap(), id);
        assert_eq!(
            "IM2212.CCFX".parse::<FutureContractId>().unwrap().product(),
            FutureProduct::Im
        );

        for bad in [
            "",
            "IF.CFX",
            "IFL.CFX",
            "IFL1.CFX",
            "T2406.CFX",
            "IF2400.CFX",
            "IF2413.CFX",
            "IF24AA.CFX",
            "IF2406.SH",
            "IF2406.CCFX",
        ] {
            assert!(
                FutureContractId::from_tushare(bad).is_err(),
                "expected from_tushare err for {bad}"
            );
        }
        assert!(FutureContractId::parse("IF2406.CFX").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "241").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "24ab").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "2413").is_err());
    }

    #[test]
    fn cffex_limits_round_inward_to_tick() {
        // 3501.2 * 1.1 = 3851.32 -> floor to 0.2 tick = 3851.2000
        // 3501.2 * 0.9 = 3151.08 -> ceil to 0.2 tick = 3151.2000
        let (up, down) =
            cffex_index_future_limits("3501.2".parse().unwrap(), Decimal::new(2, 1)).unwrap();
        assert_eq!(up, "3851.2000".parse::<Decimal>().unwrap());
        assert_eq!(down, "3151.2000".parse::<Decimal>().unwrap());
        assert_eq!(up.scale(), PRICE_SCALE);
        assert_eq!(down.scale(), PRICE_SCALE);

        // Exact tick boundary stays unchanged.
        let (up2, down2) =
            cffex_index_future_limits("4000.0".parse().unwrap(), Decimal::new(2, 1)).unwrap();
        assert_eq!(up2, "4400.0000".parse::<Decimal>().unwrap());
        assert_eq!(down2, "3600.0000".parse::<Decimal>().unwrap());

        assert!(cffex_index_future_limits(Decimal::ZERO, Decimal::new(2, 1)).is_err());
        assert!(cffex_index_future_limits("4000".parse().unwrap(), Decimal::ZERO).is_err());
    }
}
