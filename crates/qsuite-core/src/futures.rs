//! CFFEX financial futures domain types (`IF`, `IH`, `IC`, `IM`, `TS`, `TF`, `T`, `TL`).

use std::fmt;
use std::str::FromStr;

use rust_decimal::RoundingStrategy;

use crate::{CoreError, Decimal, Exchange, PRICE_SCALE, SecurityId, TradeDate};

/// Supported CFFEX financial futures products (equity index + treasury bond futures,
/// aligned with JoinQuant `.CCFX` codes).
///
/// Variant declaration order is append-only so derived `Ord` keeps previously published
/// Parquet primary keys (`IF < IH < IC < IM < TS < TF < T < TL`) strictly sorted.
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
    /// 2-year CGB treasury bond futures (`TS`).
    Ts,
    /// 5-year CGB treasury bond futures (`TF`).
    Tf,
    /// 10-year CGB treasury bond futures (`T`).
    T,
    /// 30-year CGB treasury bond futures (`TL`).
    Tl,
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

    pub const fn as_parquet_str(self) -> &'static str {
        self.as_str()
    }

    pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
        Self::from_str(s)
    }

    pub const fn is_equity_index(self) -> bool {
        matches!(self, Self::If | Self::Ih | Self::Ic | Self::Im)
    }

    pub const fn is_treasury(self) -> bool {
        matches!(self, Self::Ts | Self::Tf | Self::T | Self::Tl)
    }

    /// Underlying cash equity index tracked by equity index futures, or `None` for
    /// physical-basket treasury bond futures (`TS`, `TF`, `T`, `TL`).
    pub fn underlying_index(self) -> Option<SecurityId> {
        match self {
            Self::If => Some(SecurityId::parse("000300.SH").expect("valid index id")),
            Self::Ih => Some(SecurityId::parse("000016.SH").expect("valid index id")),
            Self::Ic => Some(SecurityId::parse("000905.SH").expect("valid index id")),
            Self::Im => Some(SecurityId::parse("000852.SH").expect("valid index id")),
            Self::Ts | Self::Tf | Self::T | Self::Tl => None,
        }
    }

    /// Standard CFFEX contract multiplier in CNY per 1.00 quoted price unit.
    ///
    /// For treasury bond futures quoted per 100 CNY face value:
    /// `TS` = `2,000,000 / 100 = 20,000`; `TF / T / TL` = `1,000,000 / 100 = 10,000`.
    pub const fn default_multiplier(self) -> i32 {
        match self {
            Self::If | Self::Ih => 300,
            Self::Ic | Self::Im => 200,
            Self::Ts => 20_000,
            Self::Tf | Self::T | Self::Tl => 10_000,
        }
    }

    /// Standard CFFEX minimum price movement (`0.2` index points for equity index futures;
    /// `0.002` / `0.005` / `0.01` CNY per 100 face value for treasury bond futures).
    pub const fn default_tick_size(self) -> Decimal {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => Decimal::from_parts(2, 0, 0, false, 1),
            Self::Ts => Decimal::from_parts(2, 0, 0, false, 3),
            Self::Tf | Self::T => Decimal::from_parts(5, 0, 0, false, 3),
            Self::Tl => Decimal::from_parts(1, 0, 0, false, 2),
        }
    }

    /// Default initial margin ratio (equity index futures: `12%`; treasury bond futures with
    /// broker safety buffer: `TS 1.0%`, `TF 2.0%`, `T 3.5%`, `TL 4.5%`).
    pub const fn default_initial_margin_rate(self) -> Decimal {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => Decimal::from_parts(12, 0, 0, false, 2),
            Self::Ts => Decimal::from_parts(10, 0, 0, false, 3),
            Self::Tf => Decimal::from_parts(20, 0, 0, false, 3),
            Self::T => Decimal::from_parts(35, 0, 0, false, 3),
            Self::Tl => Decimal::from_parts(45, 0, 0, false, 3),
        }
    }

    /// Default maintenance margin ratio triggering forced liquidation (equity index futures:
    /// `8%`; CFFEX statutory standards for treasury bond futures: `TS 0.5%`, `TF 1.2%`,
    /// `T 2.0%`, `TL 3.5%`).
    pub const fn default_maintenance_margin_rate(self) -> Decimal {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => Decimal::from_parts(8, 0, 0, false, 2),
            Self::Ts => Decimal::from_parts(5, 0, 0, false, 3),
            Self::Tf => Decimal::from_parts(12, 0, 0, false, 3),
            Self::T => Decimal::from_parts(20, 0, 0, false, 3),
            Self::Tl => Decimal::from_parts(35, 0, 0, false, 3),
        }
    }

    /// Statutory regular daily price limit ratio relative to `pre_settle`
    /// (`±10%` for equity index futures; `±0.5% / ±1.2% / ±2.0% / ±3.5%` for `TS / TF / T / TL`).
    pub const fn default_price_limit_ratio(self) -> Decimal {
        match self {
            Self::If | Self::Ih | Self::Ic | Self::Im => Decimal::from_parts(1, 0, 0, false, 1),
            Self::Ts => Decimal::from_parts(5, 0, 0, false, 3),
            Self::Tf => Decimal::from_parts(12, 0, 0, false, 3),
            Self::T => Decimal::from_parts(2, 0, 0, false, 2),
            Self::Tl => Decimal::from_parts(35, 0, 0, false, 3),
        }
    }

    /// Tushare Pro continuous main-contract code for `fut_mapping`.
    ///
    /// Note: Tushare historically assigned `"TL.CFX"` (`fut_code = "T"`) to 10-year treasury
    /// front-quarter continuous (`10年期国债期货当季连续`) in 2015, so 30-year treasury bond
    /// futures (`fut_code = "TL"`, launched 2023-04-21) use `"TL0.CFX"` for main continuous.
    pub const fn tushare_continuous_code(self) -> &'static str {
        match self {
            Self::If => "IF.CFX",
            Self::Ih => "IH.CFX",
            Self::Ic => "IC.CFX",
            Self::Im => "IM.CFX",
            Self::Ts => "TS.CFX",
            Self::Tf => "TF.CFX",
            Self::T => "T.CFX",
            Self::Tl => "TL0.CFX",
        }
    }

    /// First trading date on CFFEX.
    pub fn launch_date(self) -> TradeDate {
        match self {
            Self::If => TradeDate::from_ymd(2010, 4, 16).expect("valid launch date"),
            Self::Ih | Self::Ic => TradeDate::from_ymd(2015, 4, 16).expect("valid launch date"),
            Self::Im => TradeDate::from_ymd(2022, 7, 22).expect("valid launch date"),
            Self::Ts => TradeDate::from_ymd(2018, 8, 17).expect("valid launch date"),
            Self::Tf => TradeDate::from_ymd(2013, 9, 6).expect("valid launch date"),
            Self::T => TradeDate::from_ymd(2015, 3, 20).expect("valid launch date"),
            Self::Tl => TradeDate::from_ymd(2023, 4, 21).expect("valid launch date"),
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
            "TS" => Ok(Self::Ts),
            "TF" => Ok(Self::Tf),
            "T" => Ok(Self::T),
            "TL" => Ok(Self::Tl),
            _ => Err(CoreError::InvalidEnumValue {
                kind: "FutureProduct",
                value: s.to_owned(),
            }),
        }
    }
}

/// Canonical CFFEX financial futures contract identifier (`<PRODUCT><YYMM>.CCFX`).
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
        if !matches!(stem.len(), 5 | 6) || !stem.is_ascii() {
            return Err(CoreError::InvalidFuture(raw.to_owned()));
        }
        let split = stem.len() - 4;
        let product = FutureProduct::from_str(&stem[..split])
            .map_err(|_| CoreError::InvalidFuture(raw.to_owned()))?;
        Self::new(product, &stem[split..]).map_err(|_| CoreError::InvalidFuture(raw.to_owned()))
    }

    /// Parses canonical `<PRODUCT><YYMM>.CCFX` format (e.g. `"IF2406.CCFX"`, `"T2406.CCFX"`).
    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let Some((stem, suffix)) = s.split_once('.') else {
            return Err(CoreError::InvalidFuture(s.to_owned()));
        };
        if suffix != Exchange::Cffex.market_suffix() {
            return Err(CoreError::InvalidFuture(s.to_owned()));
        }
        Self::parse_stem(stem, s)
    }

    /// Parses Tushare `.CFX` contract codes (e.g. `"IF2406.CFX"` -> `"IF2406.CCFX"`,
    /// `"T2406.CFX"` -> `"T2406.CCFX"`).
    /// Rejects continuous codes (e.g. `"IF.CFX"`, `"IFL.CFX"`, `"T.CFX"`, `"TL.CFX"`, `"TLL1.CFX"`)
    /// and unsupported non-CFFEX products.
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

/// Static contract metadata for a CFFEX financial future.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FutureContract {
    pub contract_id: FutureContractId,
    pub product: FutureProduct,
    pub underlying_index: Option<SecurityId>,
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

/// Computes CFFEX daily price limits from `pre_settle`, `limit_ratio`, and `tick_size`.
///
/// Upper limit is floored to the nearest tick inside `+limit_ratio`; lower limit is ceiled to the
/// nearest tick inside `-limit_ratio`. Both values are returned with scale `PRICE_SCALE` (4).
pub fn cffex_future_limits(
    pre_settle: Decimal,
    limit_ratio: Decimal,
    tick_size: Decimal,
) -> Result<(Decimal, Decimal), CoreError> {
    if pre_settle <= Decimal::ZERO
        || limit_ratio <= Decimal::ZERO
        || limit_ratio >= Decimal::ONE
        || tick_size <= Decimal::ZERO
    {
        return Err(CoreError::InvalidFuture(
            "pre_settle, limit_ratio (in (0, 1)), and tick_size must be positive".into(),
        ));
    }
    let up_factor = Decimal::ONE
        .checked_add(limit_ratio)
        .ok_or(CoreError::DecimalOverflow)?;
    let down_factor = Decimal::ONE
        .checked_sub(limit_ratio)
        .ok_or(CoreError::DecimalOverflow)?;
    let up_raw = pre_settle
        .checked_mul(up_factor)
        .ok_or(CoreError::DecimalOverflow)?;
    let down_raw = pre_settle
        .checked_mul(down_factor)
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

/// Computes standard CFFEX ±10% equity index future daily price limits from `pre_settle` and `tick_size`.
pub fn cffex_index_future_limits(
    pre_settle: Decimal,
    tick_size: Decimal,
) -> Result<(Decimal, Decimal), CoreError> {
    cffex_future_limits(
        pre_settle,
        Decimal::from_parts(1, 0, 0, false, 1),
        tick_size,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn product_metadata_and_round_trips() {
        for (p, code, idx, mult, tick, ratio, ts, launch, is_eq) in [
            (
                FutureProduct::If,
                "IF",
                Some("000300.SH"),
                300,
                "0.2",
                "0.1",
                "IF.CFX",
                "2010-04-16",
                true,
            ),
            (
                FutureProduct::Ih,
                "IH",
                Some("000016.SH"),
                300,
                "0.2",
                "0.1",
                "IH.CFX",
                "2015-04-16",
                true,
            ),
            (
                FutureProduct::Ic,
                "IC",
                Some("000905.SH"),
                200,
                "0.2",
                "0.1",
                "IC.CFX",
                "2015-04-16",
                true,
            ),
            (
                FutureProduct::Im,
                "IM",
                Some("000852.SH"),
                200,
                "0.2",
                "0.1",
                "IM.CFX",
                "2022-07-22",
                true,
            ),
            (
                FutureProduct::Ts,
                "TS",
                None,
                20_000,
                "0.002",
                "0.005",
                "TS.CFX",
                "2018-08-17",
                false,
            ),
            (
                FutureProduct::Tf,
                "TF",
                None,
                10_000,
                "0.005",
                "0.012",
                "TF.CFX",
                "2013-09-06",
                false,
            ),
            (
                FutureProduct::T,
                "T",
                None,
                10_000,
                "0.005",
                "0.02",
                "T.CFX",
                "2015-03-20",
                false,
            ),
            (
                FutureProduct::Tl,
                "TL",
                None,
                10_000,
                "0.01",
                "0.035",
                "TL0.CFX",
                "2023-04-21",
                false,
            ),
        ] {
            assert_eq!(p.as_str(), code);
            assert_eq!(p.to_string(), code);
            assert_eq!(FutureProduct::from_str(code).unwrap(), p);
            assert_eq!(FutureProduct::from_parquet_str(code).unwrap(), p);
            assert_eq!(
                p.underlying_index().map(|id| id.to_string()),
                idx.map(str::to_owned)
            );
            assert_eq!(p.default_multiplier(), mult);
            assert_eq!(p.default_tick_size(), tick.parse::<Decimal>().unwrap());
            assert_eq!(
                p.default_price_limit_ratio(),
                ratio.parse::<Decimal>().unwrap()
            );
            assert_eq!(p.tushare_continuous_code(), ts);
            assert_eq!(p.launch_date().to_string(), launch);
            assert_eq!(p.is_equity_index(), is_eq);
            assert_eq!(p.is_treasury(), !is_eq);
        }
        assert!(FutureProduct::ALL.is_sorted());
        for (p, init, maint) in [
            (FutureProduct::If, "0.12", "0.08"),
            (FutureProduct::Ih, "0.12", "0.08"),
            (FutureProduct::Ic, "0.12", "0.08"),
            (FutureProduct::Im, "0.12", "0.08"),
            (FutureProduct::Ts, "0.010", "0.005"),
            (FutureProduct::Tf, "0.020", "0.012"),
            (FutureProduct::T, "0.035", "0.020"),
            (FutureProduct::Tl, "0.045", "0.035"),
        ] {
            let init_d: Decimal = init.parse().unwrap();
            let maint_d: Decimal = maint.parse().unwrap();
            assert_eq!(p.default_initial_margin_rate(), init_d);
            assert_eq!(p.default_maintenance_margin_rate(), maint_d);
            assert!(maint_d > Decimal::ZERO && maint_d <= init_d && init_d <= Decimal::ONE);
        }
        assert!(FutureProduct::from_str("CU").is_err());
        assert!(FutureProduct::from_str("TT").is_err());
    }

    #[test]
    fn contract_id_parsing_and_tushare_normalization() {
        for (raw_ts, canonical, expected_product, expected_yymm) in [
            ("IF2406.CFX", "IF2406.CCFX", FutureProduct::If, "2406"),
            ("IM2212.CFX", "IM2212.CCFX", FutureProduct::Im, "2212"),
            ("TS2406.CFX", "TS2406.CCFX", FutureProduct::Ts, "2406"),
            ("TF1312.CFX", "TF1312.CCFX", FutureProduct::Tf, "1312"),
            ("T2406.CFX", "T2406.CCFX", FutureProduct::T, "2406"),
            ("TL2309.CFX", "TL2309.CCFX", FutureProduct::Tl, "2309"),
        ] {
            let id = FutureContractId::from_tushare(raw_ts).unwrap();
            assert_eq!(id.to_string(), canonical);
            assert_eq!(id.product(), expected_product);
            assert_eq!(id.yymm(), expected_yymm);
            assert_eq!(id.exchange(), Exchange::Cffex);
            assert_eq!(FutureContractId::parse(canonical).unwrap(), id);
            assert_eq!(canonical.parse::<FutureContractId>().unwrap(), id);
        }

        for bad in [
            "",
            "IF.CFX",
            "IFL.CFX",
            "IFL1.CFX",
            "T.CFX",
            "TL.CFX",
            "TLL.CFX",
            "TL1.CFX",
            "TSL.CFX",
            "TFL1.CFX",
            "TLL01.CFX",
            "CU2406.CFX",
            "T240.CFX",
            "T24006.CFX",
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
        assert!(FutureContractId::parse("T2406.CFX").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "241").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "24ab").is_err());
        assert!(FutureContractId::new(FutureProduct::Ic, "2413").is_err());
    }

    #[test]
    fn cffex_limits_round_inward_to_tick_for_index_and_treasury_products() {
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

        // 10Y Treasury (T): ±2.0%, tick 0.005.
        // 104.125 * 1.02 = 106.2075 -> floor to 0.005 = 106.2050
        // 104.125 * 0.98 = 102.0425 -> ceil to 0.005 = 102.0450
        let (t_up, t_down) = cffex_future_limits(
            "104.125".parse().unwrap(),
            FutureProduct::T.default_price_limit_ratio(),
            FutureProduct::T.default_tick_size(),
        )
        .unwrap();
        assert_eq!(t_up, "106.2050".parse::<Decimal>().unwrap());
        assert_eq!(t_down, "102.0450".parse::<Decimal>().unwrap());

        // 2Y Treasury (TS): ±0.5%, tick 0.002.
        // 101.834 * 1.005 = 102.34317 -> floor to 0.002 = 102.3420
        // 101.834 * 0.995 = 101.32483 -> ceil to 0.002 = 101.3260
        let (ts_up, ts_down) = cffex_future_limits(
            "101.834".parse().unwrap(),
            FutureProduct::Ts.default_price_limit_ratio(),
            FutureProduct::Ts.default_tick_size(),
        )
        .unwrap();
        assert_eq!(ts_up, "102.3420".parse::<Decimal>().unwrap());
        assert_eq!(ts_down, "101.3260".parse::<Decimal>().unwrap());

        assert!(cffex_index_future_limits(Decimal::ZERO, Decimal::new(2, 1)).is_err());
        assert!(cffex_index_future_limits("4000".parse().unwrap(), Decimal::ZERO).is_err());
        assert!(
            cffex_future_limits(
                "100".parse().unwrap(),
                Decimal::ZERO,
                "0.005".parse().unwrap()
            )
            .is_err()
        );
        assert!(
            cffex_future_limits(
                "100".parse().unwrap(),
                Decimal::ONE,
                "0.005".parse().unwrap()
            )
            .is_err()
        );
    }
}
