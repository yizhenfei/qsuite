//! Core domain types, date utilities, and exact fixed-point arithmetic for QSuite.

mod calendar;
mod date;
mod decimal;
mod enums;
mod error;
mod security;

pub use calendar::TradingCalendar;
pub use date::{CALENDAR_START_DATE, TradeDate};
pub use decimal::{
    ADJ_FACTOR_SCALE, DECIMAL_PRECISION, DIVIDEND_SCALE, Decimal, MAX_ABS_RAW, PRICE_SCALE,
    RATIO_SCALE, from_scaled_i64, mul_div_round_half_up, parse_decimal_exact,
    parse_decimal_flexible, round_half_up, round_to_tick_half_up, to_scaled_i64,
};
pub use enums::{Board, Exchange, FeeType, RiskStatus, SecurityType, SettlementCycle, TradeStatus};
pub use error::CoreError;
pub use security::{SECURITY_CODE_LEN, SecurityId};

pub mod security_info;
pub use security_info::*;

pub mod index;
pub use index::*;
pub mod index_registry;

pub mod market;
pub use market::*;

pub mod industry;
pub use industry::*;

pub mod ownership;
pub use ownership::*;

pub mod etf_nav;
pub use etf_nav::*;
pub mod share_capital;
pub use share_capital::*;

pub mod daily_basic;
pub mod financial;
pub mod intraday_agg;
pub mod margin;
pub mod minute_bar;
pub mod money_flow;
pub use daily_basic::DailyBasic;
pub use financial::FinancialReport;
pub use intraday_agg::{INTRADAY_AGG_START_DATE, IntradayAggDaily};
pub use margin::MarginTrading;
pub use minute_bar::{MINUTE_BAR_START_DATE, MinuteBar, is_regular_minute_bar_time};
pub use money_flow::MoneyFlow;

pub mod events;
pub mod forecast;
pub mod fund_share;
pub mod index_weight;
pub use events::{HolderNumber, HolderTrade, PledgeStat, Repurchase, ShareFloat};
pub use forecast::{Express, Forecast};
pub use fund_share::FundShare;
pub use index_weight::{IndexWeight, PHASE2_WEIGHT_INDICES};

pub mod cne5;
pub mod crypto;
pub use crypto::{
    BarInterval, BarTime, CN_A_CLOSE_OFFSET_MS, CN_A_OPEN_OFFSET_MS, CRYPTO_INSTRUMENT_MAX_LEN,
    CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoExchange, CryptoFundingRate,
    CryptoInstrument, CryptoInstrumentId, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics,
    CryptoProductKind, CryptoTradeStatus, DAY_MS, MINUTE_MS, MarketDomain, UTC_PLUS_8_MS,
};

pub mod meta;

pub mod futures;
pub use futures::{
    FutureContract, FutureContractId, FutureDailyBar, FutureDominant, FutureProduct,
    cffex_future_limits, cffex_index_future_limits,
};

macro_rules! impl_str_serde {
    ($($ty:ty),+ $(,)?) => {
        $(
            impl serde::Serialize for $ty {
                fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                    serializer.collect_str(self)
                }
            }

            impl<'de> serde::Deserialize<'de> for $ty {
                fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                    <String as serde::Deserialize>::deserialize(deserializer)?
                        .parse()
                        .map_err(serde::de::Error::custom)
                }
            }
        )+
    };
}

impl_str_serde!(
    TradeDate,
    SecurityId,
    MarketDomain,
    BarInterval,
    CryptoInstrumentId,
    FutureProduct,
    OwnershipType
);

#[cfg(test)]
mod serde_tests {
    use super::*;

    #[test]
    fn core_value_types_serde_roundtrip_and_reject_invalid() {
        let date: TradeDate = "2025-01-02".parse().unwrap();
        let date_json = serde_json::to_string(&date).unwrap();
        assert_eq!(date_json, "\"2025-01-02\"");
        assert_eq!(serde_json::from_str::<TradeDate>(&date_json).unwrap(), date);
        assert!(serde_json::from_str::<TradeDate>("\"not-a-date\"").is_err());

        let opt_date: Option<TradeDate> = Some(date);
        assert_eq!(serde_json::to_string(&opt_date).unwrap(), "\"2025-01-02\"");
        assert_eq!(
            serde_json::from_str::<Option<TradeDate>>("null").unwrap(),
            None
        );

        let sec: SecurityId = "000300.SH".parse().unwrap();
        let sec_json = serde_json::to_string(&sec).unwrap();
        assert_eq!(sec_json, "\"000300.SH\"");
        assert_eq!(serde_json::from_str::<SecurityId>(&sec_json).unwrap(), sec);
        assert!(serde_json::from_str::<SecurityId>("\"BAD\"").is_err());

        let opt_sec: Option<SecurityId> = None;
        assert_eq!(serde_json::to_string(&opt_sec).unwrap(), "null");
        assert_eq!(
            serde_json::from_str::<Option<SecurityId>>("\"600000.SH\"").unwrap(),
            Some("600000.SH".parse().unwrap())
        );

        for (val, expected) in [
            (MarketDomain::CnA, "\"cn_a\""),
            (MarketDomain::Crypto, "\"crypto\""),
        ] {
            let s = serde_json::to_string(&val).unwrap();
            assert_eq!(s, expected);
            assert_eq!(serde_json::from_str::<MarketDomain>(&s).unwrap(), val);
        }
        assert!(serde_json::from_str::<MarketDomain>("\"unknown\"").is_err());

        for iv in BarInterval::KLINE_INTERVALS {
            let s = serde_json::to_string(&iv).unwrap();
            assert_eq!(s, format!("\"{}\"", iv.as_str()));
            assert_eq!(serde_json::from_str::<BarInterval>(&s).unwrap(), iv);
        }
        assert!(serde_json::from_str::<BarInterval>("\"2d\"").is_err());

        let cid: CryptoInstrumentId = "BTCUSDT-PERP.BINANCE".parse().unwrap();
        let cid_json = serde_json::to_string(&cid).unwrap();
        assert_eq!(cid_json, "\"BTCUSDT-PERP.BINANCE\"");
        assert_eq!(
            serde_json::from_str::<CryptoInstrumentId>(&cid_json).unwrap(),
            cid
        );
        assert!(serde_json::from_str::<CryptoInstrumentId>("\"invalid\"").is_err());

        for p in FutureProduct::ALL {
            let s = serde_json::to_string(&p).unwrap();
            assert_eq!(s, format!("\"{}\"", p.as_str()));
            assert_eq!(serde_json::from_str::<FutureProduct>(&s).unwrap(), p);
        }
        assert!(serde_json::from_str::<FutureProduct>("\"CU\"").is_err());

        for kind in OwnershipType::ALL {
            let s = serde_json::to_string(&kind).unwrap();
            assert_eq!(s, format!("\"{}\"", kind.as_str()));
            assert_eq!(serde_json::from_str::<OwnershipType>(&s).unwrap(), kind);
        }
        assert!(serde_json::from_str::<OwnershipType>("\"soe\"").is_err());
    }
}
