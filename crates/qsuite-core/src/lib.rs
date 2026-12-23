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

pub mod crypto;
pub use crypto::{
    BarInterval, BarTime, CN_A_CLOSE_OFFSET_MS, CN_A_OPEN_OFFSET_MS, CRYPTO_INSTRUMENT_MAX_LEN,
    CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoExchange, CryptoFundingRate,
    CryptoInstrument, CryptoInstrumentId, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics,
    CryptoProductKind, CryptoTradeStatus, DAY_MS, MINUTE_MS, MarketDomain, UTC_PLUS_8_MS,
};

pub mod futures;
pub use futures::{
    FutureContract, FutureContractId, FutureDailyBar, FutureDominant, FutureProduct,
    cffex_index_future_limits,
};
