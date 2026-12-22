use std::fmt;
use std::str::FromStr;

use crate::error::CoreError;

macro_rules! string_enum {
    ($doc:literal, $name:ident, { $($variant:ident => $lit:expr),+ $(,)? }) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($variant,)+ }

        impl $name {
            /// Returns the Parquet dictionary string literal for this variant.
            pub const fn as_parquet_str(self) -> &'static str {
                match self { $(Self::$variant => $lit,)+ }
            }
            /// Parses a Parquet dictionary string literal into `Self`.
            pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
                match s {
                    $($lit => Ok(Self::$variant),)+
                    _ => Err(CoreError::InvalidEnumValue { kind: stringify!($name), value: s.to_owned() }),
                }
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_parquet_str()) }
        }
        impl FromStr for $name {
            type Err = CoreError;
            fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_parquet_str(s) }
        }
    };
}

macro_rules! optional_parquet_enum {
    ($name:ident) => {
        impl $name {
            /// Serializes `Option<Self>` to Parquet (`None` encodes as `""`).
            pub const fn option_to_parquet_str(val: Option<Self>) -> &'static str {
                match val {
                    Some(v) => v.as_parquet_str(),
                    None => "",
                }
            }
            /// Parses an optional Parquet string (`""` maps to `None`).
            pub fn option_from_parquet_str(s: &str) -> Result<Option<Self>, CoreError> {
                if s.is_empty() {
                    Ok(None)
                } else {
                    Self::from_parquet_str(s).map(Some)
                }
            }
        }
    };
}

string_enum!("Asset class of a security entry.", SecurityType, { Stock => "Stock", Etf => "ETF", Index => "Index", IndexFuture => "IndexFuture" });
string_enum!("Listing exchange.", Exchange, { Sse => "SSE", Szse => "SZSE", Cffex => "CFFEX", Csi => "CSI" });

impl Exchange {
    /// Returns the market ticker suffix (`"SH"`, `"SZ"`, `"CCFX"`, or `"CSI"`).
    pub const fn market_suffix(self) -> &'static str {
        match self {
            Self::Sse => "SH",
            Self::Szse => "SZ",
            Self::Cffex => "CCFX",
            Self::Csi => "CSI",
        }
    }

    /// Parses a market ticker suffix (`"SH"`, `"SZ"`, `"CCFX"`, or `"CSI"`) into `Exchange`.
    pub fn from_market_suffix(s: &str) -> Option<Self> {
        match s {
            "SH" => Some(Self::Sse),
            "SZ" => Some(Self::Szse),
            "CCFX" => Some(Self::Cffex),
            "CSI" => Some(Self::Csi),
            _ => None,
        }
    }
}
string_enum!("Market board or security category.", Board, { Main => "Main", ChiNext => "ChiNext", Star => "STAR", Etf => "ETF", Index => "Index" });
string_enum!("Settlement cycle (`T+1` or `T+0`).", SettlementCycle, { TPlus1 => "T+1", TPlus0 => "T+0" });
optional_parquet_enum!(SettlementCycle);
string_enum!("Transaction fee schedule group.", FeeType, { Stock => "Stock", Etf => "ETF", MoneyMarketEtf => "MoneyMarketEtf", IndexFuture => "IndexFuture" });
optional_parquet_enum!(FeeType);
string_enum!("Daily trading status.", TradeStatus, { Trading => "Trading", Suspended => "Suspended" });
string_enum!("Daily risk-warning status.", RiskStatus, { Normal => "Normal", St => "ST", Delisting => "Delisting" });
string_enum!("Corporate action classification.", ActionKind, {
    Ordinary => "Ordinary",
    EtfSplit => "EtfSplit",
    RightsIssue => "RightsIssue",
    Restructuring => "Restructuring",
    ShareReform => "ShareReform",
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_parquet_round_trips() {
        for (v, s) in [
            (SecurityType::Stock, "Stock"),
            (SecurityType::Etf, "ETF"),
            (SecurityType::Index, "Index"),
            (SecurityType::IndexFuture, "IndexFuture"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(SecurityType::from_parquet_str(s).unwrap(), v);
            assert_eq!(s.parse::<SecurityType>().unwrap(), v);
        }
        for (v, s) in [
            (Exchange::Sse, "SSE"),
            (Exchange::Szse, "SZSE"),
            (Exchange::Cffex, "CFFEX"),
            (Exchange::Csi, "CSI"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(Exchange::from_parquet_str(s).unwrap(), v);
        }
        assert_eq!(Exchange::Sse.market_suffix(), "SH");
        assert_eq!(Exchange::Szse.market_suffix(), "SZ");
        assert_eq!(Exchange::Cffex.market_suffix(), "CCFX");
        assert_eq!(Exchange::Csi.market_suffix(), "CSI");
        assert_eq!(Exchange::from_market_suffix("SH"), Some(Exchange::Sse));
        assert_eq!(Exchange::from_market_suffix("SZ"), Some(Exchange::Szse));
        assert_eq!(Exchange::from_market_suffix("CCFX"), Some(Exchange::Cffex));
        assert_eq!(Exchange::from_market_suffix("CSI"), Some(Exchange::Csi));
        assert_eq!(Exchange::from_market_suffix("BJ"), None);
        assert_eq!(Exchange::from_market_suffix("sh"), None);
        for (v, s) in [
            (Board::Main, "Main"),
            (Board::ChiNext, "ChiNext"),
            (Board::Star, "STAR"),
            (Board::Etf, "ETF"),
            (Board::Index, "Index"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(Board::from_parquet_str(s).unwrap(), v);
        }
        for (v, s) in [
            (SettlementCycle::TPlus1, "T+1"),
            (SettlementCycle::TPlus0, "T+0"),
        ] {
            assert_eq!(SettlementCycle::option_to_parquet_str(Some(v)), s);
            assert_eq!(
                SettlementCycle::option_from_parquet_str(s).unwrap(),
                Some(v)
            );
        }
        assert_eq!(SettlementCycle::option_to_parquet_str(None), "");
        assert_eq!(SettlementCycle::option_from_parquet_str("").unwrap(), None);

        for (v, s) in [
            (FeeType::Stock, "Stock"),
            (FeeType::Etf, "ETF"),
            (FeeType::MoneyMarketEtf, "MoneyMarketEtf"),
        ] {
            assert_eq!(FeeType::option_to_parquet_str(Some(v)), s);
            assert_eq!(FeeType::option_from_parquet_str(s).unwrap(), Some(v));
        }
        assert_eq!(FeeType::option_to_parquet_str(None), "");
        assert_eq!(FeeType::option_from_parquet_str("").unwrap(), None);

        for (v, s) in [
            (TradeStatus::Trading, "Trading"),
            (TradeStatus::Suspended, "Suspended"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(TradeStatus::from_parquet_str(s).unwrap(), v);
        }
        for (v, s) in [
            (RiskStatus::Normal, "Normal"),
            (RiskStatus::St, "ST"),
            (RiskStatus::Delisting, "Delisting"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(RiskStatus::from_parquet_str(s).unwrap(), v);
        }
        for (v, s) in [
            (ActionKind::Ordinary, "Ordinary"),
            (ActionKind::EtfSplit, "EtfSplit"),
            (ActionKind::RightsIssue, "RightsIssue"),
            (ActionKind::Restructuring, "Restructuring"),
            (ActionKind::ShareReform, "ShareReform"),
        ] {
            assert_eq!(v.as_parquet_str(), s);
            assert_eq!(ActionKind::from_parquet_str(s).unwrap(), v);
        }

        assert!(Board::from_parquet_str("BSE").is_err());
        assert!(RiskStatus::from_parquet_str("*ST").is_err());
    }
}
