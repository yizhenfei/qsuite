use crate::DataEngineError;
use qsuite_core::SecurityId;
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum UniverseSpec {
    Index(#[serde(with = "crate::display_serde")] SecurityId),
    AllStock,
    AllEtf,
}
impl FromStr for UniverseSpec {
    type Err = DataEngineError;
    fn from_str(s: &str) -> Result<Self, DataEngineError> {
        match s {
            "all-stock" => Ok(Self::AllStock),
            "all-etf" => Ok(Self::AllEtf),
            _ => s
                .parse()
                .map(Self::Index)
                .map_err(|_| DataEngineError::InvalidConfig(format!("invalid universe {s}"))),
        }
    }
}
impl fmt::Display for UniverseSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AllStock => f.write_str("all-stock"),
            Self::AllEtf => f.write_str("all-etf"),
            Self::Index(id) => id.fmt(f),
        }
    }
}
macro_rules! modes {
    ($name:ident { $($variant:ident => $label:literal),+ })=>{
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all="lowercase")]
        pub enum $name { $($variant),+ }
        impl fmt::Display for $name {
            fn fmt(&self,f:&mut fmt::Formatter<'_>)->fmt::Result{
                f.write_str(match self {$(Self::$variant => $label),+})
            }
        }
        impl FromStr for $name {
            type Err=DataEngineError;
            fn from_str(s:&str)->Result<Self,DataEngineError>{
                match s {$($label=>Ok(Self::$variant),)+ _=>Err(DataEngineError::InvalidConfig(format!("invalid {} {s}",stringify!($name))))}
            }
        }
    }
}
modes!(NeutralizeMode {Sector=>"sector",Industry=>"industry",Market=>"market",None=>"none"});
modes!(ExecPriceMode {Open=>"open",Vwap=>"vwap"});
impl NeutralizeMode {
    pub fn default_for(u: &UniverseSpec) -> Self {
        if matches!(u, UniverseSpec::AllEtf) {
            Self::Market
        } else {
            Self::Sector
        }
    }
    pub fn grouped(self) -> bool {
        matches!(self, Self::Sector | Self::Industry)
    }
}
