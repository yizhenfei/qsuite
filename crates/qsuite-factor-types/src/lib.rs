pub mod backtest;
pub mod combine;
pub mod eval;
#[cfg(feature = "mining-config")]
pub mod mining;

pub mod gate;
pub mod gp;
pub mod gru;
pub mod identity;
pub mod meta;
pub use identity::*;
pub mod display_serde {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::{fmt::Display, str::FromStr};
    pub fn serialize<T: Display, S: Serializer>(v: &T, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(v)
    }
    pub fn deserialize<'de, T: FromStr, D: Deserializer<'de>>(d: D) -> Result<T, D::Error>
    where
        T::Err: Display,
    {
        String::deserialize(d)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
