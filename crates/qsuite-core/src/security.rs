use std::fmt;
use std::str::FromStr;

use crate::enums::Exchange;
use crate::error::CoreError;

/// Fixed number of ASCII digits in an SSE/SZSE security code.
pub const SECURITY_CODE_LEN: usize = 6;

/// Canonical security identifier in `<6-digit-code>.<SH|SZ>` form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SecurityId {
    code: [u8; SECURITY_CODE_LEN],
    exchange: Exchange,
}

impl SecurityId {
    /// Builds a `SecurityId` from a 6-digit ASCII code and `Exchange`.
    pub fn new(code: &str, exchange: Exchange) -> Result<Self, CoreError> {
        if exchange == Exchange::Cffex {
            return Err(CoreError::InvalidSecurityId(format!(
                "{code}.{}",
                exchange.market_suffix()
            )));
        }
        let Ok(bytes) = <[u8; SECURITY_CODE_LEN]>::try_from(code.as_bytes()) else {
            return Err(CoreError::InvalidSecurityId(code.to_owned()));
        };
        if !bytes.iter().all(u8::is_ascii_digit) {
            return Err(CoreError::InvalidSecurityId(code.to_owned()));
        }
        Ok(Self {
            code: bytes,
            exchange,
        })
    }

    /// Parses and validates a canonical `SecurityId` string (e.g. `"600000.SH"`).
    pub fn parse(s: &str) -> Result<Self, CoreError> {
        let Some((code, suffix)) = s.split_once('.') else {
            return Err(CoreError::InvalidSecurityId(s.to_owned()));
        };
        let Some(exchange) = Exchange::from_market_suffix(suffix) else {
            return Err(CoreError::InvalidSecurityId(s.to_owned()));
        };
        Self::new(code, exchange).map_err(|_| CoreError::InvalidSecurityId(s.to_owned()))
    }

    /// Returns the 6-digit security code prefix.
    pub fn code(&self) -> &str {
        std::str::from_utf8(&self.code).expect("SecurityId code is validated ASCII digits")
    }

    /// Returns the listing exchange.
    pub const fn exchange(self) -> Exchange {
        self.exchange
    }
}

impl fmt::Display for SecurityId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.code(), self.exchange.market_suffix())
    }
}

impl FromStr for SecurityId {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_layout_ordering_and_accessors() {
        assert_eq!(
            std::mem::size_of::<SecurityId>(),
            SECURITY_CODE_LEN + std::mem::size_of::<Exchange>()
        );

        let sh = SecurityId::parse("600000.SH").unwrap();
        let sh_copy = sh;
        assert_eq!(sh, sh_copy);
        assert_eq!(sh.code(), "600000");
        assert_eq!(sh.exchange(), Exchange::Sse);
        assert_eq!(sh.to_string(), "600000.SH");

        let sz = SecurityId::new("000001", Exchange::Szse).unwrap();
        assert_eq!(sz.to_string(), "000001.SZ");
        assert_eq!(sz.exchange(), Exchange::Szse);

        let sh_000001 = SecurityId::parse("000001.SH").unwrap();
        assert!(sh_000001 < sz);
        assert!(sz < sh);
    }

    #[test]
    fn reject_invalid_and_preserve_input() {
        assert_eq!(
            SecurityId::parse("60000.SH"),
            Err(CoreError::InvalidSecurityId("60000.SH".to_owned()))
        );
        assert_eq!(
            SecurityId::parse("60000A.SH"),
            Err(CoreError::InvalidSecurityId("60000A.SH".to_owned()))
        );
        assert_eq!(
            SecurityId::new("12345", Exchange::Sse),
            Err(CoreError::InvalidSecurityId("12345".to_owned()))
        );

        for bad in [
            "",
            "60000.SH",
            "600000.BJ",
            "600000.CCFX",
            "600000.sh",
            "60000A.SH",
            "600000_SH",
            "600000.SH.extra",
        ] {
            assert!(SecurityId::parse(bad).is_err(), "expected err for {bad:?}");
        }
    }
}
