use std::fmt;

/// Errors returned by core value types, fixed-point arithmetic, and domain invariants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoreError {
    /// Invalid calendar date string or out-of-range components.
    InvalidDate(String),
    /// Invalid security identifier format or exchange suffix.
    InvalidSecurityId(String),
    /// Security metadata or trading rules are inconsistent.
    InvalidSecurityInfo(String),
    InvalidSecurityIndustry(String),
    InvalidSecurityOwnership(String),
    InvalidShareCapital(String),
    InvalidEtfNav(String),
    /// Index daily bar violates a price or turnover invariant.
    InvalidIndexDailyBar(String),
    /// Invalid index membership or effective interval.
    InvalidIndexConstituent(String),
    InvalidCorporateAction(String),
    InvalidDailyBar(String),
    /// Unrecognized controlled enum Parquet literal.
    InvalidEnumValue {
        kind: &'static str,
        value: String,
    },
    /// Malformed decimal text or invalid scale constraint.
    InvalidDecimal(String),
    /// Fixed-point value exceeded `DECIMAL(18, S)` or `i128` bounds.
    DecimalOverflow,
    /// Attempted division by zero in fixed-point arithmetic.
    DivisionByZero,
    /// Trading calendar failed emptiness or strict ordering checks.
    InvalidCalendar(String),
    /// Invalid crypto instrument identifier or specification.
    InvalidCryptoInstrument(String),
    /// Invalid unified bar timestamp or interval alignment.
    InvalidBarTime(String),
    /// Crypto kline or mark/index bar violated a data invariant.
    InvalidCryptoBar(String),
    /// Crypto funding rate record violated a data invariant.
    InvalidCryptoFundingRate(String),
    /// Crypto open interest / metrics record violated a data invariant.
    InvalidCryptoOiMetrics(String),
    /// Invalid CFFEX index future product, contract ID, or bar invariant.
    InvalidFuture(String),
}

impl fmt::Display for CoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCorporateAction(m) => write!(f, "invalid corporate action: {m}"),
            Self::InvalidDailyBar(m) => write!(f, "invalid daily bar: {m}"),
            Self::InvalidDate(m) => write!(f, "invalid date: {m}"),
            Self::InvalidSecurityId(m) => write!(f, "invalid security id: {m}"),
            Self::InvalidSecurityIndustry(m) => write!(f, "invalid security industry: {m}"),
            Self::InvalidSecurityOwnership(m) => write!(f, "invalid security ownership: {m}"),
            Self::InvalidEtfNav(m) => write!(f, "invalid ETF NAV: {m}"),
            Self::InvalidShareCapital(m) => write!(f, "invalid share capital: {m}"),
            Self::InvalidSecurityInfo(m) => write!(f, "invalid security info: {m}"),
            Self::InvalidIndexDailyBar(m) => write!(f, "invalid index daily bar: {m}"),
            Self::InvalidIndexConstituent(m) => write!(f, "invalid index constituent: {m}"),
            Self::InvalidEnumValue { kind, value } => write!(f, "invalid {kind} value: {value:?}"),
            Self::InvalidDecimal(m) => write!(f, "invalid decimal: {m}"),
            Self::DecimalOverflow => f.write_str("decimal arithmetic overflow"),
            Self::DivisionByZero => f.write_str("decimal division by zero"),
            Self::InvalidCalendar(m) => write!(f, "invalid trading calendar: {m}"),
            Self::InvalidCryptoInstrument(m) => write!(f, "invalid crypto instrument: {m}"),
            Self::InvalidBarTime(m) => write!(f, "invalid bar time: {m}"),
            Self::InvalidCryptoBar(m) => write!(f, "invalid crypto bar: {m}"),
            Self::InvalidCryptoFundingRate(m) => write!(f, "invalid crypto funding rate: {m}"),
            Self::InvalidCryptoOiMetrics(m) => write!(f, "invalid crypto OI metrics: {m}"),
            Self::InvalidFuture(m) => write!(f, "invalid future: {m}"),
        }
    }
}

impl std::error::Error for CoreError {}
