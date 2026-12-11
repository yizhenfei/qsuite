use rust_decimal::RoundingStrategy;

pub use rust_decimal::Decimal;

use crate::error::CoreError;

/// Total decimal digits in `DECIMAL(18, S)`.
pub const DECIMAL_PRECISION: u32 = 18;
/// Scale for prices, amounts, and tick sizes (`DECIMAL(18, 4)`).
pub const PRICE_SCALE: u32 = 4;
pub const RATIO_SCALE: u32 = 6;
/// Scale for per-unit dividends and share multipliers (`DECIMAL(18, 8)`).
pub const DIVIDEND_SCALE: u32 = 8;
/// Scale for cumulative adjustment factors (`DECIMAL(18, 10)`).
pub const ADJ_FACTOR_SCALE: u32 = 10;
/// Maximum absolute unscaled integer stored by `DECIMAL(18, S)` (`10^18 - 1`).
pub const MAX_ABS_RAW: i64 = 10_i64.pow(DECIMAL_PRECISION) - 1;

fn normalize_zero(mut value: Decimal) -> Decimal {
    if value.is_zero() {
        value.set_sign_positive(true);
    }
    value
}

fn ensure_valid_scale(scale: u32) -> Result<(), CoreError> {
    if scale > DECIMAL_PRECISION {
        return Err(CoreError::InvalidDecimal(format!(
            "scale {scale} exceeds DECIMAL({DECIMAL_PRECISION}, S)"
        )));
    }
    Ok(())
}

/// Parses an exact decimal literal (no whitespace, underscores, or scientific notation).
pub fn parse_decimal_exact(s: &str) -> Result<Decimal, CoreError> {
    if !s
        .bytes()
        .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.'))
    {
        return Err(CoreError::InvalidDecimal(s.to_owned()));
    }
    Decimal::from_str_exact(s)
        .map(normalize_zero)
        .map_err(|_| CoreError::InvalidDecimal(s.to_owned()))
}

pub fn parse_decimal_flexible(s: &str) -> Result<Decimal, CoreError> {
    if let Ok(decimal) = parse_decimal_exact(s) {
        return Ok(decimal);
    }
    let Some((coefficient, _)) = s.split_once(['e', 'E']) else {
        return Err(CoreError::InvalidDecimal(s.to_owned()));
    };
    parse_decimal_exact(coefficient)?;
    Decimal::from_scientific(s)
        .map(normalize_zero)
        .map_err(|_| CoreError::InvalidDecimal(s.to_owned()))
}

/// Rounds `value` to `scale` decimal places using `ROUND_HALF_UP` (ties away from zero).
pub fn round_half_up(value: Decimal, scale: u32) -> Result<Decimal, CoreError> {
    ensure_valid_scale(scale)?;
    Ok(normalize_zero(value.round_dp_with_strategy(
        scale,
        RoundingStrategy::MidpointAwayFromZero,
    )))
}

/// Rounds `value` to the nearest multiple of `tick` using `ROUND_HALF_UP`.
pub fn round_to_tick_half_up(value: Decimal, tick: Decimal) -> Result<Decimal, CoreError> {
    if tick <= Decimal::ZERO {
        return Err(CoreError::InvalidDecimal(format!(
            "tick size must be positive: {tick}"
        )));
    }
    let ticks = value
        .checked_div(tick)
        .ok_or(CoreError::DecimalOverflow)?
        .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero);
    ticks
        .checked_mul(tick)
        .map(normalize_zero)
        .ok_or(CoreError::DecimalOverflow)
}

/// Computes `(lhs * mul) / div` and rounds to `scale` decimal places with `ROUND_HALF_UP`.
pub fn mul_div_round_half_up(
    lhs: Decimal,
    mul: Decimal,
    div: Decimal,
    scale: u32,
) -> Result<Decimal, CoreError> {
    ensure_valid_scale(scale)?;
    if div.is_zero() {
        return Err(CoreError::DivisionByZero);
    }
    // Market factors already fit the output scale. Align the two price legs so their
    // scales cancel, then round the integer ratio once, including exact ties.
    let price_scale = mul.normalize().scale().max(div.normalize().scale());
    if let (Ok(base), Ok(numerator), Ok(denominator)) = (
        to_scaled_i64(lhs, scale),
        to_scaled_i64(mul, price_scale),
        to_scaled_i64(div, price_scale),
    ) {
        let product = i128::from(base) * i128::from(numerator);
        let denominator = i128::from(denominator);
        let quotient = product / denominator;
        let remainder = product % denominator;
        let rounded = if remainder.abs() * 2 >= denominator.abs() {
            quotient + product.signum() * denominator.signum()
        } else {
            quotient
        };
        return Decimal::try_from_i128_with_scale(rounded, scale)
            .map_err(|_| CoreError::DecimalOverflow);
    }
    let quotient = lhs
        .checked_mul(mul)
        .and_then(|p| p.checked_div(div))
        .ok_or(CoreError::DecimalOverflow)?;
    round_half_up(quotient, scale)
}

/// Losslessly converts `value` to a Parquet `DECIMAL(18, scale)` unscaled `i64`.
pub fn to_scaled_i64(value: Decimal, scale: u32) -> Result<i64, CoreError> {
    ensure_valid_scale(scale)?;
    let norm = value.normalize();
    if norm.scale() > scale {
        return Err(CoreError::InvalidDecimal(format!(
            "value {value} exceeds scale {scale}"
        )));
    }
    let raw = norm
        .mantissa()
        .checked_mul(10_i128.pow(scale - norm.scale()))
        .ok_or(CoreError::DecimalOverflow)?;
    if raw.unsigned_abs() > MAX_ABS_RAW as u128 {
        return Err(CoreError::DecimalOverflow);
    }
    Ok(raw as i64)
}

/// Constructs a `Decimal` from a Parquet `DECIMAL(18, scale)` unscaled `i64`.
pub fn from_scaled_i64(raw: i64, scale: u32) -> Result<Decimal, CoreError> {
    ensure_valid_scale(scale)?;
    if raw.unsigned_abs() > MAX_ABS_RAW as u64 {
        return Err(CoreError::DecimalOverflow);
    }
    Ok(Decimal::new(raw, scale))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flexible_decimal_parsing() {
        for (literal, expected) in [
            ("1.23e-5", "0.0000123"),
            ("-7.3E+2", "-730"),
            ("1.2", "1.2"),
        ] {
            assert_eq!(
                parse_decimal_flexible(literal),
                parse_decimal_exact(expected)
            );
        }
        assert!(parse_decimal_flexible("-0e-5").unwrap().is_sign_positive());
        for invalid in ["1_0e2", "1e", " 1e2", "1e-99", "NaN"] {
            assert!(parse_decimal_flexible(invalid).is_err());
        }
    }

    #[test]
    fn exact_parsing_and_parquet_scaling() {
        let zero = parse_decimal_exact("-0.0000").unwrap();
        assert_eq!(zero, Decimal::ZERO);
        assert!(zero.is_sign_positive());
        assert_eq!(to_scaled_i64(zero, PRICE_SCALE).unwrap(), 0);

        for bad in [" 1.23", "1.23 ", "1_000.00", "1e2", ""] {
            assert!(
                parse_decimal_exact(bad).is_err(),
                "expected err for {bad:?}"
            );
        }

        let price = parse_decimal_exact("12.340000").unwrap();
        let raw_p = to_scaled_i64(price, PRICE_SCALE).unwrap();
        assert_eq!(raw_p, 123_400);
        assert_eq!(from_scaled_i64(raw_p, PRICE_SCALE).unwrap(), price);

        let div = parse_decimal_exact("0.12345678").unwrap();
        let raw_d = to_scaled_i64(div, DIVIDEND_SCALE).unwrap();
        assert_eq!(raw_d, 12_345_678);
        assert_eq!(from_scaled_i64(raw_d, DIVIDEND_SCALE).unwrap(), div);

        let factor = parse_decimal_exact("1.2962962846").unwrap();
        let raw_f = to_scaled_i64(factor, ADJ_FACTOR_SCALE).unwrap();
        assert_eq!(raw_f, 12_962_962_846);
        assert_eq!(from_scaled_i64(raw_f, ADJ_FACTOR_SCALE).unwrap(), factor);

        assert!(to_scaled_i64(parse_decimal_exact("12.34001").unwrap(), PRICE_SCALE).is_err());

        let max_d = from_scaled_i64(MAX_ABS_RAW, PRICE_SCALE).unwrap();
        let min_d = from_scaled_i64(-MAX_ABS_RAW, PRICE_SCALE).unwrap();
        assert_eq!(to_scaled_i64(max_d, PRICE_SCALE).unwrap(), MAX_ABS_RAW);
        assert_eq!(to_scaled_i64(min_d, PRICE_SCALE).unwrap(), -MAX_ABS_RAW);

        assert!(from_scaled_i64(MAX_ABS_RAW + 1, PRICE_SCALE).is_err());
        assert!(from_scaled_i64(i64::MIN, PRICE_SCALE).is_err());
        assert!(to_scaled_i64(Decimal::MAX, PRICE_SCALE).is_err());
        assert!(from_scaled_i64(1, DECIMAL_PRECISION + 1).is_err());
    }

    #[test]
    fn round_half_up_ties_and_negative_zero() {
        assert_eq!(
            round_half_up(parse_decimal_exact("12.34005").unwrap(), PRICE_SCALE).unwrap(),
            parse_decimal_exact("12.3401").unwrap()
        );
        assert_eq!(
            round_half_up(parse_decimal_exact("-12.34005").unwrap(), PRICE_SCALE).unwrap(),
            parse_decimal_exact("-12.3401").unwrap()
        );
        let neg_tiny_rounded =
            round_half_up(parse_decimal_exact("-0.00004").unwrap(), PRICE_SCALE).unwrap();
        assert_eq!(neg_tiny_rounded, Decimal::ZERO);
        assert!(neg_tiny_rounded.is_sign_positive());
        assert!(round_half_up(Decimal::ONE, DECIMAL_PRECISION + 1).is_err());
    }

    #[test]
    fn round_to_tick_half_up_vs_bankers() {
        let tick_stock = parse_decimal_exact("0.01").unwrap();
        let tick_etf = parse_decimal_exact("0.001").unwrap();
        let pct_10 = parse_decimal_exact("1.10").unwrap();

        let p1 = parse_decimal_exact("10.15").unwrap() * pct_10;
        assert_eq!(
            round_to_tick_half_up(p1, tick_stock).unwrap(),
            parse_decimal_exact("11.17").unwrap()
        );

        let p2 = parse_decimal_exact("10.05").unwrap() * pct_10;
        assert_eq!(
            round_to_tick_half_up(p2, tick_stock).unwrap(),
            parse_decimal_exact("11.06").unwrap()
        );

        let etf_p = parse_decimal_exact("1.235").unwrap() * pct_10;
        assert_eq!(
            round_to_tick_half_up(etf_p, tick_etf).unwrap(),
            parse_decimal_exact("1.359").unwrap()
        );

        assert!(round_to_tick_half_up(Decimal::ONE, Decimal::ZERO).is_err());
        assert!(
            round_to_tick_half_up(Decimal::ONE, parse_decimal_exact("-0.01").unwrap()).is_err()
        );
    }

    #[test]
    fn mul_div_adj_factor_and_forward_adjustment() {
        let f_prev = parse_decimal_exact("1.2345678901").unwrap();
        let close_prev = parse_decimal_exact("10.50").unwrap();
        let pre_close = parse_decimal_exact("10.00").unwrap();

        let f_curr =
            mul_div_round_half_up(f_prev, close_prev, pre_close, ADJ_FACTOR_SCALE).unwrap();
        assert_eq!(f_curr, parse_decimal_exact("1.2962962846").unwrap());

        let p_adj = mul_div_round_half_up(close_prev, f_prev, f_curr, PRICE_SCALE).unwrap();
        assert_eq!(p_adj, parse_decimal_exact("10.0000").unwrap());

        assert_eq!(
            mul_div_round_half_up(f_prev, close_prev, Decimal::ZERO, ADJ_FACTOR_SCALE),
            Err(CoreError::DivisionByZero)
        );
    }
}
