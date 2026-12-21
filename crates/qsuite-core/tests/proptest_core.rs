use std::str::FromStr;

use proptest::prelude::*;
use qsuite_core::{
    CoreError, DECIMAL_PRECISION, Decimal, MAX_ABS_RAW, TradeDate, from_scaled_i64,
    mul_div_round_half_up, parse_decimal_exact, parse_decimal_flexible, round_half_up,
    round_to_tick_half_up, to_scaled_i64,
};

fn exact_mul_div_half_up(lhs: i64, mul: i64, div: i64, scale: u32) -> Decimal {
    let product = i128::from(lhs) * i128::from(mul);
    let denominator = i128::from(div);
    let quotient = product / denominator;
    let remainder = product % denominator;
    let rounded = if remainder.abs() * 2 >= denominator.abs() {
        quotient + product.signum() * denominator.signum()
    } else {
        quotient
    };
    Decimal::try_from_i128_with_scale(rounded, scale).expect("bounded rational result fits Decimal")
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn scaled_i64_roundtrip_and_scale_boundary(
        scale in 0..=DECIMAL_PRECISION,
        raw in -MAX_ABS_RAW..=MAX_ABS_RAW,
    ) {
        let dec = from_scaled_i64(raw, scale).unwrap();
        prop_assert_eq!(to_scaled_i64(dec, scale).unwrap(), raw);
        let max_scale_dec = from_scaled_i64(raw, DECIMAL_PRECISION).unwrap();
        prop_assert_eq!(to_scaled_i64(max_scale_dec, DECIMAL_PRECISION).unwrap(), raw);
    }

    #[test]
    fn scale_above_precision_is_rejected(
        scale in (DECIMAL_PRECISION + 1)..=28u32,
        raw in -1000..=1000i64,
    ) {
        prop_assert!(from_scaled_i64(raw, scale).is_err());
        prop_assert!(to_scaled_i64(Decimal::from(raw), scale).is_err());
        prop_assert!(round_half_up(Decimal::from(raw), scale).is_err());
        prop_assert!(mul_div_round_half_up(Decimal::ONE, Decimal::ONE, Decimal::ONE, scale).is_err());
    }

    #[test]
    fn parse_decimal_exact_and_flexible_roundtrip(
        mantissa in -1_000_000_000_000_i64..=1_000_000_000_000_i64,
        scale in 0..=12u32,
    ) {
        let value = Decimal::new(mantissa, scale);
        let text = value.to_string();
        prop_assert_eq!(parse_decimal_exact(&text).unwrap(), value);
        prop_assert_eq!(parse_decimal_flexible(&text).unwrap(), value);
    }

    #[test]
    fn round_half_up_invariants(
        a in -100_000_000_i64..=100_000_000_i64,
        b in -100_000_000_i64..=100_000_000_i64,
        in_scale in 0..=10u32,
        out_scale in 0..=6u32,
    ) {
        let x = Decimal::new(a, in_scale);
        let y = Decimal::new(b, in_scale);
        let rx = round_half_up(x, out_scale).unwrap();
        let ry = round_half_up(y, out_scale).unwrap();

        prop_assert_eq!(round_half_up(rx, out_scale).unwrap(), rx);
        prop_assert_eq!(round_half_up(-x, out_scale).unwrap(), -rx);
        if x <= y {
            prop_assert!(rx <= ry);
        } else {
            prop_assert!(rx >= ry);
        }
        let max_err = Decimal::new(5, out_scale + 1);
        prop_assert!((rx - x).abs() <= max_err);
    }

    #[test]
    fn round_to_tick_half_up_invariants(
        a in -10_000_000_i64..=10_000_000_i64,
        b in -10_000_000_i64..=10_000_000_i64,
        tick_raw in 1..=1_000_i64,
    ) {
        let x = Decimal::new(a, 6);
        let y = Decimal::new(b, 6);
        let tick = Decimal::new(tick_raw, 4);
        let rx = round_to_tick_half_up(x, tick).unwrap();
        let ry = round_to_tick_half_up(y, tick).unwrap();

        prop_assert_eq!(rx % tick, Decimal::ZERO);
        prop_assert_eq!(round_to_tick_half_up(-x, tick).unwrap(), -rx);
        if x <= y {
            prop_assert!(rx <= ry);
        } else {
            prop_assert!(rx >= ry);
        }
        prop_assert!((rx - x).abs() <= tick / Decimal::TWO);
    }

    #[test]
    fn mul_div_round_half_up_invariants(
        lhs in -1_000_000_i64..=1_000_000_i64,
        mul in -100_000_i64..=100_000_i64,
        div in -100_000_i64..=100_000_i64,
        scale in 0..=6u32,
    ) {
        let lhs_dec = Decimal::new(lhs, scale);
        let mul_dec = Decimal::new(mul, 2);
        if div == 0 {
            prop_assert!(matches!(
                mul_div_round_half_up(lhs_dec, mul_dec, Decimal::ZERO, scale),
                Err(CoreError::DivisionByZero)
            ));
            return Ok(());
        }
        let div_dec = Decimal::new(div, 2);
        let res = mul_div_round_half_up(lhs_dec, mul_dec, div_dec, scale).unwrap();
        prop_assert_eq!(res, exact_mul_div_half_up(lhs, mul, div, scale));
        prop_assert_eq!(
            mul_div_round_half_up(-lhs_dec, mul_dec, div_dec, scale).unwrap(),
            -res
        );
        if mul != 0 {
            prop_assert_eq!(
                mul_div_round_half_up(lhs_dec, mul_dec, mul_dec, scale).unwrap(),
                lhs_dec
            );
        }
        if lhs == 0 || mul == 0 {
            prop_assert_eq!(res, Decimal::ZERO);
        }
    }

    #[test]
    fn mul_div_exact_midpoint_ties_round_away_from_zero(
        k in -1_000_000_i64..=1_000_000_i64,
        neg_div in any::<bool>(),
        scale in 0..=4u32,
    ) {
        let odd = if k >= 0 { k * 2 + 1 } else { k * 2 - 1 };
        let lhs_dec = Decimal::new(odd, scale);
        let div = if neg_div { -2 } else { 2 };
        let div_dec = Decimal::from(div);
        let expected_int = (i128::from(odd) / i128::from(div))
            + (i128::from(odd).signum() * i128::from(div).signum());
        let expected = Decimal::try_from_i128_with_scale(expected_int, scale).unwrap();
        let actual = mul_div_round_half_up(lhs_dec, Decimal::ONE, div_dec, scale).unwrap();
        prop_assert_eq!(actual, expected);
    }

    #[test]
    fn trade_date_roundtrip_and_order(
        days_a in -25_567_i32..=47_846_i32,
        days_b in -25_567_i32..=47_846_i32,
    ) {
        let a = TradeDate::from_days_since_epoch(days_a).unwrap();
        let b = TradeDate::from_days_since_epoch(days_b).unwrap();
        prop_assert_eq!(a.days_since_epoch(), days_a);
        prop_assert_eq!(TradeDate::from_str(&a.to_string()).unwrap(), a);
        prop_assert_eq!(a.next_day().unwrap().prev_day().unwrap(), a);
        prop_assert_eq!(a.cmp(&b), days_a.cmp(&days_b));
    }
}
