use chrono::{TimeZone, Utc};
use proptest::prelude::*;
use qsuite_pricing::{
    ModelPriceSchedule, PriceRates, PricingDiffItem, TierRule, TimeWindow, Weekday,
    checked_calculate_cost, default_deepseek_schedules, diff_schedules, select_rates,
};
use rust_decimal::Decimal;

fn arb_rates() -> impl Strategy<Value = PriceRates> {
    (0..=100_000_i64, 0..=100_000_i64, 0..=100_000_i64).prop_map(|(hit, miss, output)| PriceRates {
        input_cache_hit_per_1m: Decimal::new(hit, 4),
        input_cache_miss_per_1m: Decimal::new(miss, 4),
        output_per_1m: Decimal::new(output, 4),
    })
}

fn overnight_schedule() -> ModelPriceSchedule {
    ModelPriceSchedule {
        model: "overnight-test".into(),
        currency: "CNY".into(),
        timezone_offset_minutes: 0,
        default_tier_name: "default".into(),
        default_tier: PriceRates {
            input_cache_hit_per_1m: Decimal::new(1, 0),
            input_cache_miss_per_1m: Decimal::new(2, 0),
            output_per_1m: Decimal::new(3, 0),
        },
        override_rules: vec![
            TierRule {
                name: "overnight_peak".into(),
                weekdays: vec![Weekday::Fri],
                exclude_cn_holidays: true,
                windows: vec![TimeWindow {
                    start: "22:00".into(),
                    end: "02:00".into(),
                }],
                rates: PriceRates {
                    input_cache_hit_per_1m: Decimal::new(10, 0),
                    input_cache_miss_per_1m: Decimal::new(20, 0),
                    output_per_1m: Decimal::new(30, 0),
                },
            },
            TierRule {
                name: "degenerate_equal".into(),
                weekdays: vec![Weekday::Mon],
                exclude_cn_holidays: false,
                windows: vec![TimeWindow {
                    start: "09:00".into(),
                    end: "09:00".into(),
                }],
                rates: PriceRates {
                    input_cache_hit_per_1m: Decimal::new(99, 0),
                    input_cache_miss_per_1m: Decimal::new(99, 0),
                    output_per_1m: Decimal::new(99, 0),
                },
            },
        ],
    }
}

proptest! {
    #![proptest_config(ProptestConfig {
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn checked_calculate_cost_nonnegative_and_monotonic(
        rates in arb_rates(),
        hit in 0..=100_000_000_u64,
        miss in 0..=100_000_000_u64,
        output in 0..=100_000_000_u64,
        dh in 0..=10_000_000_u64,
        dm in 0..=10_000_000_u64,
        dout in 0..=10_000_000_u64,
    ) {
        prop_assert_eq!(checked_calculate_cost(&rates, 0, 0, 0), Some(Decimal::ZERO));
        let base = checked_calculate_cost(&rates, hit, miss, output).unwrap();
        let bumped = checked_calculate_cost(&rates, hit + dh, miss + dm, output + dout).unwrap();
        prop_assert!(base >= Decimal::ZERO);
        prop_assert!(bumped >= base);
    }

    #[test]
    fn checked_calculate_cost_additive(
        rates in arb_rates(),
        h1 in 0..=50_000_000_u64,
        h2 in 0..=50_000_000_u64,
        m1 in 0..=50_000_000_u64,
        m2 in 0..=50_000_000_u64,
        o1 in 0..=50_000_000_u64,
        o2 in 0..=50_000_000_u64,
    ) {
        let c1 = checked_calculate_cost(&rates, h1, m1, o1).unwrap();
        let c2 = checked_calculate_cost(&rates, h2, m2, o2).unwrap();
        let combined = checked_calculate_cost(&rates, h1 + h2, m1 + m2, o1 + o2).unwrap();
        prop_assert_eq!(combined, c1 + c2);
    }

    #[test]
    fn select_rates_respects_holiday_and_overnight_windows(
        day_offset in 0..7_u32,
        minute in 0..1440_u32,
        is_cn_holiday in any::<bool>(),
    ) {
        // 2026-12-14 is a Monday.
        let base = Utc.with_ymd_and_hms(2026, 12, 14, 0, 0, 0).unwrap();
        let ts = base + chrono::Duration::days(i64::from(day_offset))
            + chrono::Duration::minutes(i64::from(minute));

        let schedule = overnight_schedule();
        let (tier, _rates) = select_rates(&schedule, ts, is_cn_holiday);
        let in_overnight =
            (day_offset == 4 && minute >= 22 * 60) || (day_offset == 5 && minute < 2 * 60);
        let expected = if in_overnight && !is_cn_holiday {
            "overnight_peak"
        } else {
            "default"
        };
        prop_assert_eq!(tier, expected);

        for ds in default_deepseek_schedules() {
            let (name, _r) = select_rates(&ds, ts, is_cn_holiday);
            let valid = name == ds.default_tier_name
                || ds.override_rules.iter().any(|rule| rule.name == name);
            prop_assert!(valid, "unknown tier {name} for {}", ds.model);
            if is_cn_holiday {
                let holiday_rule_fired = ds
                    .override_rules
                    .iter()
                    .any(|rule| rule.name == name && rule.exclude_cn_holidays);
                prop_assert!(
                    !holiday_rule_fired,
                    "holiday-excluded rule {name} fired on holiday"
                );
            }
        }
    }
}

fn diff_rule(name: &str, weekday: Weekday, output_per_1m: Decimal) -> TierRule {
    TierRule {
        name: name.into(),
        weekdays: vec![weekday],
        exclude_cn_holidays: false,
        windows: vec![TimeWindow {
            start: "09:00".into(),
            end: "17:00".into(),
        }],
        rates: PriceRates {
            input_cache_hit_per_1m: Decimal::new(1, 0),
            input_cache_miss_per_1m: Decimal::new(2, 0),
            output_per_1m,
        },
    }
}

fn diff_schedule(rules: Vec<TierRule>) -> ModelPriceSchedule {
    ModelPriceSchedule {
        model: "diff-test".into(),
        currency: "CNY".into(),
        timezone_offset_minutes: 0,
        default_tier_name: "default".into(),
        default_tier: PriceRates {
            input_cache_hit_per_1m: Decimal::new(1, 0),
            input_cache_miss_per_1m: Decimal::new(2, 0),
            output_per_1m: Decimal::new(3, 0),
        },
        override_rules: rules,
    }
}

#[test]
fn diff_schedules_handles_equal_and_unequal_override_rule_lengths() {
    let r0 = diff_rule("alpha", Weekday::Mon, Decimal::new(10, 0));
    let r0_changed = diff_rule("alpha", Weekday::Mon, Decimal::new(25, 0));
    let r1 = diff_rule("beta", Weekday::Tue, Decimal::new(20, 0));

    let base = diff_schedule(vec![r0.clone(), r1.clone()]);
    assert!(diff_schedules(std::slice::from_ref(&base), std::slice::from_ref(&base)).is_empty());

    // Equal-length override_rules must diff element-by-element.
    let eq_changed = diff_schedule(vec![r0_changed, r1.clone()]);
    let eq_items: Vec<PricingDiffItem> = diff_schedules(&[base], &[eq_changed]);
    assert_eq!(eq_items.len(), 1);
    assert_eq!(eq_items[0].change_kind, "changed");
    assert_eq!(eq_items[0].field, "override_rules[0].rates.output_per_1m");

    // Unequal-length override_rules with identical prefix must emit array-level diff.
    let short = diff_schedule(vec![r0.clone()]);
    let long = diff_schedule(vec![r0, r1]);
    for (old, new) in [(&short, &long), (&long, &short)] {
        let items = diff_schedules(std::slice::from_ref(old), std::slice::from_ref(new));
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].change_kind, "changed");
        assert_eq!(items[0].field, "override_rules");
    }
}
