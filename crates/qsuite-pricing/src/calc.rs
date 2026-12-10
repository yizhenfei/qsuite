use crate::{ModelPriceSchedule, PriceRates, Weekday};
use chrono::{DateTime, Datelike, Timelike, Utc};
use rust_decimal::Decimal;

pub fn select_rates(
    schedule: &ModelPriceSchedule,
    utc_timestamp: DateTime<Utc>,
    is_cn_holiday: bool,
) -> (&str, &PriceRates) {
    let Some(offset) = schedule.offset() else {
        return (&schedule.default_tier_name, &schedule.default_tier);
    };
    let local = utc_timestamp.with_timezone(&offset);
    let day = local.weekday();
    let minute = local.num_seconds_from_midnight() / 60;
    for rule in &schedule.override_rules {
        if rule.exclude_cn_holidays && is_cn_holiday {
            continue;
        }
        let matches = rule
            .windows
            .iter()
            .filter_map(|window| window.minutes())
            .any(|(start, end)| {
                if start < end {
                    (start..end).contains(&minute)
                        && rule.weekdays.contains(&Weekday::from_chrono(day))
                } else {
                    (minute >= start && rule.weekdays.contains(&Weekday::from_chrono(day)))
                        || (minute < end
                            && rule.weekdays.contains(&Weekday::from_chrono(day.pred())))
                }
            });
        if matches {
            return (&rule.name, &rule.rates);
        }
    }
    (&schedule.default_tier_name, &schedule.default_tier)
}

pub fn checked_calculate_cost(
    rates: &PriceRates,
    hit: u64,
    miss: u64,
    output: u64,
) -> Option<Decimal> {
    let millions = |tokens| Decimal::from_i128_with_scale(i128::from(tokens), 6);
    millions(hit)
        .checked_mul(rates.input_cache_hit_per_1m)?
        .checked_add(millions(miss).checked_mul(rates.input_cache_miss_per_1m)?)?
        .checked_add(millions(output).checked_mul(rates.output_per_1m)?)
        .map(|cost| cost.normalize())
}

pub fn calculate_cost(rates: &PriceRates, hit: u64, miss: u64, output: u64) -> Decimal {
    checked_calculate_cost(rates, hit, miss, output).expect("cost exceeds Decimal range")
}
