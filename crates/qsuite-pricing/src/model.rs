use crate::PricingError;
use chrono::{FixedOffset, NaiveTime, Timelike};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceRates {
    #[serde(with = "rust_decimal::serde::str")]
    pub input_cache_hit_per_1m: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub input_cache_miss_per_1m: Decimal,
    #[serde(with = "rust_decimal::serde::str")]
    pub output_per_1m: Decimal,
}

impl PriceRates {
    fn validate(&self) -> Result<(), PricingError> {
        if [
            self.input_cache_hit_per_1m,
            self.input_cache_miss_per_1m,
            self.output_per_1m,
        ]
        .into_iter()
        .any(|rate| rate < Decimal::ZERO)
        {
            return Err(PricingError::Invalid("rates must be non-negative".into()));
        }
        Ok(())
    }

    fn normalize(&mut self) {
        self.input_cache_hit_per_1m = self.input_cache_hit_per_1m.normalize();
        self.input_cache_miss_per_1m = self.input_cache_miss_per_1m.normalize();
        self.output_per_1m = self.output_per_1m.normalize();
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeWindow {
    pub start: String,
    pub end: String,
}

impl TimeWindow {
    pub(crate) fn minutes(&self) -> Option<(u32, u32)> {
        fn minute(text: &str) -> Option<u32> {
            if text.len() != 5
                || text.as_bytes()[2] != b':'
                || !text
                    .bytes()
                    .enumerate()
                    .all(|(index, byte)| index == 2 || byte.is_ascii_digit())
            {
                return None;
            }
            let time = NaiveTime::parse_from_str(text, "%H:%M").ok()?;
            Some(time.num_seconds_from_midnight() / 60)
        }
        let start = minute(&self.start)?;
        let end = minute(&self.end)?;
        (start != end).then_some((start, end))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Weekday {
    Mon,
    Tue,
    Wed,
    Thu,
    Fri,
    Sat,
    Sun,
}

impl Weekday {
    pub(crate) fn from_chrono(day: chrono::Weekday) -> Self {
        [
            Self::Mon,
            Self::Tue,
            Self::Wed,
            Self::Thu,
            Self::Fri,
            Self::Sat,
            Self::Sun,
        ][day.num_days_from_monday() as usize]
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierRule {
    pub name: String,
    pub weekdays: Vec<Weekday>,
    #[serde(default)]
    pub exclude_cn_holidays: bool,
    pub windows: Vec<TimeWindow>,
    pub rates: PriceRates,
}

const DAY_MINUTES: u32 = 24 * 60;
const WEEK_MINUTES: u32 = 7 * DAY_MINUTES;

fn split_at_boundary(start: u32, end: u32, boundary: u32) -> [(u32, u32); 2] {
    if end > boundary {
        [(start, boundary), (0, end - boundary)]
    } else {
        [(start, end), (0, 0)]
    }
}

fn overlaps((a, b): (u32, u32), (c, d): (u32, u32)) -> bool {
    a.max(c) < b.min(d)
}

impl TierRule {
    fn weekly_intervals(&self) -> Vec<(u32, u32)> {
        let mut days = self.weekdays.clone();
        days.sort_unstable();
        days.dedup();
        days.into_iter()
            .flat_map(|day| {
                self.windows
                    .iter()
                    .filter_map(TimeWindow::minutes)
                    .flat_map(move |(start, end)| {
                        let base = day as u32 * DAY_MINUTES;
                        let end = if end < start { end + DAY_MINUTES } else { end };
                        split_at_boundary(base + start, base + end, WEEK_MINUTES)
                    })
            })
            .collect()
    }

    fn validate(&self) -> Result<(), PricingError> {
        if self.name.trim().is_empty() || self.weekdays.is_empty() || self.windows.is_empty() {
            return Err(PricingError::Invalid(
                "tier rules require a name, weekdays and windows".into(),
            ));
        }
        self.rates.validate()?;
        for window in &self.windows {
            if window.minutes().is_none() {
                return Err(PricingError::Invalid(format!(
                    "invalid time window {}–{}",
                    window.start, window.end
                )));
            }
        }
        let mut intervals = self.weekly_intervals();
        intervals.retain(|(start, end)| start < end);
        intervals.sort_unstable();
        if intervals.windows(2).any(|pair| overlaps(pair[0], pair[1])) {
            return Err(PricingError::Invalid(format!(
                "overlapping windows in tier {}",
                self.name
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelPriceSchedule {
    pub model: String,
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default = "default_timezone")]
    pub timezone_offset_minutes: i32,
    #[serde(default = "default_tier_name")]
    pub default_tier_name: String,
    pub default_tier: PriceRates,
    #[serde(default)]
    pub override_rules: Vec<TierRule>,
}

fn default_currency() -> String {
    "CNY".into()
}
fn default_timezone() -> i32 {
    480
}
fn default_tier_name() -> String {
    "off_peak".into()
}

impl ModelPriceSchedule {
    pub fn offset(&self) -> Option<FixedOffset> {
        self.timezone_offset_minutes
            .checked_mul(60)
            .and_then(FixedOffset::east_opt)
    }

    pub fn validate(&self) -> Result<(), PricingError> {
        if self.model.trim().is_empty()
            || self.currency.trim().is_empty()
            || self.default_tier_name.trim().is_empty()
        {
            return Err(PricingError::Invalid(
                "model, currency and default tier name are required".into(),
            ));
        }
        if self.offset().is_none() {
            return Err(PricingError::Invalid(
                "timezone offset must be within ±23:59".into(),
            ));
        }
        self.default_tier.validate()?;
        for rule in &self.override_rules {
            rule.validate()?;
        }
        Ok(())
    }

    pub fn canonicalize(&self) -> Self {
        let mut schedule = self.clone();
        schedule.default_tier.normalize();
        for rule in &mut schedule.override_rules {
            rule.weekdays.sort_unstable();
            rule.weekdays.dedup();
            rule.windows.sort_unstable();
            rule.rates.normalize();
        }
        let mut remaining: Vec<_> = schedule
            .override_rules
            .drain(..)
            .map(|rule| {
                let key = serde_json::to_string(&rule).expect("serializable pricing tier");
                let intervals = rule.weekly_intervals();
                (key, intervals, rule)
            })
            .collect();
        while !remaining.is_empty() {
            let next = (0..remaining.len())
                .filter(|&index| {
                    let intervals = &remaining[index].1;
                    !remaining[..index].iter().any(|(_, earlier, _)| {
                        earlier
                            .iter()
                            .any(|&left| intervals.iter().any(|&right| overlaps(left, right)))
                    })
                })
                .min_by_key(|&index| &remaining[index].0)
                .expect("first rule has no predecessor");
            schedule.override_rules.push(remaining.remove(next).2);
        }
        schedule
    }
}

pub fn default_deepseek_schedules() -> Vec<ModelPriceSchedule> {
    fn rates(hit: i64, miss: i64, output: i64) -> PriceRates {
        PriceRates {
            input_cache_hit_per_1m: Decimal::new(hit, 2),
            input_cache_miss_per_1m: Decimal::new(miss, 2),
            output_per_1m: Decimal::new(output, 2),
        }
    }
    [
        ("deepseek-flash", rates(4, 200, 800), rates(2, 100, 400)),
        (
            "deepseek-v4-pro",
            rates(30, 900, 2700),
            rates(15, 450, 1350),
        ),
    ]
    .into_iter()
    .map(|(model, peak, default_tier)| ModelPriceSchedule {
        model: model.into(),
        currency: default_currency(),
        timezone_offset_minutes: default_timezone(),
        default_tier_name: default_tier_name(),
        default_tier,
        override_rules: vec![TierRule {
            name: "peak".into(),
            weekdays: vec![
                Weekday::Mon,
                Weekday::Tue,
                Weekday::Wed,
                Weekday::Thu,
                Weekday::Fri,
            ],
            exclude_cn_holidays: true,
            windows: [("09:00", "12:00"), ("14:00", "18:00")]
                .into_iter()
                .map(|(start, end)| TimeWindow {
                    start: start.into(),
                    end: end.into(),
                })
                .collect(),
            rates: peak,
        }],
    })
    .collect()
}

pub fn default_kimi_schedules() -> Vec<ModelPriceSchedule> {
    fn rates(hit: i64, miss: i64, output: i64) -> PriceRates {
        PriceRates {
            input_cache_hit_per_1m: Decimal::new(hit, 2),
            input_cache_miss_per_1m: Decimal::new(miss, 2),
            output_per_1m: Decimal::new(output, 2),
        }
    }
    [
        ("kimi-k3.1-pro", rates(130, 1300, 6800)),
        ("kimi-k3.1-pro-highspeed", rates(260, 2600, 13600)),
    ]
    .into_iter()
    .map(|(model, default_tier)| ModelPriceSchedule {
        model: model.into(),
        currency: default_currency(),
        timezone_offset_minutes: default_timezone(),
        default_tier_name: "standard".into(),
        default_tier,
        override_rules: Vec::new(),
    })
    .collect()
}

pub fn default_volcengine_schedules() -> Vec<ModelPriceSchedule> {
    fn rates(hit: i64, miss: i64, output: i64) -> PriceRates {
        PriceRates {
            input_cache_hit_per_1m: Decimal::new(hit, 2),
            input_cache_miss_per_1m: Decimal::new(miss, 2),
            output_per_1m: Decimal::new(output, 2),
        }
    }
    [
        ("coze-2-2-turbo-261215", rates(15, 300, 1500)),
        ("doubao-seed-2-2-turbo-261215", rates(15, 300, 1500)),
    ]
    .into_iter()
    .map(|(model, default_tier)| ModelPriceSchedule {
        model: model.into(),
        currency: default_currency(),
        timezone_offset_minutes: default_timezone(),
        default_tier_name: "standard".into(),
        default_tier,
        override_rules: Vec::new(),
    })
    .collect()
}
