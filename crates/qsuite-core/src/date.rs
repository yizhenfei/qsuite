use std::fmt;
use std::str::FromStr;

use chrono::{Datelike, NaiveDate};

use crate::error::CoreError;

const MIN_YEAR: i32 = 1;
const MAX_YEAR: i32 = 9999;

/// Official SSE launch date (`1990-12-19`), the start of the QSuite trading calendar.
pub const CALENDAR_START_DATE: TradeDate =
    TradeDate(NaiveDate::from_ymd_opt(1990, 12, 19).expect("valid constant date"));

/// Calendar date stored as Parquet `DATE32` (days since `1970-01-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TradeDate(NaiveDate);

impl TradeDate {
    /// Constructs a `TradeDate` from Gregorian `(year, month, day)`.
    pub fn from_ymd(year: i32, month: u8, day: u8) -> Result<Self, CoreError> {
        if !(MIN_YEAR..=MAX_YEAR).contains(&year) {
            return Err(CoreError::InvalidDate(format!(
                "{year:04}-{month:02}-{day:02}"
            )));
        }
        NaiveDate::from_ymd_opt(year, u32::from(month), u32::from(day))
            .map(Self)
            .ok_or_else(|| CoreError::InvalidDate(format!("{year:04}-{month:02}-{day:02}")))
    }

    /// Constructs a `TradeDate` from a Parquet `DATE32` offset since `1970-01-01`.
    pub fn from_days_since_epoch(days: i32) -> Result<Self, CoreError> {
        NaiveDate::from_epoch_days(days)
            .filter(|d| (MIN_YEAR..=MAX_YEAR).contains(&d.year()))
            .map(Self)
            .ok_or_else(|| CoreError::InvalidDate(format!("{days}")))
    }

    /// Returns the Parquet `DATE32` offset since `1970-01-01`.
    pub const fn days_since_epoch(self) -> i32 {
        self.0.to_epoch_days()
    }

    /// Returns the underlying `chrono::NaiveDate`.
    pub const fn as_naive_date(self) -> NaiveDate {
        self.0
    }

    /// Returns `(year, month, day)` in the Gregorian calendar.
    pub fn to_ymd(self) -> (i32, u8, u8) {
        (self.0.year(), self.0.month() as u8, self.0.day() as u8)
    }

    /// Returns the 4-digit year.
    pub fn year(self) -> i32 {
        self.0.year()
    }

    /// Returns the month (`1..=12`).
    pub fn month(self) -> u8 {
        self.0.month() as u8
    }

    /// Returns the day of month (`1..=31`).
    pub fn day(self) -> u8 {
        self.0.day() as u8
    }

    /// Returns the immediately preceding calendar day.
    pub fn prev_day(self) -> Result<Self, CoreError> {
        self.0
            .pred_opt()
            .filter(|d| (MIN_YEAR..=MAX_YEAR).contains(&d.year()))
            .map(Self)
            .ok_or_else(|| CoreError::InvalidDate("date underflow".into()))
    }

    /// Returns the immediately following calendar day.
    pub fn next_day(self) -> Result<Self, CoreError> {
        self.0
            .succ_opt()
            .filter(|d| (MIN_YEAR..=MAX_YEAR).contains(&d.year()))
            .map(Self)
            .ok_or_else(|| CoreError::InvalidDate("date overflow".into()))
    }
}

impl fmt::Display for TradeDate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for TradeDate {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let &[y0, y1, y2, y3, b'-', m0, m1, b'-', d0, d1] = s.as_bytes() else {
            return Err(CoreError::InvalidDate(s.to_owned()));
        };
        if ![y0, y1, y2, y3, m0, m1, d0, d1]
            .iter()
            .all(u8::is_ascii_digit)
        {
            return Err(CoreError::InvalidDate(s.to_owned()));
        }
        NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .ok()
            .filter(|d| (MIN_YEAR..=MAX_YEAR).contains(&d.year()))
            .map(Self)
            .ok_or_else(|| CoreError::InvalidDate(s.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_and_calendar_start_offsets() {
        let epoch = TradeDate::from_ymd(1970, 1, 1).unwrap();
        assert_eq!(epoch.days_since_epoch(), 0);
        assert_eq!(epoch.to_string(), "1970-01-01");
        assert_eq!(TradeDate::from_days_since_epoch(0).unwrap(), epoch);

        let pre_epoch = TradeDate::from_ymd(1969, 12, 31).unwrap();
        assert_eq!(pre_epoch.days_since_epoch(), -1);
        assert_eq!(pre_epoch.next_day().unwrap(), epoch);
        assert_eq!(epoch.prev_day().unwrap(), pre_epoch);

        assert_eq!(CALENDAR_START_DATE.days_since_epoch(), 7657);
        assert_eq!(CALENDAR_START_DATE.to_ymd(), (1990, 12, 19));
        assert_eq!(CALENDAR_START_DATE.to_string(), "1990-12-19");
        assert_eq!(
            CALENDAR_START_DATE.as_naive_date(),
            NaiveDate::from_ymd_opt(1990, 12, 19).unwrap()
        );
        assert_eq!(
            "1990-12-19".parse::<TradeDate>().unwrap(),
            CALENDAR_START_DATE
        );
    }

    #[test]
    fn leap_years_and_boundaries() {
        assert!(TradeDate::from_ymd(1900, 2, 29).is_err());
        assert!(TradeDate::from_ymd(2023, 2, 29).is_err());
        assert!(TradeDate::from_ymd(2000, 2, 29).is_ok());

        let leap = TradeDate::from_ymd(2024, 2, 29).unwrap();
        assert_eq!(leap.year(), 2024);
        assert_eq!(leap.month(), 2);
        assert_eq!(leap.day(), 29);
        assert_eq!(
            leap.next_day().unwrap(),
            TradeDate::from_ymd(2024, 3, 1).unwrap()
        );

        let min_d = TradeDate::from_ymd(1, 1, 1).unwrap();
        let max_d = TradeDate::from_ymd(9999, 12, 31).unwrap();
        assert!(min_d.prev_day().is_err());
        assert!(max_d.next_day().is_err());
    }

    #[test]
    fn reject_invalid_strings() {
        for bad in [
            "",
            "1990/12/19",
            "1990-12-1",
            " 1990-12-19",
            "+990-12-19",
            "2023-02-29",
            "0000-01-01",
            "2024-13-01",
        ] {
            assert!(
                bad.parse::<TradeDate>().is_err(),
                "expected err for {bad:?}"
            );
        }
    }
}
