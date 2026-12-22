use crate::{Decimal, SecurityId, TradeDate};

/// Earliest historical trade date covered by the canonical A-share `minute_bar` dataset.
pub const MINUTE_BAR_START_DATE: (i32, u8, u8) = (2010, 1, 4);

/// Canonical unadjusted A-share intraday bar (1-minute or 5-minute).
///
/// Prices and turnover use fixed-point `Decimal` (scale 4) and volume uses integer shares.
/// `bar_time` encodes the local China market wall-clock label as `HHMM` (`930..=1130` or
/// `1300..=1500`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MinuteBar {
    pub security_id: SecurityId,
    pub trade_date: TradeDate,
    pub bar_time: i32,
    pub bar_mins: i32,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Decimal,
}

/// Returns `true` when `hhmm` is a valid regular-session A-share clock minute
/// within `09:30..=11:30` or `13:00..=15:00` (`Asia/Shanghai`, UTC+8).
pub const fn is_regular_minute_bar_time(hhmm: i32) -> bool {
    if hhmm < 0 {
        return false;
    }
    let minute = hhmm % 100;
    if minute >= 60 {
        return false;
    }
    (hhmm >= 930 && hhmm <= 1130) || (hhmm >= 1300 && hhmm <= 1500)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regular_session_clock_validation() {
        assert!(is_regular_minute_bar_time(930));
        assert!(is_regular_minute_bar_time(931));
        assert!(is_regular_minute_bar_time(1130));
        assert!(is_regular_minute_bar_time(1300));
        assert!(is_regular_minute_bar_time(1301));
        assert!(is_regular_minute_bar_time(1500));

        assert!(!is_regular_minute_bar_time(-1));
        assert!(!is_regular_minute_bar_time(929));
        assert!(!is_regular_minute_bar_time(960));
        assert!(!is_regular_minute_bar_time(1131));
        assert!(!is_regular_minute_bar_time(1259));
        assert!(!is_regular_minute_bar_time(1399));
        assert!(!is_regular_minute_bar_time(1501));
    }
}
