use crate::date::TradeDate;
use crate::error::CoreError;

/// Strictly increasing sequence of SSE/SZSE market trading dates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TradingCalendar {
    dates: Vec<TradeDate>,
}

impl TradingCalendar {
    /// Builds a `TradingCalendar` after verifying non-emptiness and strict ordering.
    pub fn new(dates: Vec<TradeDate>) -> Result<Self, CoreError> {
        if dates.is_empty() {
            return Err(CoreError::InvalidCalendar("empty calendar".into()));
        }
        for pair in dates.windows(2) {
            if pair[1] <= pair[0] {
                return Err(CoreError::InvalidCalendar(format!(
                    "{} >= {}",
                    pair[0], pair[1]
                )));
            }
        }
        Ok(Self { dates })
    }

    /// Returns all trading dates in ascending order.
    pub fn dates(&self) -> &[TradeDate] {
        &self.dates
    }
    /// Returns the total number of trading dates.
    pub fn len(&self) -> usize {
        self.dates.len()
    }
    /// Returns `true` if the calendar contains no dates.
    pub fn is_empty(&self) -> bool {
        self.dates.is_empty()
    }
    /// Returns the earliest trading date.
    pub fn first(&self) -> TradeDate {
        self.dates[0]
    }
    /// Returns the latest trading date.
    pub fn last(&self) -> TradeDate {
        self.dates[self.dates.len() - 1]
    }
    /// Returns `true` if `date` is an open trading day.
    pub fn contains(&self, date: TradeDate) -> bool {
        self.dates.binary_search(&date).is_ok()
    }

    /// Returns the latest trading date strictly before `date`, if any.
    pub fn prev_trade_date(&self, date: TradeDate) -> Option<TradeDate> {
        self.dates
            .partition_point(|&d| d < date)
            .checked_sub(1)
            .map(|i| self.dates[i])
    }

    /// Returns the earliest trading date strictly after `date`, if any.
    pub fn next_trade_date(&self, date: TradeDate) -> Option<TradeDate> {
        let idx = self.dates.partition_point(|&d| d <= date);
        self.dates.get(idx).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> TradeDate {
        s.parse().unwrap()
    }

    #[test]
    fn calendar_queries_and_validation() {
        let cal =
            TradingCalendar::new(vec![d("1990-12-19"), d("1990-12-20"), d("1990-12-24")]).unwrap();
        assert_eq!(cal.len(), 3);
        assert!(!cal.is_empty());
        assert_eq!(cal.first(), d("1990-12-19"));
        assert_eq!(cal.last(), d("1990-12-24"));
        assert!(cal.contains(d("1990-12-20")));
        assert!(!cal.contains(d("1990-12-22")));

        assert_eq!(cal.prev_trade_date(d("1990-12-19")), None);
        assert_eq!(cal.prev_trade_date(d("1990-12-22")), Some(d("1990-12-20")));
        assert_eq!(cal.prev_trade_date(d("1990-12-24")), Some(d("1990-12-20")));
        assert_eq!(cal.prev_trade_date(d("1990-12-25")), Some(d("1990-12-24")));

        assert_eq!(cal.next_trade_date(d("1990-12-18")), Some(d("1990-12-19")));
        assert_eq!(cal.next_trade_date(d("1990-12-20")), Some(d("1990-12-24")));
        assert_eq!(cal.next_trade_date(d("1990-12-22")), Some(d("1990-12-24")));
        assert_eq!(cal.next_trade_date(d("1990-12-24")), None);

        assert!(TradingCalendar::new(vec![]).is_err());
        assert!(TradingCalendar::new(vec![d("1990-12-19"), d("1990-12-19")]).is_err());
        assert!(TradingCalendar::new(vec![d("1990-12-20"), d("1990-12-19")]).is_err());
    }
}
