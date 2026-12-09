use crate::{CoreError, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShareCapital {
    pub security_id: SecurityId,
    pub change_date: TradeDate,
    pub total_shares: i64,
    pub circulating_shares: i64,
}

impl ShareCapital {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.total_shares <= 0 {
            return Err(CoreError::InvalidShareCapital(
                "total_shares must be positive".into(),
            ));
        }
        if !(0..=self.total_shares).contains(&self.circulating_shares) {
            return Err(CoreError::InvalidShareCapital(
                "circulating_shares must be between zero and total_shares".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_share_counts() {
        let mut row = ShareCapital {
            security_id: "600000.SH".parse().unwrap(),
            change_date: "2024-01-02".parse().unwrap(),
            total_shares: 100,
            circulating_shares: 0,
        };
        for (total, circulating) in [(100, 0), (100, 60), (100, 100)] {
            row.total_shares = total;
            row.circulating_shares = circulating;
            assert_eq!(row.validate(), Ok(()));
        }
        for (total, circulating) in [(0, 0), (-1, 0), (100, -1), (100, 101)] {
            row.total_shares = total;
            row.circulating_shares = circulating;
            assert!(matches!(
                row.validate(),
                Err(CoreError::InvalidShareCapital(_))
            ));
        }
    }
}
