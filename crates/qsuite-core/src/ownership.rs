use std::fmt;
use std::str::FromStr;

use crate::{CALENDAR_START_DATE, CoreError, SecurityId, TradeDate};

/// Earliest historical trade date covered by the frozen `security_ownership` PIT baseline.
pub const SECURITY_OWNERSHIP_START_DATE: (i32, u8, u8) = (2010, 1, 4);

/// Point-in-time enterprise ownership classification derived from actual controller disclosures.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OwnershipType {
    /// Central state-owned enterprise (SASAC / Ministry of Finance / Central Huijin / SOE group).
    CentralSoe = 1,
    /// Local state-owned enterprise (provincial / municipal / district SASAC or government).
    LocalSoe = 2,
    /// Privately controlled enterprise (domestic natural person / family / private group).
    Private = 3,
    /// Foreign or HK/Macao/Taiwan controlled enterprise.
    Foreign = 4,
    /// No actual controller / dispersed public ownership (e.g., Gree Electric post-2020).
    NoController = 5,
    /// Collective, university, research institute, or other ownership form.
    Other = 6,
}

impl OwnershipType {
    pub const ALL: [Self; 6] = [
        Self::CentralSoe,
        Self::LocalSoe,
        Self::Private,
        Self::Foreign,
        Self::NoController,
        Self::Other,
    ];

    /// Canonical snake_case literal stored in Parquet and baseline metadata.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CentralSoe => "central_soe",
            Self::LocalSoe => "local_soe",
            Self::Private => "private",
            Self::Foreign => "foreign",
            Self::NoController => "no_controller",
            Self::Other => "other",
        }
    }

    pub const fn as_parquet_str(self) -> &'static str {
        self.as_str()
    }

    pub fn from_parquet_str(s: &str) -> Result<Self, CoreError> {
        match s {
            "central_soe" => Ok(Self::CentralSoe),
            "local_soe" => Ok(Self::LocalSoe),
            "private" => Ok(Self::Private),
            "foreign" => Ok(Self::Foreign),
            "no_controller" => Ok(Self::NoController),
            "other" => Ok(Self::Other),
            _ => Err(CoreError::InvalidEnumValue {
                kind: "OwnershipType",
                value: s.to_owned(),
            }),
        }
    }

    /// Returns `true` for central or local state-owned enterprises.
    pub const fn is_soe(self) -> bool {
        matches!(self, Self::CentralSoe | Self::LocalSoe)
    }
}

impl fmt::Display for OwnershipType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for OwnershipType {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_parquet_str(s)
    }
}

/// Half-open `[in_date, out_date)` PIT ownership interval anchored to announcement dates.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityOwnership {
    pub security_id: SecurityId,
    pub in_date: TradeDate,
    pub out_date: Option<TradeDate>,
    pub ownership_type: OwnershipType,
    pub controller_name: String,
}

impl SecurityOwnership {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.in_date < CALENDAR_START_DATE {
            return Err(CoreError::InvalidSecurityOwnership(format!(
                "in_date {} before calendar start {CALENDAR_START_DATE}",
                self.in_date
            )));
        }
        if self.out_date.is_some_and(|end| end <= self.in_date) {
            return Err(CoreError::InvalidSecurityOwnership(
                "empty or reversed interval".into(),
            ));
        }
        if self.controller_name.trim() != self.controller_name {
            return Err(CoreError::InvalidSecurityOwnership(format!(
                "untrimmed controller_name {:?}",
                self.controller_name
            )));
        }
        if self.ownership_type == OwnershipType::NoController {
            if !self.controller_name.is_empty() {
                return Err(CoreError::InvalidSecurityOwnership(format!(
                    "NoController must have empty controller_name, got {:?}",
                    self.controller_name
                )));
            }
        } else if self.controller_name.is_empty() {
            return Err(CoreError::InvalidSecurityOwnership(format!(
                "{} requires non-empty controller_name",
                self.ownership_type
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ownership_type_round_trip_and_is_soe() {
        for kind in OwnershipType::ALL {
            let s = kind.as_str();
            assert_eq!(kind.to_string(), s);
            assert_eq!(OwnershipType::from_parquet_str(s).unwrap(), kind);
            assert_eq!(s.parse::<OwnershipType>().unwrap(), kind);
            assert_eq!(
                kind.is_soe(),
                matches!(kind, OwnershipType::CentralSoe | OwnershipType::LocalSoe)
            );
        }
        assert!(OwnershipType::from_parquet_str("soe").is_err());
        assert_eq!(SECURITY_OWNERSHIP_START_DATE, (2010, 1, 4));
    }

    #[test]
    fn security_ownership_validation_edges() {
        let id = SecurityId::parse("000651.SZ").unwrap();
        let d1: TradeDate = "2019-04-29".parse().unwrap();
        let d2: TradeDate = "2020-02-04".parse().unwrap();
        let ok_soe = SecurityOwnership {
            security_id: id,
            in_date: d1,
            out_date: Some(d2),
            ownership_type: OwnershipType::LocalSoe,
            controller_name: "珠海市国资委".into(),
        };
        assert!(ok_soe.validate().is_ok());

        let ok_none = SecurityOwnership {
            security_id: id,
            in_date: d2,
            out_date: None,
            ownership_type: OwnershipType::NoController,
            controller_name: String::new(),
        };
        assert!(ok_none.validate().is_ok());

        let mut bad_date = ok_soe.clone();
        bad_date.in_date = "1989-12-31".parse().unwrap();
        assert!(bad_date.validate().is_err());

        let mut bad_interval = ok_soe.clone();
        bad_interval.out_date = Some(d1);
        assert!(bad_interval.validate().is_err());

        let mut bad_trim = ok_soe.clone();
        bad_trim.controller_name = " 珠海市国资委 ".into();
        assert!(bad_trim.validate().is_err());

        let mut bad_empty = ok_soe;
        bad_empty.controller_name = String::new();
        assert!(bad_empty.validate().is_err());

        let mut bad_no_ctrl = ok_none;
        bad_no_ctrl.controller_name = "珠海明骏".into();
        assert!(bad_no_ctrl.validate().is_err());
        assert!(
            CoreError::InvalidSecurityOwnership("bad".into())
                .to_string()
                .contains("invalid security ownership")
        );
    }
}
