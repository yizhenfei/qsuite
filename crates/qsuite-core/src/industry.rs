use crate::{CoreError, SecurityId, TradeDate};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityIndustry {
    pub security_id: SecurityId,
    pub in_date: TradeDate,
    pub out_date: Option<TradeDate>,
    pub sector: String,
    pub industry: String,
    pub subindustry: String,
}

impl SecurityIndustry {
    pub fn validate(&self) -> Result<(), CoreError> {
        for name in [&self.sector, &self.industry, &self.subindustry] {
            if name.trim() != name || matches!(name.as_str(), "" | "未分类" | "其他") {
                return Err(CoreError::InvalidSecurityIndustry(format!(
                    "invalid name {name:?}"
                )));
            }
        }
        if self.out_date.is_some_and(|end| end <= self.in_date) {
            return Err(CoreError::InvalidSecurityIndustry(
                "empty or reversed interval".into(),
            ));
        }
        Ok(())
    }
}
