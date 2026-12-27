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

/// Official Shenwan (SW 2021) Level-1 industry 6-digit index code for a canonical sector name.
///
/// Returns `None` for non-canonical or unknown sector names.
pub fn sw_l1_sector_code(sector_name: &str) -> Option<&'static str> {
    match sector_name {
        "农林牧渔" => Some("801010"),
        "基础化工" => Some("801030"),
        "钢铁" => Some("801040"),
        "有色金属" => Some("801050"),
        "电子" => Some("801080"),
        "家用电器" => Some("801110"),
        "食品饮料" => Some("801120"),
        "纺织服饰" => Some("801130"),
        "轻工制造" => Some("801140"),
        "医药生物" => Some("801150"),
        "公用事业" => Some("801160"),
        "交通运输" => Some("801170"),
        "房地产" => Some("801180"),
        "商贸零售" => Some("801200"),
        "社会服务" => Some("801210"),
        "综合" => Some("801230"),
        "建筑材料" => Some("801710"),
        "建筑装饰" => Some("801720"),
        "电力设备" => Some("801730"),
        "国防军工" => Some("801740"),
        "计算机" => Some("801750"),
        "传媒" => Some("801760"),
        "通信" => Some("801770"),
        "银行" => Some("801780"),
        "非银金融" => Some("801790"),
        "汽车" => Some("801880"),
        "机械设备" => Some("801890"),
        "煤炭" => Some("801950"),
        "石油石化" => Some("801960"),
        "环保" => Some("801970"),
        "美容护理" => Some("801980"),
        _ => None,
    }
}

/// Point-in-time `SecurityIndustry` interval active on `date` (`in_date <= date < out_date`)
/// over non-overlapping rows sorted by `in_date`.
pub fn pit_industry_on(rows: &[SecurityIndustry], date: TradeDate) -> Option<&SecurityIndustry> {
    let idx = rows.partition_point(|row| row.in_date <= date);
    let row = idx.checked_sub(1).and_then(|i| rows.get(i))?;
    row.out_date.is_none_or(|out| date < out).then_some(row)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn sw_l1_sector_codes_cover_all_31_canonical_sectors_uniquely() {
        let sectors = [
            "农林牧渔",
            "基础化工",
            "钢铁",
            "有色金属",
            "电子",
            "家用电器",
            "食品饮料",
            "纺织服饰",
            "轻工制造",
            "医药生物",
            "公用事业",
            "交通运输",
            "房地产",
            "商贸零售",
            "社会服务",
            "综合",
            "建筑材料",
            "建筑装饰",
            "电力设备",
            "国防军工",
            "计算机",
            "传媒",
            "通信",
            "银行",
            "非银金融",
            "汽车",
            "机械设备",
            "煤炭",
            "石油石化",
            "环保",
            "美容护理",
        ];
        let mut codes = BTreeSet::new();
        for name in sectors {
            let code = sw_l1_sector_code(name).unwrap_or_else(|| panic!("missing code for {name}"));
            assert_eq!(code.len(), 6);
            assert!(code.starts_with("801"));
            assert!(codes.insert(code), "duplicate code {code}");
        }
        assert_eq!(codes.len(), 31);
        assert_eq!(sw_l1_sector_code("银行"), Some("801780"));
        assert_eq!(sw_l1_sector_code("电子"), Some("801080"));
        assert_eq!(sw_l1_sector_code(""), None);
        assert_eq!(sw_l1_sector_code("未知行业"), None);
    }

    #[test]
    fn pit_industry_on_respects_half_open_intervals_and_gaps() {
        let sec: SecurityId = "000001.SZ".parse().unwrap();
        let d = |s: &str| s.parse::<TradeDate>().unwrap();
        let rows = vec![
            SecurityIndustry {
                security_id: sec,
                in_date: d("2024-01-02"),
                out_date: Some(d("2024-01-04")),
                sector: "银行".into(),
                industry: "股份制银行".into(),
                subindustry: "股份制银行".into(),
            },
            SecurityIndustry {
                security_id: sec,
                in_date: d("2024-01-05"),
                out_date: None,
                sector: "电子".into(),
                industry: "半导体".into(),
                subindustry: "半导体".into(),
            },
        ];
        assert!(pit_industry_on(&rows, d("2024-01-01")).is_none());
        assert_eq!(
            pit_industry_on(&rows, d("2024-01-02")).map(|r| r.sector.as_str()),
            Some("银行")
        );
        assert_eq!(
            pit_industry_on(&rows, d("2024-01-03")).map(|r| r.sector.as_str()),
            Some("银行")
        );
        assert!(pit_industry_on(&rows, d("2024-01-04")).is_none());
        assert_eq!(
            pit_industry_on(&rows, d("2024-01-05")).map(|r| r.sector.as_str()),
            Some("电子")
        );
    }
}
