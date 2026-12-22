use qsuite_core::{Exchange, FeeType, SecurityId, SettlementCycle};

const T_PLUS_ZERO: &[&str] = &[
    "跨境",
    "海外",
    "qdii",
    "港股",
    "恒生",
    "纳指",
    "纳斯达克",
    "标普",
    "日经",
    "德国",
    "法国",
    "沙特",
    "亚太",
    "美国",
    "黄金",
    "商品",
    "豆粕",
    "有色",
    "能源化工",
    "原油",
    "白银",
    "国债",
    "政金债",
    "城投债",
    "转债",
    "可转债",
    "短融",
    "信用债",
    "债券",
    "货币",
    "日利",
    "添益",
    "快线",
];
const MONEY_MARKET: &[&str] = &[
    "货币",
    "日利",
    "添益",
    "快线",
    "现钞",
    "保证金",
    "理财",
    "现金",
];
const MONEY_MARKET_EXCLUSIONS: &[&str] = &[
    "债",
    "信用",
    "黄金",
    "商品",
    "原油",
    "标普",
    "纳指",
    "恒生",
    "日经",
    "德国",
    "法国",
    "沙特",
    "东南亚",
    "短融",
];

fn is_money_market_code(id: SecurityId) -> bool {
    let code = id.code();
    match id.exchange() {
        Exchange::Sse => ("511600"..="511999").contains(&code),
        Exchange::Szse => matches!(code, "159001" | "159003" | "159005"),
        Exchange::Cffex | Exchange::Csi => false,
    }
}

fn is_money_market_excluded(name: &str) -> bool {
    MONEY_MARKET_EXCLUSIONS
        .iter()
        .any(|word| name.contains(word))
}

pub(crate) fn etf_fee_type(id: SecurityId, name: &str, cycle: SettlementCycle) -> FeeType {
    if cycle == SettlementCycle::TPlus0
        && !is_money_market_excluded(name)
        && (is_money_market_code(id) || MONEY_MARKET.iter().any(|word| name.contains(word)))
    {
        FeeType::MoneyMarketEtf
    } else {
        FeeType::Etf
    }
}

const LIMIT_20: &[&str] = &["科创", "创业板", "双创"];
const EQUITY: &[&str] = &[
    "股票型",
    "指数型-股票",
    "沪深300",
    "中证500",
    "中证1000",
    "上证50",
    "红利",
    "a500",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EtfClassification {
    pub settlement_cycle: SettlementCycle,
    pub is_limit_20: bool,
    pub needs_profile_fetch: bool,
}

pub fn classify_etf(
    id: SecurityId,
    name: &str,
    category_hint: Option<&str>,
    index_hint: Option<&str>,
    is_official_limit_20: bool,
) -> EtfClassification {
    let category = category_hint
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let text = [name, &category, index_hint.unwrap_or_default()]
        .join(" ")
        .to_ascii_lowercase();
    let contains = |keywords: &[&str]| keywords.iter().any(|word| text.contains(word));
    let code = id.code();
    let t_plus_zero = code.starts_with("513")
        || code.starts_with("520")
        || contains(T_PLUS_ZERO)
        || (is_money_market_code(id) && !is_money_market_excluded(name));
    let is_limit_20 = is_official_limit_20
        || code.starts_with("588")
        || code.starts_with("589")
        || contains(LIMIT_20);
    EtfClassification {
        settlement_cycle: if t_plus_zero {
            SettlementCycle::TPlus0
        } else {
            SettlementCycle::TPlus1
        },
        is_limit_20,
        needs_profile_fetch: !t_plus_zero
            && !is_limit_20
            && matches!(category.as_str(), "" | "etf-场内" | "其他" | "etf")
            && !contains(EQUITY),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn money_market_fee_requires_t0_and_excludes_bond_etfs() {
        for (code, name, expected) in [
            ("511880.SH", "银华日利", FeeType::MoneyMarketEtf),
            ("511990.SH", "华宝添益", FeeType::MoneyMarketEtf),
            ("511660.SH", "基金", FeeType::MoneyMarketEtf),
            ("159001.SZ", "基金", FeeType::MoneyMarketEtf),
            ("159003.SZ", "基金", FeeType::MoneyMarketEtf),
            ("159005.SZ", "基金", FeeType::MoneyMarketEtf),
            ("511010.SH", "国债ETF", FeeType::Etf),
            ("511260.SH", "十年国债ETF", FeeType::Etf),
            ("511090.SH", "三十年国债ETF", FeeType::Etf),
            ("518880.SH", "黄金ETF", FeeType::Etf),
            ("511999.SH", "信用债现金ETF", FeeType::Etf),
            ("510300.SH", "现金流ETF", FeeType::Etf),
        ] {
            let id = code.parse().unwrap();
            let class = classify_etf(id, name, None, None, false);
            assert_eq!(
                etf_fee_type(id, name, class.settlement_cycle),
                expected,
                "{code}"
            );
        }
        let id = "510300.SH".parse().unwrap();
        assert_eq!(
            etf_fee_type(id, "现金ETF", SettlementCycle::TPlus0),
            FeeType::MoneyMarketEtf
        );
    }
}
