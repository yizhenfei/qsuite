use qsuite_core::{SecurityId, SettlementCycle};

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
    let t_plus_zero = code.starts_with("513") || code.starts_with("520") || contains(T_PLUS_ZERO);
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
