use super::*;
use crate::{AuditEvent, AuditLog};
use qsuite_core::SecurityIndustry;

// SW 2021 sector and subsector names, without the display-only level suffix.
const TAXONOMY: &[(&str, &[&str])] = &[
    (
        "农林牧渔",
        &[
            "农业综合",
            "动物保健",
            "养殖业",
            "农产品加工",
            "饲料",
            "林业",
            "渔业",
            "种植业",
        ],
    ),
    (
        "基础化工",
        &[
            "非金属材料",
            "农化制品",
            "橡胶",
            "塑料",
            "化学纤维",
            "化学制品",
            "化学原料",
        ],
    ),
    ("钢铁", &["特钢", "普钢", "冶钢原料"]),
    (
        "有色金属",
        &["能源金属", "小金属", "贵金属", "工业金属", "金属新材料"],
    ),
    (
        "电子",
        &[
            "电子化学品",
            "消费电子",
            "其他电子",
            "光学光电子",
            "元件",
            "半导体",
        ],
    ),
    (
        "汽车",
        &["商用车", "乘用车", "摩托车及其他", "汽车服务", "汽车零部件"],
    ),
    (
        "家用电器",
        &[
            "其他家电",
            "家电零部件",
            "照明设备",
            "厨卫电器",
            "小家电",
            "黑色家电",
            "白色家电",
        ],
    ),
    (
        "食品饮料",
        &[
            "调味发酵品",
            "休闲食品",
            "饮料乳品",
            "非白酒",
            "白酒",
            "食品加工",
        ],
    ),
    ("纺织服饰", &["饰品", "服装家纺", "纺织制造"]),
    ("轻工制造", &["文娱用品", "家居用品", "包装印刷", "造纸"]),
    (
        "医药生物",
        &[
            "医疗服务",
            "医疗器械",
            "医药商业",
            "生物制品",
            "中药",
            "化学制药",
        ],
    ),
    ("公用事业", &["燃气", "电力"]),
    ("交通运输", &["航运港口", "航空机场", "铁路公路", "物流"]),
    ("房地产", &["房地产服务", "房地产开发"]),
    (
        "商贸零售",
        &["旅游零售", "互联网电商", "专业连锁", "一般零售", "贸易"],
    ),
    (
        "社会服务",
        &["教育", "旅游及景区", "酒店餐饮", "专业服务", "体育"],
    ),
    ("银行", &["农商行", "城商行", "股份制银行", "国有大型银行"]),
    ("非银金融", &["多元金融", "保险", "证券"]),
    ("综合", &["综合"]),
    ("建筑材料", &["装修建材", "玻璃玻纤", "水泥"]),
    (
        "建筑装饰",
        &[
            "工程咨询服务",
            "专业工程",
            "基础建设",
            "装修装饰",
            "房屋建设",
        ],
    ),
    (
        "电力设备",
        &[
            "电网设备",
            "电池",
            "风电设备",
            "光伏设备",
            "其他电源设备",
            "电机",
        ],
    ),
    (
        "机械设备",
        &["自动化设备", "工程机械", "轨交设备", "专用设备", "通用设备"],
    ),
    (
        "国防军工",
        &["军工电子", "航海装备", "地面兵装", "航空装备", "航天装备"],
    ),
    ("计算机", &["软件开发", "IT服务", "计算机设备"]),
    (
        "传媒",
        &[
            "电视广播",
            "出版",
            "数字媒体",
            "影视院线",
            "广告营销",
            "游戏",
        ],
    ),
    ("通信", &["通信设备", "通信服务"]),
    ("煤炭", &["焦炭", "煤炭开采"]),
    ("石油石化", &["炼化及贸易", "油服工程", "油气开采"]),
    ("环保", &["环保设备", "环境治理"]),
    ("美容护理", &["医疗美容", "化妆品", "个护用品"]),
];

pub(super) fn em_mapping(path: &str) -> Option<(&'static str, &'static str)> {
    let mut parts = path.split('-').map(str::trim);
    let category = parts.next()?;
    let group = parts.clone().next().unwrap_or_default();
    let sector = match (category, group) {
        ("金融", "银行") => "银行",
        ("金融", "非银行金融") => "非银金融",
        ("化石能源", "煤炭") => "煤炭",
        ("化石能源", "石油天然气") => "石油石化",
        ("信息技术", "计算机硬件" | "计算机软件") => "计算机",
        ("信息技术", "通信设备" | "通信服务") => "通信",
        ("交运设备", "汽车" | "摩托车") => "汽车",
        ("交运设备", "轨道交通设备" | "铁路设备") => "机械设备",
        ("公用事业", "环保" | "水务") => "环保",
        ("文化传媒", "教育") => "社会服务",
        ("轻工制造", "珠宝首饰") => "纺织服饰",
        (_, "化妆品" | "个护用品" | "医疗美容") => "美容护理",
        _ => match category {
            "建筑" => "建筑装饰",
            "建材" => "建筑材料",
            "家电" => "家用电器",
            "电子设备" => "电子",
            "国防与装备" => "国防军工",
            "文化传媒" => "传媒",
            "休闲、生活及专业服务" => "社会服务",
            "化工" => "基础化工",
            "电气设备" => "电力设备",
            "纺织服装" => "纺织服饰",
            "商业贸易" => "商贸零售",
            "休闲服务" => "社会服务",
            "医药医疗" => "医药生物",
            other => other,
        },
    };
    let &(sector, industries) = TAXONOMY.iter().find(|(s, _)| *s == sector)?;
    let industry = parts
        .rev()
        .find_map(|p| {
            let p = match p {
                "煤炭开采洗选" => "煤炭开采",
                "石油天然气开采" => "油气开采",
                "石油加工" | "石油天然气贸易" => "炼化及贸易",
                "计算机硬件" => "计算机设备",
                "计算机软件" => "软件开发",
                "电子元件" => "元件",
                "消费电子设备" => "消费电子",
                "半导体材料" => "半导体",
                "化肥农药" => "农化制品",
                "家具制造" => "家居用品",
                "中药生产" => "中药",
                "生物医药" => "生物制品",
                "化妆品制造" => "化妆品",
                "摩托车" => "摩托车及其他",
                "轨道交通设备" => "轨交设备",
                "公路铁路" => "铁路公路",
                "港口航运" => "航运港口",
                "输变电设备" => "电网设备",
                "太阳能" => "光伏设备",
                "风能" => "风电设备",
                "电池材料" => "电池",
                "地面装备" => "地面兵装",
                "房屋建筑" => "房屋建设",
                "铁矿石" => "冶钢原料",
                "啤酒" | "葡萄酒" => "非白酒",
                "调味品" => "调味发酵品",
                "酒店" | "餐饮" => "酒店餐饮",
                "景区" | "旅游服务" => "旅游及景区",
                "有线电视" => "电视广播",
                "营销服务" => "广告营销",
                "铁路运输" | "高速公路" => "铁路公路",
                other => other.trim_end_matches('Ⅱ'),
            };
            industries.iter().copied().find(|&s| s == p)
        })
        .unwrap_or(sector);
    Some((sector, industry))
}
fn csrc_mapping(raw: &str) -> Option<(&'static str, &'static str)> {
    let name = raw
        .trim()
        .trim_start_matches(|c: char| c.is_ascii_alphanumeric() || c.is_whitespace() || c == '-')
        .trim();
    let pair = match name {
        "农业" => ("农林牧渔", "种植业"),
        "林业" => ("农林牧渔", "林业"),
        "渔业" => ("农林牧渔", "渔业"),
        "畜牧业" => ("农林牧渔", "养殖业"),
        "农副食品加工业" => ("农林牧渔", "农产品加工"),
        "煤炭开采和洗选业" => ("煤炭", "煤炭开采"),
        "石油和天然气开采业" => ("石油石化", "油气开采"),
        "黑色金属冶炼和压延加工业" => ("钢铁", "钢铁"),
        "有色金属冶炼和压延加工业" => ("有色金属", "有色金属"),
        "化学纤维制造业" => ("基础化工", "化学纤维"),
        "食品制造业" => ("食品饮料", "食品饮料"),
        "纺织业" => ("纺织服饰", "纺织制造"),
        "纺织服装、服饰业" => ("纺织服饰", "服装家纺"),
        "家具制造业" => ("轻工制造", "家居用品"),
        "造纸和纸制品业" => ("轻工制造", "造纸"),
        "医药制造业" => ("医药生物", "医药生物"),
        "汽车制造业" => ("汽车", "汽车"),
        "燃气生产和供应业" => ("公用事业", "燃气"),
        "电力、热力生产和供应业" => ("公用事业", "电力"),
        "铁路运输业" | "道路运输业" => ("交通运输", "铁路公路"),
        "航空运输业" => ("交通运输", "航空机场"),
        "水上运输业" => ("交通运输", "航运港口"),
        "房地产业" => ("房地产", "房地产"),
        "货币金融服务" => ("银行", "银行"),
        "保险业" => ("非银金融", "保险"),
        "资本市场服务" => ("非银金融", "非银金融"),
        "房屋建筑业" => ("建筑装饰", "房屋建设"),
        "土木工程建筑业" => ("建筑装饰", "基础建设"),
        "软件和信息技术服务业" => ("计算机", "计算机"),
        "新闻和出版业" => ("传媒", "出版"),
        "住宿业" | "餐饮业" => ("社会服务", "酒店餐饮"),
        "教育" => ("社会服务", "教育"),
        "生态保护和环境治理业" => ("环保", "环境治理"),
        _ => return em_mapping(name),
    };
    Some(pair)
}

fn record(audit: &mut Option<&mut AuditLog>, event: AuditEvent) -> Result<()> {
    if let Some(log) = audit {
        log.record(event)?;
    }
    Ok(())
}
type Timeline = BTreeMap<Option<TradeDate>, String>;
type Evidence = BTreeMap<(IndustryLevel, IndustrySource), Timeline>;

fn vote(
    votes: &[(IndustrySource, &str)],
    key: &str,
    level: IndustryLevel,
    audit: &mut Option<&mut AuditLog>,
) -> Result<Option<String>> {
    let Some(&(first, chosen)) = votes.first() else {
        return Ok(None);
    };
    if first != IndustrySource::Sw && votes.iter().any(|(_, v)| *v != chosen) {
        record(
            audit,
            AuditEvent::QuorumError {
                entity: "SecurityIndustry".into(),
                key: key.into(),
                detail: format!("conflicting {level:?} without SW: {votes:?}"),
            },
        )?;
        return Ok(None);
    }
    let sources = votes
        .iter()
        .filter(|(_, v)| *v == chosen)
        .map(|(s, _)| s.name().into())
        .collect::<Vec<_>>();
    for &(source, value) in votes.iter().filter(|(_, v)| *v != chosen) {
        record(
            audit,
            AuditEvent::DiscrepancyResolved {
                entity: "SecurityIndustry".into(),
                key: key.into(),
                chosen: chosen.into(),
                majority_sources: sources.clone(),
                dissenting_source: source.name().into(),
                dissenting_value: value.into(),
            },
        )?;
    }
    if votes.len() == 1 {
        record(
            audit,
            AuditEvent::SingleSourceFallback {
                entity: "SecurityIndustry".into(),
                key: key.into(),
                source: first.name().into(),
                value: chosen.into(),
                reason: format!("single {level:?} observation"),
            },
        )?;
    }
    Ok(Some(chosen.into()))
}

fn has_changes(t: &Timeline) -> bool {
    let mut names = t.iter().filter(|(d, _)| d.is_some()).map(|(_, v)| v);
    let first = names.next();
    names.any(|v| Some(v) != first)
}
fn intervals(
    id: SecurityId,
    list: TradeDate,
    cutoff: TradeDate,
    evidence: &Evidence,
    audit: &mut Option<&mut AuditLog>,
) -> Result<Vec<SecurityIndustry>> {
    let mut dates: BTreeSet<_> = evidence
        .values()
        .filter(|t| has_changes(t))
        .flat_map(|t| t.keys().flatten().map(|d| (*d).max(list)))
        .collect();
    let latest = dates.last().copied().unwrap_or(list);
    if let Some(first) = dates.first()
        && list < *first
    {
        record(
            audit,
            AuditEvent::IndustryUnassigned {
                security_id: id.to_string(),
                reason: format!("no historical assignment from listing {list} until {first}"),
            },
        )?;
    }
    if dates.is_empty() {
        dates.insert(list);
    }
    let mut rows: Vec<SecurityIndustry> = Vec::new();
    for date in dates.into_iter().filter(|&d| d <= cutoff) {
        let key = format!("{id}/{date}");
        let get = |level, audit: &mut Option<&mut AuditLog>| {
            let votes = evidence
                .iter()
                .filter(|((l, _), _)| *l == level)
                .filter_map(|((_, source), t)| {
                    let v = if has_changes(t) {
                        t.range(..=Some(date)).rev().find(|(d, _)| d.is_some())
                    } else if date == latest
                        || (source == &IndustrySource::Sw && t.keys().flatten().any(|&d| d <= date))
                    {
                        t.last_key_value()
                    } else {
                        None
                    };
                    v.map(|(_, v)| (*source, v.as_str()))
                })
                .collect::<Vec<_>>();
            vote(&votes, &key, level, audit)
        };
        let sector = get(IndustryLevel::Sector, audit)?;
        let industry = get(IndustryLevel::Industry, audit)?;
        let parent = industry.as_deref().and_then(|i| {
            TAXONOMY
                .iter()
                .find(|(_, names)| names.contains(&i))
                .map(|(s, _)| *s)
        });
        let Some(sector) = sector.or_else(|| parent.map(String::from)) else {
            if let Some(prev) = rows.last_mut() {
                prev.out_date.get_or_insert(date);
            }
            if evidence.values().any(has_changes) {
                record(
                    audit,
                    AuditEvent::IndustryUnassigned {
                        security_id: id.to_string(),
                        reason: format!("no reliable sector at {date}"),
                    },
                )?;
            }
            continue;
        };
        let industry = match industry {
            Some(name) if parent.is_none_or(|p| p == sector) => name,
            missing => {
                record(
                    audit,
                    AuditEvent::SpecialRuleApplied {
                        entity: "SecurityIndustry".into(),
                        key: key.clone(),
                        rule: "use_sector_as_industry".into(),
                        detail: format!(
                            "sector {sector} has no verified subsector (observed {missing:?})"
                        ),
                    },
                )?;
                sector.clone()
            }
        };
        if let Some(prev) = rows.last_mut()
            && prev.out_date.is_none()
        {
            if prev.sector == sector && prev.industry == industry {
                continue;
            }
            prev.out_date = Some(date);
        }
        rows.push(SecurityIndustry {
            security_id: id,
            in_date: date,
            out_date: None,
            sector,
            subindustry: industry.clone(),
            industry,
        });
    }
    Ok(rows)
}
fn append_with_subindustries(
    rows: &mut Vec<SecurityIndustry>,
    segments: impl IntoIterator<Item = SecurityIndustry>,
    timelines: Option<&BTreeMap<IndustrySource, Timeline>>,
    cutoff: TradeDate,
    audit: &mut Option<&mut AuditLog>,
) -> Result<()> {
    let Some(timelines) = timelines else {
        rows.extend(segments);
        return Ok(());
    };
    let dates: BTreeSet<_> = timelines
        .values()
        .flat_map(|t| t.keys().flatten().copied())
        .filter(|&d| d <= cutoff)
        .collect();
    for mut segment in segments {
        let end = segment.out_date;
        let changes = dates
            .range((
                std::ops::Bound::Excluded(segment.in_date),
                std::ops::Bound::Unbounded,
            ))
            .copied()
            .take_while(|&date| end.is_none_or(|end| date < end));
        for date in std::iter::once(segment.in_date).chain(changes) {
            let votes = timelines
                .iter()
                .filter_map(|(&source, timeline)| {
                    let (_, name) = timeline.range(..=Some(date)).next_back()?;
                    Some((source, name.as_str()))
                })
                .collect::<Vec<_>>();
            let key = format!("{}/{date}", segment.security_id);
            let name = vote(&votes, &key, IndustryLevel::Subindustry, audit)?
                .unwrap_or_else(|| segment.industry.clone());
            if date == segment.in_date {
                segment.subindustry = name;
            } else if segment.subindustry != name {
                let next = SecurityIndustry {
                    in_date: date,
                    subindustry: name,
                    ..segment.clone()
                };
                segment.out_date = Some(date);
                rows.push(segment);
                segment = next;
            }
        }
        rows.push(segment);
    }
    Ok(())
}

pub fn reconcile_security_industry(
    securities: &[SecurityInfo],
    inputs: &IndustryInputs,
    cutoff: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<SecurityIndustry>> {
    let mut evidence = BTreeMap::<SecurityId, Evidence>::new();
    let mut subindustries = BTreeMap::<SecurityId, BTreeMap<IndustrySource, Timeline>>::new();
    let stocks: BTreeMap<_, _> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock && s.list_date <= cutoff)
        .map(|s| (s.security_id, s))
        .collect();
    for r in inputs
        .observations
        .iter()
        .filter(|r| stocks.contains_key(&r.security_id))
    {
        let name = normalize(&r.name)?;
        let t = if r.level == IndustryLevel::Subindustry {
            subindustries
                .entry(r.security_id)
                .or_default()
                .entry(r.source)
                .or_default()
        } else {
            evidence
                .entry(r.security_id)
                .or_default()
                .entry((r.level, r.source))
                .or_default()
        };
        if let Some(old) = t.insert(r.effective_date, name.clone())
            && old != name
        {
            return Err(invalid(format!(
                "conflicting {:?} {:?} at {:?} for {}",
                r.source, r.level, r.effective_date, r.security_id
            )));
        }
    }
    let bao: BTreeMap<_, _> = inputs
        .baostock
        .iter()
        .map(|r| (r.security_id, &r.industry))
        .collect();
    let mut rows = Vec::new();
    for (id, s) in stocks {
        if let Some(e) = evidence.get(&id) {
            let mut segments = intervals(id, s.list_date, cutoff, e, &mut audit)?;
            if !segments.is_empty() || e.values().any(has_changes) {
                if let Some(end) = s.delist_date {
                    segments.retain(|row| row.in_date < end);
                    for row in &mut segments {
                        row.out_date = Some(row.out_date.map_or(end, |date| date.min(end)));
                    }
                }
                append_with_subindustries(
                    &mut rows,
                    segments,
                    subindustries.get(&id),
                    cutoff,
                    &mut audit,
                )?;
                continue;
            }
        }
        let fallback = inputs
            .f10
            .get(&id)
            .and_then(|(em, csrc)| {
                em_mapping(em)
                    .map(|p| ("eastmoney.EM2016", p))
                    .or_else(|| csrc_mapping(csrc).map(|p| ("eastmoney.INDUSTRYCSRC1", p)))
            })
            .or_else(|| {
                bao.get(&id)
                    .and_then(|s| csrc_mapping(s))
                    .map(|p| ("baostock.CSRC", p))
            });
        if let Some((source, (sector, industry))) = fallback {
            append_with_subindustries(
                &mut rows,
                [SecurityIndustry {
                    security_id: id,
                    in_date: s.list_date,
                    out_date: s.delist_date,
                    sector: sector.into(),
                    industry: industry.into(),
                    subindustry: industry.into(),
                }],
                subindustries.get(&id),
                cutoff,
                &mut audit,
            )?;
            record(
                &mut audit,
                AuditEvent::SingleSourceFallback {
                    entity: "SecurityIndustry".into(),
                    key: id.to_string(),
                    source: source.into(),
                    value: format!("{sector}/{industry}"),
                    reason: "no current SW sector membership".into(),
                },
            )?;
        } else {
            record(
                &mut audit,
                AuditEvent::IndustryUnassigned {
                    security_id: id.to_string(),
                    reason: "no reliable industry assignment across available sources".into(),
                },
            )?;
        }
    }
    qsuite_store::validate_security_industry_against_refs(&rows, securities)?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::TAXONOMY;
    use std::collections::BTreeSet;

    #[test]
    fn taxonomy_sectors_match_canonical_sw_l1_codes() {
        assert_eq!(TAXONOMY.len(), 31);
        let mut codes = BTreeSet::new();
        for &(sector, _) in TAXONOMY {
            let code = qsuite_core::sw_l1_sector_code(sector).unwrap_or_else(|| {
                panic!("TAXONOMY sector {sector} missing from sw_l1_sector_code")
            });
            assert!(codes.insert(code), "duplicate code {code} for {sector}");
        }
        assert_eq!(codes.len(), 31);
    }
}
