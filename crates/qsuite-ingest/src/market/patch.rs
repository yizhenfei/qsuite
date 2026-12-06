use super::{Result, invalid};
use qsuite_core::{
    ActionKind, CALENDAR_START_DATE, CorporateAction, DIVIDEND_SCALE, Decimal, PRICE_SCALE,
    SecurityId, SecurityType, TradeDate, TradeStatus, infer_stock_board, parse_decimal_exact,
    to_scaled_i64,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

const EMBEDDED_DAILY_BAR_TOML: &str = include_str!("../../../../data/patches/daily_bar.toml");
const EMBEDDED_CORPORATE_ACTION_TOML: &str =
    include_str!("../../../../data/patches/corporate_action.toml");
const EMBEDDED_REGIME_TOML: &str = include_str!("../../../../data/patches/regime.toml");

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyBarTruncate {
    pub before: Option<TradeDate>,
    pub after: Option<TradeDate>,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyBarOverride {
    pub pre_close: Option<Decimal>,
    pub open: Option<Decimal>,
    pub high: Option<Decimal>,
    pub low: Option<Decimal>,
    pub close: Option<Decimal>,
    pub volume: Option<i64>,
    pub amount: Option<Decimal>,
    pub trade_status: Option<TradeStatus>,
    pub is_st: Option<bool>,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SecurityDailyBarPatch {
    pub truncate: Option<DailyBarTruncate>,
    pub drops: BTreeMap<TradeDate, String>,
    pub overrides: BTreeMap<TradeDate, DailyBarOverride>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorporateActionUpsert {
    pub cash_dividend_per_unit: Decimal,
    pub bonus_ratio: Decimal,
    pub rights_ratio: Decimal,
    pub rights_price: Option<Decimal>,
    pub split_multiplier: Option<Decimal>,
    pub action_kind: Option<ActionKind>,
    pub share_multiplier: Option<Decimal>,
    pub reason: String,
}

impl CorporateActionUpsert {
    pub(super) fn effective_kind(&self) -> ActionKind {
        self.action_kind.unwrap_or_else(|| {
            if self.rights_ratio > Decimal::ZERO {
                ActionKind::RightsIssue
            } else if self.split_multiplier.is_some() {
                ActionKind::EtfSplit
            } else {
                ActionKind::Ordinary
            }
        })
    }

    pub(super) fn effective_share_multiplier(&self) -> Decimal {
        self.share_multiplier
            .or(self.split_multiplier)
            .unwrap_or(Decimal::ONE + self.bonus_ratio)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SecurityCorporateActionPatch {
    pub drops: BTreeMap<TradeDate, String>,
    pub upserts: BTreeMap<TradeDate, CorporateActionUpsert>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DelistingPatch {
    StartDate {
        start_date: TradeDate,
        reason: String,
    },
    NoArrangement {
        reason: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SecurityRegimePatch {
    pub unlimited_dates: BTreeMap<TradeDate, String>,
    pub delisting: Option<DelistingPatch>,
    pub s_stock_5pct: Vec<SStock5Pct>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SStock5Pct {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LifecyclePatch {
    security_id: String,
    #[serde(default, with = "crate::index::optional_date")]
    pub list_date: Option<TradeDate>,
    #[serde(default, with = "crate::index::optional_date")]
    pub delist_date: Option<TradeDate>,
    #[serde(default)]
    pub recode_continuation: bool,
    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MarketPatchSet {
    daily_bar: BTreeMap<SecurityId, SecurityDailyBarPatch>,
    corporate_action: BTreeMap<SecurityId, SecurityCorporateActionPatch>,
    regime: BTreeMap<SecurityId, SecurityRegimePatch>,
    lifecycle: BTreeMap<SecurityId, LifecyclePatch>,
    delisted_etfs: BTreeMap<String, String>,
}

impl MarketPatchSet {
    pub fn embedded() -> Result<Self> {
        Self::from_toml_strs(
            EMBEDDED_DAILY_BAR_TOML,
            EMBEDDED_CORPORATE_ACTION_TOML,
            EMBEDDED_REGIME_TOML,
        )
    }

    pub fn load_from_dir(dir: &Path) -> Result<Self> {
        if !dir.is_dir() {
            return Err(invalid(format!(
                "patch directory does not exist: {}",
                dir.display()
            )));
        }
        let read_opt = |name: &str| -> Result<String> {
            let p = dir.join(name);
            if p.try_exists()? {
                Ok(fs::read_to_string(&p)?)
            } else {
                Ok(String::new())
            }
        };
        Self::from_toml_strs(
            &read_opt("daily_bar.toml")?,
            &read_opt("corporate_action.toml")?,
            &read_opt("regime.toml")?,
        )
    }

    pub fn from_toml_strs(
        daily_bar_toml: &str,
        corporate_action_toml: &str,
        regime_toml: &str,
    ) -> Result<Self> {
        Ok(Self {
            daily_bar: parse_daily_bar_patches(daily_bar_toml)?,
            corporate_action: parse_corporate_action_patches(corporate_action_toml)?,
            ..parse_regime_patches(regime_toml)?
        })
    }

    pub fn lifecycle(&self, id: SecurityId) -> Option<&LifecyclePatch> {
        self.lifecycle.get(&id)
    }

    pub fn delisted_etfs(&self) -> &BTreeMap<String, String> {
        &self.delisted_etfs
    }

    pub fn daily_bar(&self, id: SecurityId) -> Option<&SecurityDailyBarPatch> {
        self.daily_bar.get(&id)
    }

    pub fn corporate_action(&self, id: SecurityId) -> Option<&SecurityCorporateActionPatch> {
        self.corporate_action.get(&id)
    }

    pub fn regime(&self, id: SecurityId) -> Option<&SecurityRegimePatch> {
        self.regime.get(&id)
    }
}

fn require_reason(ctx: &str, reason: &str) -> Result<String> {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return Err(invalid(format!("empty patch reason for {ctx}")));
    }
    Ok(trimmed.to_owned())
}

fn parse_scaled_decimal(ctx: &str, raw: &str, scale: u32, allow_zero: bool) -> Result<Decimal> {
    let d = parse_decimal_exact(raw.trim())
        .map_err(|e| invalid(format!("invalid decimal in {ctx}: {e}")))?;
    if d.scale() > scale || to_scaled_i64(d, scale).is_err() {
        return Err(invalid(format!(
            "decimal {raw} exceeds scale {scale} in {ctx}"
        )));
    }
    if allow_zero {
        if d < Decimal::ZERO {
            return Err(invalid(format!("negative decimal {raw} in {ctx}")));
        }
    } else if d <= Decimal::ZERO {
        return Err(invalid(format!("non-positive decimal {raw} in {ctx}")));
    }
    Ok(d)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDailyBarPatchFile {
    #[serde(default)]
    truncate: Vec<RawDailyBarTruncate>,
    #[serde(default)]
    drop: Vec<RawDailyBarDrop>,
    #[serde(default, rename = "override")]
    overrides: Vec<RawDailyBarOverride>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDailyBarTruncate {
    security_id: String,
    before: Option<String>,
    after: Option<String>,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDailyBarDrop {
    security_id: String,
    trade_date: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDailyBarOverride {
    security_id: String,
    trade_date: String,
    pre_close: Option<String>,
    open: Option<String>,
    high: Option<String>,
    low: Option<String>,
    close: Option<String>,
    volume: Option<i64>,
    amount: Option<String>,
    trade_status: Option<String>,
    is_st: Option<bool>,
    reason: String,
}

fn parse_daily_bar_patches(src: &str) -> Result<BTreeMap<SecurityId, SecurityDailyBarPatch>> {
    let parsed: RawDailyBarPatchFile =
        toml::from_str(src).map_err(|e| invalid(format!("daily_bar.toml: {e}")))?;
    let mut out: BTreeMap<SecurityId, SecurityDailyBarPatch> = BTreeMap::new();

    for item in parsed.truncate {
        let id: SecurityId = item.security_id.parse()?;
        let ctx = format!("daily_bar.truncate[{id}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let before = item.before.as_deref().map(str::parse).transpose()?;
        let after = item.after.as_deref().map(str::parse).transpose()?;
        if before.is_none() && after.is_none() {
            return Err(invalid(format!("{ctx} requires before or after")));
        }
        if let (Some(b), Some(a)) = (before, after)
            && b > a
        {
            return Err(invalid(format!("{ctx} has before ({b}) > after ({a})")));
        }
        let entry = out.entry(id).or_default();
        if entry.truncate.is_some() {
            return Err(invalid(format!("duplicate {ctx}")));
        }
        entry.truncate = Some(DailyBarTruncate {
            before,
            after,
            reason,
        });
    }

    for item in parsed.drop {
        let id: SecurityId = item.security_id.parse()?;
        let date: TradeDate = item.trade_date.parse()?;
        let ctx = format!("daily_bar.drop[{id} {date}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let entry = out.entry(id).or_default();
        if entry.drops.insert(date, reason).is_some() {
            return Err(invalid(format!("duplicate {ctx}")));
        }
    }

    for item in parsed.overrides {
        let id: SecurityId = item.security_id.parse()?;
        let date: TradeDate = item.trade_date.parse()?;
        let ctx = format!("daily_bar.override[{id} {date}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let entry = out.entry(id).or_default();
        if entry.drops.contains_key(&date) || entry.overrides.contains_key(&date) {
            return Err(invalid(format!("conflicting or duplicate {ctx}")));
        }
        let price = |field: &str, val: Option<&str>| -> Result<Option<Decimal>> {
            val.map(|s| parse_scaled_decimal(&format!("{ctx}.{field}"), s, PRICE_SCALE, false))
                .transpose()
        };
        let pre_close = price("pre_close", item.pre_close.as_deref())?;
        let open = price("open", item.open.as_deref())?;
        let high = price("high", item.high.as_deref())?;
        let low = price("low", item.low.as_deref())?;
        let close = price("close", item.close.as_deref())?;
        if let Some(v) = item.volume
            && v < 0
        {
            return Err(invalid(format!("negative volume {v} in {ctx}")));
        }
        let amount = item
            .amount
            .as_deref()
            .map(|s| parse_scaled_decimal(&format!("{ctx}.amount"), s, PRICE_SCALE, true))
            .transpose()?;
        let trade_status = item
            .trade_status
            .as_deref()
            .map(str::parse::<TradeStatus>)
            .transpose()?;
        if pre_close.is_none()
            && open.is_none()
            && high.is_none()
            && low.is_none()
            && close.is_none()
            && item.volume.is_none()
            && amount.is_none()
            && trade_status.is_none()
            && item.is_st.is_none()
        {
            return Err(invalid(format!("{ctx} has no overridden fields")));
        }
        entry.overrides.insert(
            date,
            DailyBarOverride {
                pre_close,
                open,
                high,
                low,
                close,
                volume: item.volume,
                amount,
                trade_status,
                is_st: item.is_st,
                reason,
            },
        );
    }

    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCorporateActionPatchFile {
    #[serde(default)]
    drop: Vec<RawCorporateActionDrop>,
    #[serde(default)]
    upsert: Vec<RawCorporateActionUpsert>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCorporateActionDrop {
    security_id: String,
    ex_date: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCorporateActionUpsert {
    security_id: String,
    ex_date: String,
    #[serde(default)]
    cash_dividend_per_unit: Option<String>,
    #[serde(default)]
    bonus_ratio: Option<String>,
    #[serde(default)]
    rights_ratio: Option<String>,
    #[serde(default)]
    rights_price: Option<String>,
    #[serde(default)]
    split_multiplier: Option<String>,
    action_kind: Option<String>,
    share_multiplier: Option<String>,
    reason: String,
}

fn parse_corporate_action_patches(
    src: &str,
) -> Result<BTreeMap<SecurityId, SecurityCorporateActionPatch>> {
    let parsed: RawCorporateActionPatchFile =
        toml::from_str(src).map_err(|e| invalid(format!("corporate_action.toml: {e}")))?;
    let mut out: BTreeMap<SecurityId, SecurityCorporateActionPatch> = BTreeMap::new();

    for item in parsed.drop {
        let id: SecurityId = item.security_id.parse()?;
        let date: TradeDate = item.ex_date.parse()?;
        let ctx = format!("corporate_action.drop[{id} {date}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let entry = out.entry(id).or_default();
        if entry.drops.insert(date, reason).is_some() {
            return Err(invalid(format!("duplicate {ctx}")));
        }
    }

    for item in parsed.upsert {
        let id: SecurityId = item.security_id.parse()?;
        let date: TradeDate = item.ex_date.parse()?;
        let ctx = format!("corporate_action.upsert[{id} {date}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let entry = out.entry(id).or_default();
        if entry.drops.contains_key(&date) || entry.upserts.contains_key(&date) {
            return Err(invalid(format!("conflicting or duplicate {ctx}")));
        }
        let zero_or = |field: &str, val: Option<&str>| -> Result<Decimal> {
            match val {
                Some(s) => parse_scaled_decimal(&format!("{ctx}.{field}"), s, DIVIDEND_SCALE, true),
                None => Ok(Decimal::ZERO),
            }
        };
        let cash = zero_or(
            "cash_dividend_per_unit",
            item.cash_dividend_per_unit.as_deref(),
        )?;
        let bonus = zero_or("bonus_ratio", item.bonus_ratio.as_deref())?;
        let rights = zero_or("rights_ratio", item.rights_ratio.as_deref())?;
        let positive = |field: &str, value: Option<&str>, scale| {
            value
                .map(|s| parse_scaled_decimal(&format!("{ctx}.{field}"), s, scale, false))
                .transpose()
        };
        let rights_price = positive("rights_price", item.rights_price.as_deref(), PRICE_SCALE)?;
        let split_multiplier = positive(
            "split_multiplier",
            item.split_multiplier.as_deref(),
            DIVIDEND_SCALE,
        )?;
        let share_multiplier = positive(
            "share_multiplier",
            item.share_multiplier.as_deref(),
            DIVIDEND_SCALE,
        )?;
        if (rights > Decimal::ZERO) != rights_price.is_some() {
            return Err(invalid(format!(
                "{ctx} requires rights_ratio and rights_price together"
            )));
        }
        if share_multiplier.is_some() && (bonus > Decimal::ZERO || split_multiplier.is_some()) {
            return Err(invalid(format!(
                "{ctx} has conflicting share multiplier terms"
            )));
        }
        let upsert = CorporateActionUpsert {
            action_kind: item.action_kind.as_deref().map(str::parse).transpose()?,
            cash_dividend_per_unit: cash,
            bonus_ratio: bonus,
            rights_ratio: rights,
            rights_price,
            split_multiplier,
            share_multiplier,
            reason,
        };
        let action = CorporateAction {
            security_id: id,
            ex_date: CALENDAR_START_DATE.max(date),
            action_kind: upsert.effective_kind(),
            cash_dividend_per_unit: cash,
            share_multiplier: upsert.effective_share_multiplier(),
            rights_ratio: rights,
            rights_price: rights_price.unwrap_or_default(),
            cum_adj_factor: Decimal::ONE,
        };
        let security_type = if infer_stock_board(id).is_ok() {
            SecurityType::Stock
        } else {
            SecurityType::Etf
        };
        action.validate()?;
        action.validate_for_security_type(security_type)?;
        entry.upserts.insert(date, upsert);
    }

    Ok(out)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRegimePatchFile {
    #[serde(default)]
    unlimited_dates: Vec<RawUnlimitedDates>,
    #[serde(default)]
    delisting: Vec<RawDelistingPatch>,
    #[serde(default)]
    s_stock_5pct: Vec<RawSStock5Pct>,
    #[serde(default)]
    lifecycle: Vec<LifecyclePatch>,
    #[serde(default)]
    delisted_etf: Vec<RawDelistedEtf>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUnlimitedDates {
    security_id: String,
    dates: Vec<String>,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDelistingPatch {
    security_id: String,
    start_date: Option<String>,
    #[serde(default)]
    no_arrangement: bool,
    entered: Option<bool>,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSStock5Pct {
    security_id: String,
    start_date: String,
    end_date: String,
    reason: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDelistedEtf {
    security_id: String,
    display_name: String,
    reason: String,
}

pub(crate) fn is_etf_id(id: SecurityId) -> bool {
    use qsuite_core::Exchange::*;
    match &id.code()[..2] {
        "51" | "52" | "56" | "58" => id.exchange() == Sse,
        "15" => id.exchange() == Szse,
        _ => false,
    }
}

fn parse_regime_patches(src: &str) -> Result<MarketPatchSet> {
    let parsed: RawRegimePatchFile =
        toml::from_str(src).map_err(|e| invalid(format!("regime.toml: {e}")))?;
    let mut patches = MarketPatchSet::default();
    let out = &mut patches.regime;
    for item in parsed.unlimited_dates {
        let id: SecurityId = item.security_id.parse()?;
        let ctx = format!("regime.unlimited_dates[{id}]");
        let reason = require_reason(&ctx, &item.reason)?;
        if item.dates.is_empty() {
            return Err(invalid(format!("{ctx} has empty dates list")));
        }
        let entry = out.entry(id).or_default();
        let mut seen = BTreeSet::new();
        for raw_date in item.dates {
            let date: TradeDate = raw_date.parse()?;
            if !seen.insert(date) || entry.unlimited_dates.contains_key(&date) {
                return Err(invalid(format!(
                    "duplicate unlimited_date {id} {date} in regime.toml"
                )));
            }
            entry.unlimited_dates.insert(date, reason.clone());
        }
    }

    for item in parsed.delisting {
        let id: SecurityId = item.security_id.parse()?;
        let ctx = format!("regime.delisting[{id}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let start_date: Option<TradeDate> =
            item.start_date.as_deref().map(str::parse).transpose()?;
        let no_arrangement = item.no_arrangement || item.entered == Some(false);
        let patch = match (start_date, no_arrangement) {
            (Some(d), false) => DelistingPatch::StartDate {
                start_date: d,
                reason,
            },
            (None, true) => DelistingPatch::NoArrangement { reason },
            _ => {
                return Err(invalid(format!(
                    "{ctx} must specify exactly one of start_date or no_arrangement = true"
                )));
            }
        };
        let entry = out.entry(id).or_default();
        if entry.delisting.is_some() {
            return Err(invalid(format!("duplicate {ctx}")));
        }
        entry.delisting = Some(patch);
    }

    for item in parsed.s_stock_5pct {
        let id: SecurityId = item.security_id.parse()?;
        infer_stock_board(id)?;
        let ctx = format!("regime.s_stock_5pct[{id}]");
        let reason = require_reason(&ctx, &item.reason)?;
        let start_date: TradeDate = item.start_date.parse()?;
        let end_date: TradeDate = item.end_date.parse()?;
        if start_date > end_date || start_date.to_ymd() < (2007, 1, 8) {
            return Err(invalid(format!(
                "{ctx} has invalid interval {start_date}..{end_date}"
            )));
        }
        out.entry(id).or_default().s_stock_5pct.push(SStock5Pct {
            start_date,
            end_date,
            reason,
        });
    }

    for patch in parsed.lifecycle {
        let id = patch.security_id.parse()?;
        require_reason("lifecycle", &patch.reason)?;
        if matches!(patch.list_date.zip(patch.delist_date), Some((start, end)) if end <= start)
            || patches.lifecycle.insert(id, patch).is_some()
        {
            return Err(invalid(format!("invalid or duplicate lifecycle for {id}")));
        }
    }
    for item in parsed.delisted_etf {
        let id: SecurityId = item.security_id.parse()?;
        require_reason("delisted_etf", &item.reason)?;
        let name = require_reason("delisted_etf display_name", &item.display_name)?;
        if !is_etf_id(id) || patches.delisted_etfs.insert(id.to_string(), name).is_some() {
            return Err(invalid(format!("invalid or duplicate delisted ETF {id}")));
        }
    }
    Ok(patches)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn embedded_patch_set_loads_cleanly() {
        assert!(MarketPatchSet::embedded().is_ok());
    }

    #[test]
    fn parses_all_three_patch_files_and_indexes_by_security() {
        let daily = r#"
[[truncate]]
security_id = "302132.SZ"
before = "2025-02-01"
reason = "中航电测变更为中航成飞前历史归原代码"

[[drop]]
security_id = "600000.SH"
trade_date = "2001-05-08"
reason = "主源多出休市脏行"

[[override]]
security_id = "600000.SH"
trade_date = "2001-05-09"
pre_close = "12.34"
trade_status = "Suspended"
reason = "核实上交所公告当日全天停牌"
"#;
        let ca = r#"
[[drop]]
security_id = "000001.SZ"
ex_date = "1991-05-02"
reason = "东财错记红股上市日为除权日，当日盘面无除权"

[[upsert]]
security_id = "000002.SZ"
ex_date = "2000-01-10"
rights_ratio = "0.2727"
rights_price = "7.50"
reason = "核实配股公告补齐"

[[upsert]]
security_id = "002321.SZ"
ex_date = "2022-01-04"
action_kind = "Restructuring"
share_multiplier = "1"
reason = "破产重整资本公积转增按投资人受让价调整除权参考价"

[[upsert]]
security_id = "000006.SZ"
ex_date = "2006-01-12"
action_kind = "ShareReform"
bonus_ratio = "0.3"
reason = "股权分置改革送股"
"#;
        let regime = r#"
[[unlimited_dates]]
security_id = "000006.SZ"
dates = ["2006-01-12"]
reason = "股权分置改革复牌首日无涨跌幅限制"

[[delisting]]
security_id = "601299.SH"
no_arrangement = true
reason = "换股吸收合并终止上市不设退市整理期"
"#;
        let set = MarketPatchSet::from_toml_strs(daily, ca, regime).unwrap();

        let p302 = set.daily_bar("302132.SZ".parse().unwrap()).unwrap();
        assert_eq!(
            p302.truncate.as_ref().unwrap().before,
            Some("2025-02-01".parse().unwrap())
        );

        let p600 = set.daily_bar("600000.SH".parse().unwrap()).unwrap();
        assert!(p600.drops.contains_key(&"2001-05-08".parse().unwrap()));
        let ov = p600.overrides.get(&"2001-05-09".parse().unwrap()).unwrap();
        assert_eq!(ov.pre_close, Some(parse_decimal_exact("12.34").unwrap()));
        assert_eq!(ov.trade_status, Some(TradeStatus::Suspended));

        let ca1 = set.corporate_action("000001.SZ".parse().unwrap()).unwrap();
        assert!(ca1.drops.contains_key(&"1991-05-02".parse().unwrap()));

        let ca2321 = set.corporate_action("002321.SZ".parse().unwrap()).unwrap();
        let restructuring = &ca2321.upserts[&"2022-01-04".parse().unwrap()];
        assert_eq!(restructuring.action_kind, Some(ActionKind::Restructuring));
        assert_eq!(restructuring.share_multiplier, Some(Decimal::ONE));

        let ca6 = set.corporate_action("000006.SZ".parse().unwrap()).unwrap();
        let reform = &ca6.upserts[&"2006-01-12".parse().unwrap()];
        assert_eq!(reform.action_kind, Some(ActionKind::ShareReform));
        assert_eq!(reform.effective_share_multiplier(), Decimal::new(13, 1));

        let r6 = set.regime("000006.SZ".parse().unwrap()).unwrap();
        assert!(
            r6.unlimited_dates
                .contains_key(&"2006-01-12".parse().unwrap())
        );

        let r601299 = set.regime("601299.SH".parse().unwrap()).unwrap();
        assert!(matches!(
            r601299.delisting,
            Some(DelistingPatch::NoArrangement { .. })
        ));
    }

    #[test]
    fn rejects_empty_reason_conflicts_and_invalid_terms() {
        let empty_reason = r#"
[[drop]]
security_id = "000001.SZ"
ex_date = "1991-05-02"
reason = "   "
"#;
        assert!(MarketPatchSet::from_toml_strs("", empty_reason, "").is_err());

        let conflict = r#"
[[drop]]
security_id = "000001.SZ"
ex_date = "1991-05-02"
reason = "drop it"

[[upsert]]
security_id = "000001.SZ"
ex_date = "1991-05-02"
cash_dividend_per_unit = "0.30"
reason = "upsert same day"
"#;
        assert!(MarketPatchSet::from_toml_strs("", conflict, "").is_err());

        let missing_rights_price = r#"
[[upsert]]
security_id = "000002.SZ"
ex_date = "2000-01-10"
rights_ratio = "0.30"
reason = "missing price"
"#;
        assert!(MarketPatchSet::from_toml_strs("", missing_rights_price, "").is_err());

        let bad_delisting = r#"
[[delisting]]
security_id = "600000.SH"
start_date = "2022-04-22"
no_arrangement = true
reason = "both set"
"#;
        assert!(MarketPatchSet::from_toml_strs("", "", bad_delisting).is_err());
    }

    #[test]
    fn rejects_invalid_corporate_action_upserts() {
        for (id, terms, expected) in [
            (
                "600000.SH",
                r#"rights_ratio = "0.25"
rights_price = "6.00001""#,
                "exceeds scale 4",
            ),
            (
                "600000.SH",
                r#"rights_ratio = "0.25"
rights_price = "0""#,
                "non-positive decimal",
            ),
            (
                "600000.SH",
                r#"rights_price = "6""#,
                "requires rights_ratio and rights_price together",
            ),
            (
                "600000.SH",
                r#"action_kind = "Ordinary"
share_multiplier = "1""#,
                "Ordinary",
            ),
            (
                "600000.SH",
                r#"action_kind = "Ordinary"
rights_ratio = "0.25"
rights_price = "6.0000""#,
                "Ordinary",
            ),
            (
                "510300.SH",
                r#"rights_ratio = "0.25"
rights_price = "6.0000""#,
                "invalid for ETF",
            ),
            (
                "600000.SH",
                r#"split_multiplier = "2""#,
                "invalid for Stock",
            ),
            (
                "600000.SH",
                r#"share_multiplier = "2"
bonus_ratio = "1""#,
                "conflicting share multiplier",
            ),
            (
                "510300.SH",
                r#"share_multiplier = "2"
split_multiplier = "2""#,
                "conflicting share multiplier",
            ),
        ] {
            let src = format!(
                "[[upsert]]\nsecurity_id = \"{id}\"\nex_date = \"2022-01-05\"\nreason = \"test\"\n{terms}"
            );
            let err = MarketPatchSet::from_toml_strs("", &src, "").unwrap_err();
            assert!(err.to_string().contains(expected), "{err}");
        }
    }

    #[test]
    fn load_from_dir_supports_partial_files_and_rejects_missing_dir() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(MarketPatchSet::load_from_dir(&tmp.path().join("nope")).is_err());

        fs::write(
            tmp.path().join("regime.toml"),
            r#"
[[unlimited_dates]]
security_id = "000006.SZ"
dates = ["2006-01-12"]
reason = "股改复牌首日"
"#,
        )
        .unwrap();
        let set = MarketPatchSet::load_from_dir(tmp.path()).unwrap();
        assert!(set.regime("000006.SZ".parse().unwrap()).is_some());
    }
}
