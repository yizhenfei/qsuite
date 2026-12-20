use std::collections::{BTreeMap, HashSet};

use chrono::Utc;
use qsuite_core::{
    Decimal, SecurityId, SecurityInfo, SecurityType, TradeDate, TradingCalendar,
    parse_decimal_flexible, round_half_up, to_scaled_i64,
};
use qsuite_store::{DataStore, Manifest, PartitionedTableManifest, PublishSession, StoreError};
use serde_json::Value;

use crate::tushare::{DailyEndpoint, api_error, read_pages};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

pub(crate) fn securities(rows: &[SecurityInfo], include_etfs: bool) -> HashSet<SecurityId> {
    rows.iter()
        .filter(|row| {
            row.security_type == SecurityType::Stock
                || (include_etfs && row.security_type == SecurityType::Etf)
        })
        .map(|row| row.security_id)
        .collect()
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Row<'a> {
    pub(crate) fields: &'a [String],
    pub(crate) values: &'a [Value],
}

impl Row<'_> {
    pub(crate) fn value(&self, field: &str) -> Option<&Value> {
        self.fields
            .iter()
            .position(|name| name == field)
            .and_then(|idx| self.values.get(idx))
    }

    pub(crate) fn security_id(&self) -> Option<SecurityId> {
        self.text("ts_code")?.parse().ok()
    }

    pub(crate) fn text(&self, field: &str) -> Option<&str> {
        self.value(field)?.as_str()
    }

    pub(crate) fn date(&self, field: &str) -> Option<TradeDate> {
        let value = self.value(field)?;
        let text = match value {
            Value::String(text) => text,
            Value::Number(number) => number.as_str(),
            _ => return None,
        };
        if text.len() == 8 && text.bytes().all(|b| b.is_ascii_digit()) {
            return TradeDate::from_ymd(
                text[..4].parse().ok()?,
                text[4..6].parse().ok()?,
                text[6..].parse().ok()?,
            )
            .ok();
        }
        text.parse().ok()
    }

    pub(crate) fn int(&self, field: &str) -> Option<i32> {
        match self.value(field)? {
            Value::String(s) => s.parse().ok(),
            Value::Number(n) => n.as_str().parse().ok(),
            _ => None,
        }
    }

    pub(crate) fn is_missing(&self, field: &str) -> bool {
        self.value(field)
            .is_none_or(|value| value.is_null() || value.as_str() == Some(""))
    }
}

pub(crate) fn read_stock_rows(
    cache: &RawCache,
    key: &str,
    allowed: &HashSet<SecurityId>,
    mut consume: impl FnMut(SecurityId, Row<'_>) -> Result<(), IngestError>,
) -> Result<(), IngestError> {
    read_pages(cache, key, |page| {
        for values in &page.items {
            let row = Row {
                fields: &page.fields,
                values,
            };
            if let Some(id) = row.security_id().filter(|id| allowed.contains(id)) {
                consume(id, row)?;
            }
        }
        Ok(())
    })?;
    Ok(())
}

pub(crate) fn announcement_date(
    row: Row<'_>,
    cutoff: TradeDate,
    fallback: Option<TradeDate>,
    audit: &mut AuditLog,
    entity: &str,
    key: &str,
) -> Result<Option<TradeDate>, IngestError> {
    let mut date = row.date("ann_date");
    if row.is_missing("ann_date")
        && let Some(fallback) = fallback
    {
        audit_rule(
            audit,
            entity,
            key,
            "ann_date_fallback",
            format!("using {fallback}"),
        )?;
        date = Some(fallback);
    }
    if let Some(date) = date.filter(|&date| date <= cutoff) {
        return Ok(Some(date));
    }
    let detail = date.map_or_else(
        || "missing or invalid ann_date".into(),
        |date| format!("ann_date {date} exceeds cutoff {cutoff}"),
    );
    audit_rule(audit, entity, key, "ann_date_skipped", detail)?;
    Ok(None)
}

pub(crate) fn audit_rule(
    audit: &mut AuditLog,
    entity: &str,
    key: &str,
    rule: &str,
    detail: impl Into<String>,
) -> Result<(), IngestError> {
    audit.record(AuditEvent::SpecialRuleApplied {
        entity: entity.into(),
        key: key.into(),
        rule: rule.into(),
        detail: detail.into(),
    })
}

#[derive(Default)]
pub(crate) struct Warnings(Vec<(&'static str, &'static str)>);

impl Warnings {
    pub(crate) fn convert<T>(
        &mut self,
        row: Row<'_>,
        field: &'static str,
        multiplier: Decimal,
        nonnegative: bool,
        required: bool,
        normalize: impl FnOnce(Decimal) -> Option<T>,
    ) -> Option<T> {
        if row.is_missing(field) {
            if required {
                self.0.push((field, "missing required value"));
            }
            return None;
        }
        let value = match row.value(field)? {
            Value::Number(n) => parse_decimal_flexible(n.as_str()).ok(),
            Value::String(s) => parse_decimal_flexible(s.trim()).ok(),
            _ => None,
        };
        if nonnegative && value.is_some_and(|v| v < Decimal::ZERO) {
            self.0.push((field, "negative value"));
            return None;
        }
        let result = value
            .and_then(|v| v.checked_mul(multiplier))
            .and_then(normalize);
        if result.is_none() {
            self.0.push((field, "invalid or out-of-range value"));
        }
        result
    }

    pub(crate) fn decimal(
        &mut self,
        row: Row<'_>,
        field: &'static str,
        scale: u32,
        multiplier: Decimal,
        nonnegative: bool,
        required: bool,
    ) -> Option<Decimal> {
        self.convert(row, field, multiplier, nonnegative, required, |value| {
            let rounded = round_half_up(value, scale).ok()?;
            to_scaled_i64(rounded, scale).ok()?;
            Some(rounded)
        })
    }

    pub(crate) fn shares(
        &mut self,
        row: Row<'_>,
        field: &'static str,
        multiplier: i64,
        nonnegative: bool,
        required: bool,
    ) -> Option<i64> {
        self.convert(
            row,
            field,
            Decimal::from(multiplier),
            nonnegative,
            required,
            |value| {
                let rounded = round_half_up(value, 0).ok()?;
                i64::try_from(rounded.mantissa()).ok()
            },
        )
    }

    pub(crate) fn record(
        self,
        audit: &mut AuditLog,
        entity: &str,
        key: String,
    ) -> Result<(), IngestError> {
        if !self.0.is_empty() {
            audit.record(AuditEvent::SpecialRuleApplied {
                entity: entity.into(),
                key,
                rule: "tushare_dirty_numeric".into(),
                detail: self
                    .0
                    .into_iter()
                    .map(|(field, reason)| format!("{field}: {reason}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            })?;
        }
        Ok(())
    }
}

type Stage<T> = fn(
    &mut PublishSession<'_>,
    &mut Manifest,
    &TradingCalendar,
    &[SecurityInfo],
    &BTreeMap<i32, Vec<T>>,
) -> Result<(), StoreError>;

pub(crate) struct DailyBuild<T> {
    pub(crate) endpoint: DailyEndpoint,
    pub(crate) security_types: &'static [SecurityType],
    pub(crate) entry: fn(&mut Manifest) -> &mut Option<PartitionedTableManifest>,
    pub(crate) read_year: fn(&DataStore, i32) -> Result<Vec<T>, StoreError>,
    pub(crate) trade_date: fn(&T) -> TradeDate,
    pub(crate) stage: Stage<T>,
    pub(crate) convert: fn(SecurityId, TradeDate, Row<'_>, &mut Warnings) -> Option<T>,
}

impl<T> DailyBuild<T> {
    pub(crate) fn stage(
        self,
        store: &DataStore,
        session: &mut PublishSession<'_>,
        manifest: &mut Manifest,
        cutoff: TradeDate,
        audit: &mut AuditLog,
    ) -> Result<(), IngestError> {
        let cache = RawCache::new(store.raw_dir());
        let (calendar, refs) = session.table_references(manifest)?;
        let allowed: HashSet<_> = refs
            .iter()
            .filter(|row| self.security_types.contains(&row.security_type))
            .map(|row| row.security_id)
            .collect();
        let (existing_rows, existing_years): (u64, HashSet<i32>) =
            match (self.entry)(manifest).as_ref() {
                Some(entry) => (
                    entry.row_count,
                    entry.partitions.iter().map(|p| p.year).collect(),
                ),
                None => (0, HashSet::new()),
            };
        let effective_cutoff = cutoff.min(manifest.latest_trade_date()?);
        let mut dates = self.endpoint.dates(&calendar, effective_cutoff).peekable();
        let has_expected_dates = dates.peek().is_some();
        let mut any_present = false;
        let mut result = PartitionedTableManifest {
            row_count: 0,
            partitions: Vec::new(),
            latest_trade_date: None,
        };
        while let Some(year) = dates.peek().map(|date| date.year()) {
            let mut rows = BTreeMap::new();
            let mut published_dates: Option<HashSet<TradeDate>> = None;
            while let Some(date) = dates.next_if(|date| date.year() == year) {
                let present = read_pages(&cache, &self.endpoint.key(date), |page| {
                    for values in &page.items {
                        let row = Row {
                            fields: &page.fields,
                            values,
                        };
                        let Some(id) = row.security_id().filter(|id| allowed.contains(id)) else {
                            continue;
                        };
                        if row.date("trade_date") != Some(date) {
                            continue;
                        };
                        let mut warnings = Warnings::default();
                        let converted = (self.convert)(id, date, row, &mut warnings);
                        warnings.record(audit, self.endpoint.name, format!("{id}/{date}"))?;
                        if let Some(converted) = converted {
                            rows.insert((id, date), converted);
                        }
                    }
                    Ok(())
                })?;
                if present {
                    any_present = true;
                } else if existing_years.contains(&year) {
                    let prev = match &published_dates {
                        Some(prev) => prev,
                        None => {
                            let loaded = (self.read_year)(store, year)?
                                .iter()
                                .map(self.trade_date)
                                .collect();
                            published_dates.insert(loaded)
                        }
                    };
                    if prev.contains(&date) {
                        return Err(api_error(
                            "Tushare cache",
                            format!("missing completed {} cache for {date}", self.endpoint.name),
                        ));
                    }
                }
            }
            if rows.is_empty() {
                continue;
            }
            let year_rows = BTreeMap::from([(year, rows.into_values().collect())]);
            (self.stage)(session, manifest, &calendar, &refs, &year_rows)?;
            let mut entry = (self.entry)(manifest)
                .take()
                .expect("stage sets daily table entry");
            result.row_count += entry.row_count;
            result.partitions.append(&mut entry.partitions);
            result.latest_trade_date = entry.latest_trade_date;
        }
        if (has_expected_dates && !any_present) || (existing_rows > 0 && result.row_count == 0) {
            return Err(api_error(
                "Tushare cache",
                format!("no completed {} cache", self.endpoint.name),
            ));
        }
        *(self.entry)(manifest) = Some(result);
        Ok(())
    }

    pub(crate) fn build(
        self,
        store: &DataStore,
        cutoff: TradeDate,
        audit: &mut AuditLog,
    ) -> Result<Manifest, IngestError> {
        let mut session = store.begin_publish()?;
        let mut manifest = store.read_manifest()?;
        self.stage(store, &mut session, &mut manifest, cutoff, audit)?;
        manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
        Ok(session.commit(manifest)?)
    }
}
