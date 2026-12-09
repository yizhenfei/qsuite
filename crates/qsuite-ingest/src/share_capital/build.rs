use std::collections::{BTreeMap, HashSet};

use qsuite_core::{SecurityId, SecurityInfo, SecurityType, ShareCapital, TradeDate};
use qsuite_store::{DataStore, validate_share_capital_against_refs};

use super::sources::{eastmoney_path, parse_sina, read_eastmoney_year, sina_path};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};

pub(super) fn clean_rows(
    rows: Vec<ShareCapital>,
    stocks: &BTreeMap<SecurityId, &SecurityInfo>,
    cutoff: TradeDate,
) -> Vec<ShareCapital> {
    let mut history = BTreeMap::<_, BTreeMap<_, _>>::new();
    for row in rows {
        if let Some(stock) = stocks.get(&row.security_id)
            && row.change_date <= cutoff
            && stock.delist_date.is_none_or(|end| row.change_date < end)
            && row.validate().is_ok()
        {
            history
                .entry(row.security_id)
                .or_default()
                .insert(row.change_date, row);
        }
    }
    let mut cleaned = Vec::new();
    for (id, mut records) in history {
        let listed = records.split_off(&stocks[&id].list_date);
        cleaned.extend(records.into_values().next_back());
        cleaned.extend(listed.into_values());
    }
    cleaned
}

pub fn prepare_share_capital(
    cache: &RawCache,
    securities: &[SecurityInfo],
    cutoff: TradeDate,
    latest_trade_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<ShareCapital>, IngestError> {
    let stocks: BTreeMap<_, _> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| (s.security_id, s))
        .collect();
    let mut rows = Vec::new();
    for year in 1990..=cutoff.year() {
        let path = eastmoney_path(year, 1);
        if cache.data_path(&path).exists() || cache.meta_path(&path).exists() {
            rows.extend(read_eastmoney_year(cache, year)?);
        }
    }
    let covered: HashSet<_> = rows.iter().map(|row| row.security_id).collect();
    for &id in stocks.keys() {
        let path = sina_path(id);
        if covered.contains(&id)
            || !(cache.data_path(&path).exists() || cache.meta_path(&path).exists())
        {
            continue;
        }
        let (body, _) = cache.read_verified(&path)?;
        let fallback = parse_sina(id, &body)?;
        if !fallback.is_empty()
            && let Some(audit) = audit.as_deref_mut()
        {
            audit.record(AuditEvent::SingleSourceFallback {
                entity: "share_capital".into(),
                key: id.to_string(),
                source: "sina".into(),
                value: fallback.len().to_string(),
                reason: "no Eastmoney records".into(),
            })?;
        }
        rows.extend(fallback);
    }
    let rows = clean_rows(rows, &stocks, cutoff.min(latest_trade_date));
    validate_share_capital_against_refs(&rows, securities, latest_trade_date)?;
    Ok(rows)
}

pub fn build_share_capital(
    store: &DataStore,
    cutoff: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<ShareCapital>, IngestError> {
    let manifest = store.read_manifest()?;
    let rows = prepare_share_capital(
        &RawCache::new(store.raw_dir()),
        &store.read_security_info()?,
        cutoff,
        manifest.latest_trade_date()?,
        audit,
    )?;
    store.publish_share_capital(&rows)?;
    Ok(rows)
}
