use std::collections::BTreeMap;

use chrono::Utc;
use qsuite_core::{Decimal, IndexWeight, PHASE2_WEIGHT_INDICES, RATIO_SCALE, TradeDate};
use qsuite_store::{DataStore, Manifest};
use serde_json::json;

use crate::tushare::{
    FetchOptions, FetchProgress, FetchSlice, TushareClient, date_range_params, fetch_slices,
    read_pages,
};
use crate::tushare_build::{Row, Warnings, securities};
use crate::{AuditLog, IngestError, RawCache};

const API: &str = "index_weight";
const FIELDS: &str = "index_code,con_code,trade_date,weight";

fn slices(cutoff: TradeDate) -> impl Iterator<Item = (&'static str, i32)> {
    PHASE2_WEIGHT_INDICES
        .iter()
        .flat_map(move |&index| (2005..=cutoff.year()).map(move |year| (index, year)))
}

fn key(index: &str, year: i32) -> String {
    format!("{API}/{}/{year}", index.replace('.', "_"))
}

pub fn fetch(
    client: &mut TushareClient,
    cache: &RawCache,
    options: FetchOptions,
    progress: impl FnMut(FetchProgress),
) -> Result<(), IngestError> {
    let cutoff = options.cutoff;
    let slices = slices(cutoff).map(|(index, year)| {
        let start = TradeDate::from_ymd(year, 1, 1).unwrap();
        let end = TradeDate::from_ymd(year, 12, 31).unwrap().min(cutoff);
        let mut params = date_range_params(start, end);
        params.insert("index_code".into(), json!(index));
        FetchSlice {
            key: key(index, year),
            api: API,
            fields: FIELDS,
            params,
            date: end,
            frozen: year < cutoff.year(),
        }
    });
    fetch_slices(client, cache, options, slices.collect(), progress)
}

pub fn stage(
    store: &DataStore,
    session: &mut qsuite_store::PublishSession<'_>,
    manifest: &mut Manifest,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<(), IngestError> {
    let cutoff = cutoff.min(manifest.latest_trade_date()?);
    let (calendar, refs) = session.table_references(manifest)?;
    let stocks = securities(&refs, false);
    let cache = RawCache::new(store.raw_dir());
    let mut weights = BTreeMap::new();
    for (index, year) in slices(cutoff) {
        let index_id = index.parse()?;
        read_pages(&cache, &key(index, year), |page| {
            for values in &page.items {
                let row = Row {
                    fields: &page.fields,
                    values,
                };
                if row.text("index_code") != Some(index) {
                    continue;
                }
                let Some(security_id) = row
                    .text("con_code")
                    .and_then(|code| code.parse().ok())
                    .filter(|id| stocks.contains(id))
                else {
                    continue;
                };
                let Some(trade_date) = row.date("trade_date").filter(|&date| {
                    date.year() == year && date <= cutoff && calendar.contains(date)
                }) else {
                    continue;
                };
                let mut warnings = Warnings::default();
                let weight =
                    warnings.convert(row, "weight", Decimal::new(1, 2), true, true, |value| {
                        (value <= Decimal::ONE)
                            .then_some(value)
                            .and_then(|value| qsuite_core::round_half_up(value, RATIO_SCALE).ok())
                    });
                warnings.record(audit, API, format!("{index_id}/{trade_date}/{security_id}"))?;
                if let Some(weight) = weight {
                    weights.insert(
                        (index_id, trade_date, security_id),
                        IndexWeight {
                            index_id,
                            trade_date,
                            security_id,
                            weight,
                        },
                    );
                }
            }
            Ok(())
        })?;
    }
    if manifest.tables.index_weight.is_some() {
        let previous = store.read_index_weight()?;
        let mut counts = BTreeMap::<_, usize>::new();
        for &(index, date, _) in weights.keys() {
            *counts.entry((index, date)).or_default() += 1;
        }
        for snapshot in
            previous.chunk_by(|a, b| (a.index_id, a.trade_date) == (b.index_id, b.trade_date))
        {
            let key = (snapshot[0].index_id, snapshot[0].trade_date);
            if counts.get(&key).copied().unwrap_or_default() < snapshot.len() {
                if counts.contains_key(&key) {
                    return Err(IngestError::Parse {
                        source: API.into(),
                        detail: format!("incomplete replacement snapshot for {} {}", key.0, key.1),
                    });
                }
                for row in snapshot {
                    weights.insert((row.index_id, row.trade_date, row.security_id), row.clone());
                }
            }
        }
    }
    let weights: Vec<_> = weights.into_values().collect();
    DataStore::stage_index_weight(session, manifest, &calendar, &refs, &weights)?;
    Ok(())
}

pub fn build(
    store: &DataStore,
    cutoff: TradeDate,
    audit: &mut AuditLog,
) -> Result<Manifest, IngestError> {
    let mut session = store.begin_publish()?;
    let mut manifest = store.read_manifest()?;
    stage(store, &mut session, &mut manifest, cutoff, audit)?;
    manifest.generated_at = Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    Ok(session.commit(manifest)?)
}
