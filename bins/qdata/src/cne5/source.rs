//! Content comparison for incremental builds. Event dates, not the last
//! modification time of a single-file reference table, determine invalidation.
use qsuite_core::{DailyBar, SecurityType, TradeDate, cne5::SPEC_VERSION};
use qsuite_risk_cne5::precompute::Events;
use qsuite_store::{Cne5Source, Manifest, StoreError};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(super) fn inputs(
    m: &Manifest,
    events: &Events,
    dates: &[TradeDate],
) -> Result<Cne5Source, StoreError> {
    let snapshot_digest = m.cne5_source_hash()?;
    let mut years = BTreeMap::<i32, Sha256>::new();
    let mut opening = BTreeMap::<i32, Sha256>::new();
    let mut boundary = BTreeMap::new();
    for group in dates.chunk_by(|a, b| a.year() == b.year()) {
        let year = group[0].year();
        let last = group[group.len().min(2) - 1];
        boundary.insert(year, last);
        for &date in group {
            years
                .entry(year)
                .or_default()
                .update(date.days_since_epoch().to_le_bytes());
            if date <= last {
                opening
                    .entry(year)
                    .or_default()
                    .update(date.days_since_epoch().to_le_bytes());
            }
        }
    }
    let mut event = |d: TradeDate, bytes: &[u8]| {
        let year = d.year();
        years.entry(year).or_default().update(bytes);
        if boundary.get(&year).is_some_and(|&last| d <= last) {
            opening.entry(year).or_default().update(bytes);
        }
    };
    for row in events
        .securities
        .iter()
        .filter(|x| x.security_type == SecurityType::Stock)
    {
        event(
            row.list_date,
            format!("list:{}:{}", row.security_id, row.list_date).as_bytes(),
        );
        if let Some(d) = row.delist_date {
            event(d, format!("end:{}:{d}", row.security_id).as_bytes());
        }
    }
    for row in &events.industries {
        event(
            row.in_date,
            format!(
                "industry:{}:{}:{}",
                row.security_id, row.in_date, row.sector
            )
            .as_bytes(),
        );
        if let Some(d) = row.out_date {
            event(d, format!("out:{}:{d}", row.security_id).as_bytes());
        }
    }
    for row in &events.actions {
        event(
            row.ex_date,
            format!(
                "adj:{}:{}:{}",
                row.security_id, row.ex_date, row.cum_adj_factor
            )
            .as_bytes(),
        );
    }
    for row in &events.shares {
        event(
            row.change_date,
            format!(
                "shares:{}:{}:{}:{}",
                row.security_id, row.change_date, row.total_shares, row.circulating_shares
            )
            .as_bytes(),
        );
    }
    for row in &events.reports {
        let values = [
            row.n_income_attr_p,
            row.n_cashflow_act,
            row.revenue,
            row.total_revenue,
            row.total_assets,
            row.total_liab,
            row.total_cur_liab,
            row.equity_attr_p,
        ];
        event(
            row.ann_date,
            format!(
                "report:{}:{}:{}:{}",
                row.security_id, row.end_date, row.ann_date, row.update_flag
            )
            .as_bytes(),
        );
        for value in values {
            match value {
                Some(v) => {
                    event(row.ann_date, &[1]);
                    event(row.ann_date, &v.serialize());
                }
                None => event(row.ann_date, &[0]),
            }
        }
    }
    for part in &m.tables.daily_bar.as_ref().unwrap().partitions {
        years
            .entry(part.year)
            .or_default()
            .update(format!("bars:{}", part.sha256));
    }
    for part in &m.tables.daily_basic.as_ref().unwrap().partitions {
        years
            .entry(part.year)
            .or_default()
            .update(format!("basic:{}", part.sha256));
    }
    let finish = |hashes: BTreeMap<i32, Sha256>| {
        hashes
            .into_iter()
            .map(|(y, h)| (y, format!("{:x}", h.finalize())))
            .collect()
    };
    Ok(Cne5Source {
        snapshot_digest,
        spec_version: SPEC_VERSION.into(),
        years: finish(years),
        openings: finish(opening),
    })
}

/// Include just the first two sessions' price data in the cross-year dependency.
pub(super) fn opening_digest(seed: &str, bars: &[DailyBar], last: TradeDate) -> String {
    let mut hash = Sha256::new();
    hash.update(seed);
    for b in bars.iter().filter(|b| b.trade_date <= last) {
        hash.update(b.security_id.to_string());
        hash.update(b.trade_date.days_since_epoch().to_le_bytes());
        hash.update(b.open.serialize());
        hash.update(b.close.serialize());
        hash.update(b.volume.to_le_bytes());
        hash.update(b.trade_status.to_string());
        hash.update([u8::from(b.has_price_limit)]);
        hash.update(b.limit_up.serialize());
    }
    format!("{:x}", hash.finalize())
}

pub(super) fn first_year(
    manifest: &Manifest,
    dates: &[TradeDate],
    source: &Cne5Source,
    force: bool,
) -> i32 {
    let t = &manifest.tables;
    let first = dates[0].year();
    let Some(previous) = t
        .cne5_source
        .as_ref()
        .filter(|s| !force && s.spec_version == SPEC_VERSION)
    else {
        return first;
    };
    let Some(last) = t
        .cne5_exposure
        .as_ref()
        .and_then(|e| e.latest_trade_date.as_deref())
        .and_then(|d| d.parse::<TradeDate>().ok())
    else {
        return first;
    };
    if t.cne5_factor_return.is_none() || t.cne5_digests.is_empty() {
        return first;
    }
    let end = dates.partition_point(|&d| d <= last);
    let mut start = dates[end.saturating_sub(2)].year();
    for &year in source.years.keys().chain(previous.years.keys()) {
        if source.years.get(&year) != previous.years.get(&year) {
            start = start.min(year);
            if source.openings.get(&year) != previous.openings.get(&year) {
                let idx = dates.partition_point(|d| d.year() < year);
                start = start.min(dates[idx.saturating_sub(2)].year());
            }
        }
    }
    first.max(start)
}
