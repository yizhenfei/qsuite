use super::*;
use crate::{
    AuditEvent, AuditLog, IngestError, QuorumPolicy, RawCache, SourceVote, resolve_quorum,
};
use qsuite_core::{Decimal, IndexDailyBar, SecurityId, SecurityType, TradeDate, TradingCalendar};
use qsuite_store::{DataStore, Manifest};
use std::{collections::BTreeMap, fmt::Display};

const SOHU_AMOUNT_CAP: i64 = 1_000_000_000_000;

fn resolve_metric<T: Copy + Eq + Display>(
    key: &str,
    primary_label: &str,
    values: [Option<T>; 3],
    near: impl Fn(T, T) -> bool,
    allow_primary_tiebreak: bool,
    mut audit: Option<&mut AuditLog>,
) -> Result<T, IngestError> {
    let votes: Vec<_> = [primary_label, "sohu", "tencent"]
        .into_iter()
        .zip(values)
        .filter_map(|(source, v)| {
            Some(SourceVote {
                source: source.into(),
                value: v?,
            })
        })
        .collect();
    let has_exact_majority = votes
        .iter()
        .enumerate()
        .any(|(i, v)| votes[..i].iter().any(|w| w.value == v.value));
    if votes.len() >= 2
        && !has_exact_majority
        && votes[1..].iter().any(|v| near(votes[0].value, v.value))
    {
        let chosen = votes[0].value;
        if let Some(log) = audit.as_deref_mut() {
            let majority_sources: Vec<_> = votes
                .iter()
                .filter(|v| near(chosen, v.value))
                .map(|v| v.source.clone())
                .collect();
            for vote in &votes[1..] {
                log.record(AuditEvent::DiscrepancyResolved {
                    entity: ENTITY.into(),
                    key: key.into(),
                    chosen: chosen.to_string(),
                    majority_sources: majority_sources.clone(),
                    dissenting_source: vote.source.clone(),
                    dissenting_value: vote.value.to_string(),
                })?;
            }
        }
        return Ok(chosen);
    }
    if allow_primary_tiebreak
        && primary_label == "csindex"
        && let Some(primary) = values[0]
        && votes.len() == 2
        && !has_exact_majority
    {
        if let Some(log) = audit.as_deref_mut() {
            log.record(AuditEvent::DiscrepancyResolved {
                entity: ENTITY.into(),
                key: key.into(),
                chosen: primary.to_string(),
                majority_sources: vec![primary_label.into()],
                dissenting_source: votes[1].source.clone(),
                dissenting_value: votes[1].value.to_string(),
            })?;
        }
        return Ok(primary);
    }
    let policy = if votes.len() == 1 {
        QuorumPolicy::AllowSingleFallback
    } else {
        QuorumPolicy::StrictQuorum2Of3
    };
    let reason = Some("single valid source");
    Ok(resolve_quorum(ENTITY, key, votes, policy, reason, audit)?.into_value())
}

#[allow(clippy::too_many_arguments)]
pub fn reconcile_index_daily_bars(
    index_id: SecurityId,
    list_date: TradeDate,
    delist_date: Option<TradeDate>,
    calendar: &TradingCalendar,
    primary: &[RawIndexBar],
    sohu: &[RawIndexBar],
    tencent: &[RawIndexBar],
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let label = match primary_daily_source(index_id) {
        IndexDailySource::CsIndex | IndexDailySource::CsIndexOnly => "csindex",
        IndexDailySource::EastMoney => "eastmoney",
        IndexDailySource::Tushare => "tushare",
    };
    reconcile_daily_bars(
        index_id,
        list_date,
        delist_date,
        calendar,
        label,
        [primary, sohu, tencent],
        cutoff_date,
        audit,
    )
}

#[allow(clippy::too_many_arguments)]
fn reconcile_daily_bars(
    index_id: SecurityId,
    list_date: TradeDate,
    delist_date: Option<TradeDate>,
    calendar: &TradingCalendar,
    primary_label: &str,
    sources: [&[RawIndexBar]; 3],
    cutoff_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let maps = sources.map(|rows| {
        rows.iter()
            .map(|b| (b.trade_date, b))
            .collect::<BTreeMap<_, _>>()
    });
    let mut prev = maps
        .iter()
        .find_map(|m| m.range(..list_date).next_back().map(|(_, b)| b.close));
    let mut bars = Vec::new();
    for &date in calendar
        .dates()
        .iter()
        .filter(|&&d| d >= list_date && d <= cutoff_date && delist_date.is_none_or(|end| d < end))
    {
        let rows = maps.each_ref().map(|m| m.get(&date).copied());
        let key = |field: &str| format!("{index_id}/{date}/{field}");
        let near_price = |a: Decimal, b: Decimal| (a - b).abs() <= Decimal::new(2, 2);
        let near_volume = |a: i64, b| a.abs_diff(b) <= a.unsigned_abs().max(1_000_000) / 1000;
        let mut price = |field, get: fn(&RawIndexBar) -> Decimal| {
            let values = rows.map(|b| b.map(get).filter(|&v| v > Decimal::ZERO));
            resolve_metric(
                &key(field),
                primary_label,
                values,
                near_price,
                true,
                audit.as_deref_mut(),
            )
        };
        let mut open = price("open", |b| b.open)?;
        let mut high = price("high", |b| b.high)?;
        let mut low = price("low", |b| b.low)?;
        let mut close = price("close", |b| b.close)?;
        if open > high || close > high || open < low || close < low {
            if let Some(p) = rows[0]
                && p.open > Decimal::ZERO
                && p.high > Decimal::ZERO
                && p.low > Decimal::ZERO
                && p.close > Decimal::ZERO
                && p.low <= p.open
                && p.open <= p.high
                && p.low <= p.close
                && p.close <= p.high
                && near_price(p.open, open)
                && near_price(p.high, high)
                && near_price(p.low, low)
                && near_price(p.close, close)
            {
                (open, high, low, close) = (p.open, p.high, p.low, p.close);
                if let Some(log) = audit.as_deref_mut() {
                    log.record(AuditEvent::SpecialRuleApplied {
                        entity: ENTITY.into(),
                        key: key("ohlc"),
                        rule: "use primary OHLC to resolve rounding inversion".into(),
                        detail: format!("adopted {primary_label} OHLC within 0.02 tolerance"),
                    })?;
                }
            } else {
                high = high.max(open).max(close);
                low = low.min(open).min(close);
            }
        }
        let volumes = rows.map(|b| b.map(|b| b.volume).filter(|&v| v >= 0));
        let volume = resolve_metric(
            &key("volume"),
            primary_label,
            volumes,
            near_volume,
            true,
            audit.as_deref_mut(),
        )?;
        let sohu_stale = rows[1].is_some_and(|s| {
            s.close
                .checked_sub(close)
                .is_some_and(|d| d.abs() > Decimal::new(2, 2))
                || (s.volume >= 0 && !near_volume(volume, s.volume))
        });
        let [primary, sohu, _] =
            rows.map(|b| b.and_then(|b| b.amount).filter(|&v| v >= Decimal::ZERO));
        let sohu_capped = sohu == Some(Decimal::from(SOHU_AMOUNT_CAP)) && primary > sohu;
        let sohu_unreliable = sohu_stale || sohu_capped;
        let amount_key = key("amount");
        let amount = match (primary, sohu) {
            (Some(a), Some(b))
                if !sohu_unreliable && (a - b).abs() <= Decimal::from(100_000_000) =>
            {
                b
            }
            (Some(a), Some(b))
                if sohu_unreliable
                    || (a - b)
                        .abs()
                        .checked_mul(100.into())
                        .is_some_and(|d| d <= a) =>
            {
                if let Some(log) = audit.as_deref_mut() {
                    log.record(AuditEvent::DiscrepancyResolved {
                        entity: ENTITY.into(),
                        key: amount_key,
                        chosen: a.to_string(),
                        majority_sources: vec![primary_label.into()],
                        dissenting_source: "sohu".into(),
                        dissenting_value: b.to_string(),
                    })?;
                }
                a
            }
            _ => resolve_metric(
                &amount_key,
                primary_label,
                [primary, sohu, None],
                |_, _| false,
                false,
                audit.as_deref_mut(),
            )?,
        };
        let pre_close = prev.or_else(|| rows[..2].iter().flatten().find_map(|b| b.pre_close));
        if pre_close.is_none()
            && let Some(log) = audit.as_deref_mut()
        {
            log.record(AuditEvent::SpecialRuleApplied {
                entity: ENTITY.into(),
                key: key("pre_close"),
                rule: "use opening price".into(),
                detail: "no previous close or reported change".into(),
            })?;
        }
        let pre_close = pre_close.unwrap_or(open);
        let bar = IndexDailyBar::new(
            index_id, date, pre_close, open, high, low, close, volume, amount,
        )
        .map_err(|e| invalid(format!("{index_id}/{date}: {e}")))?;
        bars.push(bar);
        prev = Some(close);
    }
    Ok(bars)
}
pub fn prepare_index_daily_bars(
    store: &DataStore,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    prepare_index_daily_bars_with_refs(
        store,
        cutoff_date,
        &store.read_trading_calendar()?,
        &store.read_security_info()?,
        audit,
    )
}
pub fn prepare_index_daily_bars_with_refs(
    store: &DataStore,
    cutoff_date: TradeDate,
    calendar: &TradingCalendar,
    securities: &[qsuite_core::SecurityInfo],
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let cache = RawCache::new(store.raw_dir());
    let read = |rel: String| cache.read_verified(&rel).map(|(bytes, _)| bytes);
    let mut indices = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Index)
        .peekable();
    if indices.peek().is_none() {
        return Err(invalid("no index in SecurityInfo"));
    }
    let mut existing = BTreeMap::<SecurityId, Vec<IndexDailyBar>>::new();
    if store.manifest_path().is_file() && store.read_manifest()?.tables.index_daily_bar.is_some() {
        for bar in store.read_index_daily_bar()? {
            if primary_daily_source(bar.index_id) == IndexDailySource::Tushare {
                existing.entry(bar.index_id).or_default().push(bar);
            }
        }
    }
    let mut bars = Vec::new();
    for sec in indices.filter(|s| s.list_date <= cutoff_date) {
        let id = sec.security_id;
        let (label, primary) = match primary_daily_source(id) {
            IndexDailySource::Tushare => {
                bars.extend(tushare_daily::read_daily(
                    &cache,
                    sec,
                    cutoff_date,
                    calendar,
                    existing.remove(&id).unwrap_or_default(),
                )?);
                continue;
            }
            IndexDailySource::CsIndexOnly => {
                let raw = read_csindex_chunks_with_parser(
                    &cache,
                    id,
                    sec.list_date,
                    cutoff_date,
                    parse_csindex_daily_bars_allow_close_only,
                )?;
                bars.extend(build_single_source_index_bars(
                    id,
                    sec.list_date,
                    sec.delist_date,
                    calendar,
                    &raw,
                    cutoff_date,
                    audit.as_deref_mut(),
                )?);
                continue;
            }
            IndexDailySource::CsIndex => (
                "csindex",
                read_csindex_chunks(&cache, id, sec.list_date, cutoff_date)?,
            ),
            IndexDailySource::EastMoney => (
                "eastmoney",
                parse_eastmoney_index_daily_bars(&read(index_eastmoney_rel(id))?)?,
            ),
        };
        let mut sohu = Vec::new();
        let mut tencent = Vec::new();
        for year in sec.list_date.year()..=cutoff_date.year() {
            let sohu_bytes = read(index_sohu_year_rel(id, year))?;
            sohu.extend(parse_sohu_index_daily_bars(&sohu_bytes)?);
            let tencent_bytes = read(index_tencent_year_rel(id, year))?;
            tencent.extend(parse_tencent_index_daily_bars(id, &tencent_bytes)?);
        }
        bars.extend(reconcile_daily_bars(
            id,
            sec.list_date,
            sec.delist_date,
            calendar,
            label,
            [&primary, &sohu, &tencent],
            cutoff_date,
            audit.as_deref_mut(),
        )?);
    }
    if let Some(id) = existing.keys().next() {
        return Err(invalid(format!(
            "missing security for retained index_daily bars of {id}"
        )));
    }
    bars.sort_by_key(|b| (b.index_id, b.trade_date));
    Ok(bars)
}

fn build_single_source_index_bars(
    index_id: SecurityId,
    list_date: TradeDate,
    delist_date: Option<TradeDate>,
    calendar: &TradingCalendar,
    rows: &[RawIndexBar],
    cutoff_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let map: BTreeMap<TradeDate, &RawIndexBar> = rows.iter().map(|b| (b.trade_date, b)).collect();
    let mut prev = map.range(..list_date).next_back().map(|(_, b)| b.close);
    let mut bars = Vec::new();
    for &date in calendar
        .dates()
        .iter()
        .filter(|&&d| d >= list_date && d <= cutoff_date && delist_date.is_none_or(|end| d < end))
    {
        let row = map
            .get(&date)
            .ok_or_else(|| invalid(format!("{index_id}/{date}: missing csindex bar")))?;
        let pre_close = prev.or(row.pre_close);
        if pre_close.is_none()
            && let Some(log) = audit.as_deref_mut()
        {
            log.record(AuditEvent::SpecialRuleApplied {
                entity: ENTITY.into(),
                key: format!("{index_id}/{date}/pre_close"),
                rule: "use opening price".into(),
                detail: "no previous close or reported change".into(),
            })?;
        }
        let pre_close = pre_close.unwrap_or(row.open);
        let volume = row.volume.max(0);
        let amount = row.amount.unwrap_or(Decimal::ZERO).max(Decimal::ZERO);
        let bar = IndexDailyBar::new(
            index_id, date, pre_close, row.open, row.high, row.low, row.close, volume, amount,
        )
        .map_err(|e| invalid(format!("{index_id}/{date}: {e}")))?;
        bars.push(bar);
        prev = Some(row.close);
    }
    Ok(bars)
}

fn read_csindex_chunks(
    cache: &RawCache,
    id: SecurityId,
    list_date: TradeDate,
    cutoff_date: TradeDate,
) -> Result<Vec<RawIndexBar>, IngestError> {
    read_csindex_chunks_with_parser(cache, id, list_date, cutoff_date, parse_csindex_daily_bars)
}

fn read_csindex_chunks_with_parser(
    cache: &RawCache,
    id: SecurityId,
    list_date: TradeDate,
    cutoff_date: TradeDate,
    parse: fn(&[u8]) -> Result<Vec<RawIndexBar>, IngestError>,
) -> Result<Vec<RawIndexBar>, IngestError> {
    let legacy_rel = index_csindex_rel(id);
    let mut legacy = None;
    let mut rows = Vec::new();
    for (start, end) in csindex_chunk_ranges(list_date, cutoff_date) {
        let rel = index_csindex_chunk_rel(id, start, end);
        if !cache.data_path(&rel).try_exists()? && cache.data_path(&legacy_rel).try_exists()? {
            let legacy_rows = match &legacy {
                Some(rows) => rows,
                None => legacy.insert(parse(&cache.read_verified(&legacy_rel)?.0)?),
            };
            rows.extend(legacy_rows.iter().copied().filter(|bar| {
                let year = bar.trade_date.year();
                (start == list_date.year() || year >= start) && year <= end
            }));
        } else {
            rows.extend(parse(&cache.read_verified(&rel)?.0)?);
        }
    }
    rows.sort_by_key(|bar| bar.trade_date);
    rows.dedup_by_key(|bar| bar.trade_date);
    Ok(rows)
}

pub fn build_index_daily_bars(
    store: &DataStore,
    cutoff_date: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<IndexDailyBar>, Manifest), IngestError> {
    let bars = prepare_index_daily_bars(store, cutoff_date, audit)?;
    let manifest = store.publish_index_daily_bar(&bars)?;
    Ok((bars, manifest))
}
