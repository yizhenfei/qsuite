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
    values: [Option<T>; 3],
    near: impl Fn(T, T) -> bool,
    prefer_official_without_sohu: bool,
    mut audit: Option<&mut AuditLog>,
) -> Result<T, IngestError> {
    let votes: Vec<_> = ["csindex", "sohu", "tencent"]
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
    if let Some(cs) = values[0]
        && votes.len() >= 2
        && !has_exact_majority
        && votes[1..].iter().any(|v| near(cs, v.value))
    {
        if let Some(log) = audit.as_deref_mut() {
            let majority_sources: Vec<_> = votes
                .iter()
                .filter(|v| near(cs, v.value))
                .map(|v| v.source.clone())
                .collect();
            for vote in &votes[1..] {
                log.record(AuditEvent::DiscrepancyResolved {
                    entity: ENTITY.into(),
                    key: key.into(),
                    chosen: cs.to_string(),
                    majority_sources: majority_sources.clone(),
                    dissenting_source: vote.source.clone(),
                    dissenting_value: vote.value.to_string(),
                })?;
            }
        }
        return Ok(cs);
    }
    if prefer_official_without_sohu
        && let [Some(official), None, Some(tencent)] = values
        && official != tencent
    {
        if let Some(log) = audit.as_deref_mut() {
            log.record(AuditEvent::DiscrepancyResolved {
                entity: ENTITY.into(),
                key: key.into(),
                chosen: official.to_string(),
                majority_sources: vec!["csindex".into()],
                dissenting_source: "tencent".into(),
                dissenting_value: tencent.to_string(),
            })?;
        }
        return Ok(official);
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
    csindex: &[RawIndexBar],
    sohu: &[RawIndexBar],
    tencent: &[RawIndexBar],
    cutoff_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexDailyBar>, IngestError> {
    let maps = [csindex, sohu, tencent].map(|rows| {
        rows.iter()
            .map(|b| (b.trade_date, b))
            .collect::<BTreeMap<_, _>>()
    });
    let mut prev = maps
        .iter()
        .find_map(|m| m.range(..list_date).next_back().map(|(_, b)| b.close));
    let mut bars = Vec::new();
    let has_archive_gaps = matches!(
        (index_id.exchange(), index_id.code()),
        (Exchange::Sse, "000852" | "000906")
    );
    for &date in calendar
        .dates()
        .iter()
        .filter(|&&d| d >= list_date && d <= cutoff_date && delist_date.is_none_or(|end| d < end))
    {
        let rows = maps.each_ref().map(|m| m.get(&date).copied());
        let prefer_official_without_sohu = has_archive_gaps && rows[1].is_none();
        let key = |field: &str| format!("{index_id}/{date}/{field}");
        let near_price = |a: Decimal, b: Decimal| (a - b).abs() <= Decimal::new(2, 2);
        let near_volume = |a: i64, b| a.abs_diff(b) <= a.unsigned_abs().max(1_000_000) / 1000;
        let mut price = |field, get: fn(&RawIndexBar) -> Decimal| {
            let values = rows.map(|b| b.map(get).filter(|&v| v > Decimal::ZERO));
            resolve_metric(
                &key(field),
                values,
                near_price,
                prefer_official_without_sohu,
                audit.as_deref_mut(),
            )
        };
        let open = price("open", |b| b.open)?;
        let high = price("high", |b| b.high)?;
        let low = price("low", |b| b.low)?;
        let close = price("close", |b| b.close)?;
        let volumes = rows.map(|b| b.map(|b| b.volume).filter(|&v| v >= 0));
        let volume = resolve_metric(
            &key("volume"),
            volumes,
            near_volume,
            prefer_official_without_sohu,
            audit.as_deref_mut(),
        )?;
        let sohu_stale = rows[1].is_some_and(|s| {
            s.close
                .checked_sub(close)
                .is_some_and(|d| d.abs() > Decimal::new(2, 2))
                || (s.volume >= 0 && !near_volume(volume, s.volume))
        });
        let [cs, sohu, _] = rows.map(|b| b.and_then(|b| b.amount).filter(|&v| v >= Decimal::ZERO));
        let sohu_capped = sohu == Some(Decimal::from(SOHU_AMOUNT_CAP)) && cs > sohu;
        let amount_key = key("amount");
        let amount = match (cs, sohu) {
            (Some(a), Some(b))
                if !sohu_stale && !sohu_capped && (a - b).abs() <= Decimal::from(100_000_000) =>
            {
                b
            }
            (Some(a), Some(b))
                if sohu_stale
                    || sohu_capped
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
                        majority_sources: vec!["csindex".into()],
                        dissenting_source: "sohu".into(),
                        dissenting_value: b.to_string(),
                    })?;
                }
                a
            }
            _ => resolve_metric(
                &amount_key,
                [cs, sohu, None],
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
    let mut bars = Vec::new();
    for sec in indices.filter(|s| s.list_date <= cutoff_date) {
        let id = sec.security_id;
        let cs = parse_csindex_daily_bars(&read(index_csindex_rel(id))?)?;
        let mut sohu = Vec::new();
        let mut tencent = Vec::new();
        for year in sec.list_date.year()..=cutoff_date.year() {
            let sohu_bytes = read(index_sohu_year_rel(id, year))?;
            sohu.extend(parse_sohu_index_daily_bars(&sohu_bytes)?);
            let tencent_bytes = read(index_tencent_year_rel(id, year))?;
            tencent.extend(parse_tencent_index_daily_bars(id, &tencent_bytes)?);
        }
        bars.extend(reconcile_index_daily_bars(
            id,
            sec.list_date,
            sec.delist_date,
            calendar,
            &cs,
            &sohu,
            &tencent,
            cutoff_date,
            audit.as_deref_mut(),
        )?);
    }
    bars.sort_by_key(|b| (b.index_id, b.trade_date));
    Ok(bars)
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
