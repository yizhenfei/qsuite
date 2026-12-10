use super::{
    baostock::*, broad_index_spec, constituent_sources::*, has_index_constituent_sources,
    prepare_index_daily_bars,
};
use crate::{AuditEvent, AuditLog, IngestError, RawCache};
use qsuite_core::{
    Exchange, IndexConstituent, IndexDailyBar, SecurityId, SecurityInfo, SecurityType, TradeDate,
    TradingCalendar,
};
use qsuite_store::{DataStore, Manifest, validate_index_constituents_against_refs};
use std::collections::{BTreeMap, BTreeSet, HashMap};

const ENTITY: &str = "IndexConstituent";
type Codes = BTreeSet<SecurityId>;
type Timeline = BTreeMap<TradeDate, Codes>;

type HistoricalAdjustment = ([&'static str; 3], [&'static str; 2], &'static str);
const CSI300_ADJUSTMENTS: &[HistoricalAdjustment] = &[
    (
        ["2006-04-21", "2006-04-21", "2006-04-24"],
        [
            "000406.SZ, 000866.SZ, 000956.SZ",
            "000793.SZ, 600271.SH, 000869.SZ",
        ],
        "https://www.szse.cn/disclosure/notice/t20060414_499565.html, \
         https://finance.sina.com.cn/futuremarket/yspzs/20060706/13372710736.shtml",
    ),
    (
        ["2015-05-21", "2015-05-20", "2015-05-25"],
        ["600832.SH, 601299.SH", "000738.SZ, 300003.SZ"],
        "https://ycgr.fcsc.com/forum/post/p.5.117831680159482, \
         https://vip.stock.finance.sina.com.cn/corp/go.php/vII_NewestComponent/indexid/399984.phtml, \
         https://finance.people.com.cn/stock/n/2015/0520/c67815-27028827.html",
    ),
];
const CSI300_BAOSTOCK_EFFECTIVE_SHIFTS: &[(&str, &str)] = &[
    ("2006-07-24", "2006-07-19"),
    ("2006-08-21", "2006-08-15"),
    ("2006-11-13", "2006-11-10"),
    ("2007-01-08", "2007-01-04"),
    ("2007-01-29", "2007-01-23"),
    ("2007-03-19", "2007-03-15"),
    ("2007-05-21", "2007-05-18"),
    ("2007-06-04", "2007-05-29"),
    ("2007-10-29", "2007-10-23"),
    ("2008-01-02", "2007-12-26"),
    ("2008-01-07", "2008-01-02"),
    ("2008-03-24", "2008-03-18"),
    ("2008-07-07", "2008-07-01"),
    ("2009-07-06", "2009-07-01"),
    ("2010-07-05", "2010-07-01"),
    ("2010-08-02", "2010-07-29"),
    ("2011-01-10", "2011-01-04"),
    ("2011-07-04", "2011-07-01"),
    ("2011-08-29", "2011-08-23"),
    ("2012-01-09", "2012-01-04"),
    ("2013-01-07", "2013-01-04"),
    ("2013-09-23", "2013-09-18"),
    ("2016-01-04", "2015-12-30"),
    ("2017-02-20", "2017-02-14"),
    ("2021-07-19", "2021-06-15"),
    ("2022-01-17", "2021-12-13"),
    ("2023-03-20", "2022-12-12"),
    ("2025-03-10", "2025-03-04"),
    ("2025-09-08", "2025-09-05"),
];

fn rule(
    log: &mut Option<&mut AuditLog>,
    key: String,
    name: &str,
    detail: String,
) -> Result<(), IngestError> {
    if let Some(log) = log {
        log.record(AuditEvent::SpecialRuleApplied {
            entity: ENTITY.into(),
            key,
            rule: name.into(),
            detail,
        })?;
    }
    Ok(())
}
fn snapshots(
    id: SecurityId,
    bs: &[BaoStockSnapshot],
    floor: Option<TradeDate>,
    cutoff: TradeDate,
    audit: &mut Option<&mut AuditLog>,
) -> Result<Timeline, IngestError> {
    let mut frames: Vec<_> = bs
        .iter()
        .filter_map(|s| {
            let mut date = s.update_date.unwrap_or(s.query_date);
            if let Some(floor) = floor {
                if s.query_date < floor || date > s.query_date {
                    return None;
                }
                if date < floor {
                    date = s.query_date;
                }
            }
            (s.query_date <= cutoff && date <= cutoff && !s.codes.is_empty()).then_some((date, s))
        })
        .collect();
    frames.sort_by_key(|(date, s)| (*date, s.query_date));
    let mut timeline: Timeline = frames
        .into_iter()
        .map(|(date, s)| (date, s.codes.clone()))
        .collect();
    if floor.is_some() {
        return Ok(timeline);
    }
    let original: Vec<_> = timeline.iter().map(|(&d, c)| (d, c.clone())).collect();
    for triple in original.windows(3) {
        let [(.., prev), (date, cur), (end, next)] = triple else {
            unreachable!()
        };
        if end.days_since_epoch() - date.days_since_epoch() > 10 {
            continue;
        }
        let target = timeline.get_mut(date).unwrap();
        for stock in prev
            .symmetric_difference(cur)
            .filter(|s| prev.contains(s) == next.contains(s))
        {
            if prev.contains(stock) {
                target.insert(*stock);
            } else {
                target.remove(stock);
            }
            rule(
                audit,
                format!("{id}/{date}/{stock}"),
                "baostock_single_week_glitch_denoised",
                format!("restored membership to {}", prev.contains(stock)),
            )?;
        }
    }
    Ok(timeline)
}

fn backfill(
    timeline: &mut Timeline,
    list: TradeDate,
    cutoff: TradeDate,
    notices: &[CsIndexNoticeAdjustment],
    fallback: Option<(TradeDate, &Codes)>,
    by_code: &HashMap<&str, SecurityId>,
) -> Result<(), IngestError> {
    if list.year() > 2005 || notices.is_empty() {
        return Ok(());
    }
    let jan = TradeDate::from_ymd(2006, 1, 1)?;
    let anchor = timeline
        .range(jan..=TradeDate::from_ymd(2006, 1, 31)?)
        .next()
        .or_else(|| timeline.first_key_value())
        .map(|(&d, c)| (d, c))
        .or(fallback)
        .ok_or_else(|| invalid("missing historical constituent anchor"))?;
    let anchor_date = anchor.0;
    let mut codes = anchor.1.clone();
    let mut adjustments: Vec<_> = notices
        .iter()
        .filter(|n| n.effective_date <= anchor_date && n.effective_date >= list)
        .collect();
    adjustments.sort_by_key(|n| std::cmp::Reverse(n.effective_date));
    let resolve = |code: &str| {
        by_code
            .get(code)
            .copied()
            .ok_or_else(|| invalid(format!("missing stock {code} in SecurityInfo")))
    };
    for n in adjustments {
        let added: Codes = n
            .added
            .iter()
            .map(|c| resolve(c))
            .collect::<Result<_, _>>()?;
        let removed: Codes = n
            .removed
            .iter()
            .map(|c| resolve(c))
            .collect::<Result<_, _>>()?;
        // The first January 2006 weekly observation still carries the outgoing basket.
        // Fix the announced members while preserving the observed unaffected members.
        let forward = |set: &mut Codes| {
            set.retain(|id| !removed.contains(id));
            set.extend(&added);
        };
        forward(&mut codes);
        if n.effective_date <= cutoff {
            timeline.insert(n.effective_date, codes.clone());
            for (&date, set) in timeline.range_mut(n.effective_date..) {
                if date.days_since_epoch() - n.effective_date.days_since_epoch() > 7 {
                    break;
                }
                forward(set);
            }
        }
        codes.retain(|id| !added.contains(id));
        codes.extend(removed);
    }
    timeline.entry(list).or_insert(codes);
    Ok(())
}
fn audit_changes(
    id: SecurityId,
    timeline: &Timeline,
    calendar: &TradingCalendar,
    notices: &[CsIndexNoticeAdjustment],
    sina: &[SinaHistoryRecord],
    log: &mut AuditLog,
) -> Result<(), IngestError> {
    let mut prev = None;
    for (&date, codes) in timeline {
        let Some(old) = prev.replace(codes) else {
            continue;
        };
        if old == codes {
            continue;
        }
        let key = format!("{id}/{date}");
        if date.year() >= 2010
            && BaoStockIndexKind::from_index_id(id) == Some(BaoStockIndexKind::Hs300)
        {
            log.record(AuditEvent::SingleSourceFallback {
                entity: ENTITY.into(),
                key,
                source: "baostock".into(),
                value: format!(
                    "{} added, {} removed",
                    codes.difference(old).count(),
                    old.difference(codes).count()
                ),
                reason: "post-2009 historical constituent snapshots covered by BaoStock only"
                    .into(),
            })?;
            continue;
        }
        let source = if notices.iter().any(|n| n.effective_date == date) {
            "csindex"
        } else {
            "baostock"
        };
        for stock in old.difference(codes) {
            let key = format!("{key}/{stock}");
            let aligned = sina
                .iter()
                .filter(|r| r.code == stock.code())
                .filter_map(|r| calendar.next_trade_date(r.out_date))
                .filter(|d| d.days_since_epoch().abs_diff(date.days_since_epoch()) <= 7)
                .min_by_key(|d| d.days_since_epoch().abs_diff(date.days_since_epoch()));
            if let Some(other) = aligned {
                rule(
                    &mut Some(log),
                    key,
                    "sina_removal_aligned",
                    format!("{source} {date}, Sina next trading day {other}"),
                )?;
            } else {
                log.record(AuditEvent::SingleSourceFallback {
                    entity: ENTITY.into(),
                    key,
                    source: source.into(),
                    value: date.to_string(),
                    reason: "no matching Sina removal within seven days".into(),
                })?;
            }
        }
    }
    Ok(())
}

fn on_or_after(calendar: &TradingCalendar, date: TradeDate) -> Option<TradeDate> {
    let dates = calendar.dates();
    dates.get(dates.partition_point(|&d| d < date)).copied()
}

fn backfill_sina(
    timeline: &mut Timeline,
    current: Option<&CsIndexCurrentSnapshot>,
    calendar: &TradingCalendar,
    history: &[SinaHistoryRecord],
    by_code: &HashMap<&str, SecurityId>,
) {
    let anchor = timeline
        .first_key_value()
        .map(|(&date, codes)| (date, codes))
        .or_else(|| current.map(|cs| (cs.effective_date, &cs.codes)));
    let Some((date, anchor_codes)) = anchor else {
        return;
    };
    let Some(anchor) = on_or_after(calendar, date) else {
        return;
    };
    let mut events = BTreeMap::<TradeDate, BTreeMap<SecurityId, i32>>::new();
    for record in history {
        let stock = by_code[record.code.as_str()];
        let Some(start) = on_or_after(calendar, record.in_date) else {
            continue;
        };
        let end = calendar.next_trade_date(record.out_date);
        if start > record.out_date
            || start >= anchor
            || (end.is_none_or(|end| end > anchor) && !anchor_codes.contains(&stock))
        {
            continue;
        }
        *events.entry(start).or_default().entry(stock).or_default() += 1;
        if let Some(end) = end.filter(|&end| end < anchor) {
            *events.entry(end).or_default().entry(stock).or_default() -= 1;
        }
    }
    let mut counts = BTreeMap::<SecurityId, i32>::new();
    let mut codes = Codes::new();
    for (date, changes) in events {
        for (stock, delta) in changes {
            let count = counts.entry(stock).or_default();
            *count += delta;
            if *count == 0 {
                codes.remove(&stock);
            } else {
                codes.insert(stock);
            }
        }
        timeline.insert(date, codes.clone());
    }
}

fn apply_current(
    timeline: &mut Timeline,
    id: SecurityId,
    cs: &CsIndexCurrentSnapshot,
    audit: &mut Option<&mut AuditLog>,
) -> Result<(), IngestError> {
    let prior = timeline
        .range(..=cs.effective_date)
        .next_back()
        .map(|(_, s)| s);
    if prior == Some(&cs.codes) {
        return Ok(());
    }
    if let (Some(log), Some(old)) = (audit, prior) {
        log.record(AuditEvent::DiscrepancyResolved {
            entity: ENTITY.into(),
            key: format!("{id}/{}", cs.effective_date),
            chosen: format!("{:?}", cs.codes.difference(old).collect::<Vec<_>>()),
            majority_sources: vec!["csindex".into()],
            dissenting_source: "baostock".into(),
            dissenting_value: format!("{:?}", old.difference(&cs.codes).collect::<Vec<_>>()),
        })?;
    }
    timeline.insert(cs.effective_date, cs.codes.clone());
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn reconcile_index_constituents(
    index_id: SecurityId,
    list_date: TradeDate,
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
    baostock: &[BaoStockSnapshot],
    csindex_notices_2005: &[CsIndexNoticeAdjustment],
    csindex_current: Option<&CsIndexCurrentSnapshot>,
    sina_history: &[SinaHistoryRecord],
    cutoff_date: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexConstituent>, IngestError> {
    if cutoff_date < list_date {
        return Err(invalid("cutoff before index list date"));
    }
    let csi300 = BaoStockIndexKind::from_index_id(index_id) == Some(BaoStockIndexKind::Hs300);
    if !csi300 && !csindex_notices_2005.is_empty() {
        return Err(invalid("CSI300 notices require index 000300.SH"));
    }
    let by_id: HashMap<_, _> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| (s.security_id, s))
        .collect();
    let mut by_code = HashMap::new();
    for sec in by_id.values() {
        let id = &sec.security_id;
        let preferred = if id.code().starts_with('6') {
            Exchange::Sse
        } else {
            Exchange::Szse
        };
        let slot = by_code.entry(id.code()).or_insert(*id);
        if id.exchange() == preferred {
            *slot = *id;
        }
    }
    let floor = if csi300 {
        None
    } else {
        Some(baostock_floor(list_date)?)
    };
    let mut timeline = snapshots(index_id, baostock, floor, cutoff_date, &mut audit)?;
    // Before BaoStock coverage, a cached January observation can anchor the reverse
    // calculation without becoming an effective observation before the requested cutoff.
    if csi300 {
        let january_anchor = baostock
            .iter()
            .filter(|s| {
                cutoff_date < s.query_date
                    && s.query_date.year() == 2006
                    && s.query_date.month() == 1
                    && !s.codes.is_empty()
            })
            .min_by_key(|s| s.query_date)
            .map(|s| (s.update_date.unwrap_or(s.query_date), &s.codes));
        let anchor_limit = cutoff_date.max(TradeDate::from_ymd(2006, 1, 31)?);
        let fallback = january_anchor.or_else(|| {
            csindex_current
                .filter(|cs| cs.effective_date <= anchor_limit)
                .map(|cs| (cs.effective_date, &cs.codes))
        });
        backfill(
            &mut timeline,
            list_date,
            cutoff_date,
            csindex_notices_2005,
            fallback,
            &by_code,
        )?;
    }
    let valid_sina;
    let sina_history = if csi300 {
        sina_history
    } else {
        let index_end = securities
            .iter()
            .find(|s| s.security_id == index_id)
            .and_then(|s| s.delist_date);
        valid_sina = sina_history
            .iter()
            .filter(|r| {
                r.in_date >= list_date
                    && r.out_date >= r.in_date
                    && index_end.is_none_or(|end| r.out_date < end)
                    && by_code.get(r.code.as_str()).is_some_and(|id| {
                        let stock = by_id[id];
                        r.in_date >= stock.list_date
                            && stock.delist_date.is_none_or(|end| r.out_date < end)
                    })
            })
            .cloned()
            .collect::<Vec<_>>();
        &valid_sina
    };
    if let Some(log) = audit.as_deref_mut() {
        audit_changes(
            index_id,
            &timeline,
            calendar,
            csindex_notices_2005,
            sina_history,
            log,
        )?;
    }
    let mut shifted = BTreeSet::new();
    if csi300 {
        let (old, new) = ("600849.SH".parse()?, "601607.SH".parse()?);
        let recode = "2010-03-09".parse()?;
        let parse =
            |codes: &str| -> Result<Codes, _> { codes.split(", ").map(str::parse).collect() };
        for &([effective, delist, weekly], [removed, added], sources) in CSI300_ADJUSTMENTS {
            let effective = effective.parse()?;
            let delist = delist.parse()?;
            if effective <= list_date
                || effective > cutoff_date
                || !calendar.contains(effective)
                || !calendar.contains(delist)
            {
                continue;
            }
            let Some((&prior_date, prior)) = timeline.range(list_date..effective).next_back()
            else {
                continue;
            };
            let (out, incoming) = (parse(removed)?, parse(added)?);
            let delists = |id| {
                by_id
                    .get(id)
                    .filter(|s| s.list_date <= prior_date)
                    .and_then(|s| s.delist_date)
            };
            let active = |id| {
                by_id.get(id).is_some_and(|s| {
                    s.list_date <= effective && s.delist_date.is_none_or(|end| effective < end)
                })
            };
            if !out.is_subset(prior)
                || !incoming.is_disjoint(prior)
                || !out.iter().all(|id| delists(id) == Some(delist))
                || !incoming.iter().all(active)
            {
                continue;
            }
            let prior = prior.clone();
            timeline.entry(effective).or_insert(prior);
            let weekly: TradeDate = weekly.parse()?;
            for (_, codes) in timeline.range_mut(effective..weekly) {
                codes.retain(|stock| !out.contains(stock));
                codes.extend(&incoming);
            }
            let detail = format!(
                "removed {removed}; added {added}; BaoStock weekly date {weekly}; sources: {sources}"
            );
            let key = format!("{index_id}/{effective}");
            let name = "historical_constituent_effective_date";
            rule(&mut audit, key, name, detail)?;
        }
        let mut frames: Vec<_> = baostock.iter().filter(|s| !s.codes.is_empty()).collect();
        frames.sort_by_key(|s| s.query_date);
        let observed: BTreeMap<_, _> = frames
            .into_iter()
            .map(|s| (s.update_date.unwrap_or(s.query_date), &s.codes))
            .collect();
        for &(mut observation, effective) in CSI300_BAOSTOCK_EFFECTIVE_SHIFTS {
            if observation == "2008-01-02" && !observed.contains_key(&observation.parse()?) {
                observation = "2007-12-31";
            }
            let (observation, effective) = (observation.parse()?, effective.parse()?);
            let Some(&codes) = observed.get(&observation) else {
                continue;
            };
            if effective <= list_date
                || effective > cutoff_date
                || !calendar.contains(effective)
                || timeline.range(..effective).next_back().is_none()
                || !codes.iter().all(|code| {
                    by_id.get(code).is_some_and(|s| {
                        s.list_date <= effective && s.delist_date.is_none_or(|end| effective < end)
                    }) || (*code == new
                        && effective < recode
                        && by_id.get(&old).is_some_and(|s| s.list_date <= effective))
                })
            {
                continue;
            }
            let stale: Vec<_> = timeline
                .range(effective..=observation)
                .map(|(&d, _)| d)
                .collect();
            for date in stale {
                timeline.remove(&date);
            }
            timeline.insert(effective, codes.clone());
            shifted.insert(effective);
            rule(
                &mut audit,
                format!("{index_id}/{effective}"),
                "baostock_effective_date_backdated",
                format!(
                    "backdated BaoStock observation {observation} to official effective date {effective}"
                ),
            )?;
        }
        let prev = timeline.range(..recode).next_back();
        if let Some((_, ids)) = prev.filter(|_| recode <= cutoff_date) {
            let ids = ids.clone();
            timeline.entry(recode).or_insert(ids);
        }
        for (_, codes) in timeline.range_mut(..recode) {
            if by_id.contains_key(&old) && codes.remove(&new) {
                codes.insert(old);
            }
        }
    }
    // Only changes are effective events. Repeated observations must not undo an official correction.
    let mut last = None;
    timeline.retain(|_, codes| {
        if last.as_ref() == Some(codes) {
            return false;
        }
        last = Some(codes.clone());
        true
    });
    let current = csindex_current
        .filter(|s| s.effective_date <= cutoff_date && (csi300 || s.effective_date >= list_date));
    if !csi300 {
        backfill_sina(&mut timeline, current, calendar, sina_history, &by_code);
    }
    if let Some(cs) = current {
        apply_current(&mut timeline, index_id, cs, &mut audit)?;
    }
    if let Some(stock) = timeline.values().flatten().find(|s| !by_id.contains_key(s)) {
        return Err(invalid(format!("missing stock {stock} in SecurityInfo")));
    }
    if timeline.is_empty() {
        return Err(invalid("no constituent snapshot through cutoff"));
    }

    let rows = membership_intervals(
        index_id,
        list_date,
        cutoff_date,
        calendar,
        &by_id,
        (timeline, shifted),
        &mut audit,
    )?;
    validate_index_constituents_against_refs(&rows, calendar, securities)?;
    Ok(rows)
}

fn membership_intervals(
    index_id: SecurityId,
    list_date: TradeDate,
    cutoff_date: TradeDate,
    calendar: &TradingCalendar,
    by_id: &HashMap<SecurityId, &SecurityInfo>,
    (timeline, shifted): (Timeline, BTreeSet<TradeDate>),
    audit: &mut Option<&mut AuditLog>,
) -> Result<Vec<IndexConstituent>, IngestError> {
    let csi300 = BaoStockIndexKind::from_index_id(index_id) == Some(BaoStockIndexKind::Hs300);
    let mut open = BTreeMap::new();
    let mut prev = Codes::new();
    let mut rows = Vec::new();
    for (date, codes) in timeline {
        for stock in prev.difference(&codes) {
            if let Some(start) = open.remove(stock) {
                let sec = by_id[stock];
                let delist = sec.delist_date.filter(|&d| {
                    d > start
                        && (d <= date
                            || (csi300
                                && !shifted.contains(&date)
                                && d.days_since_epoch() <= date.days_since_epoch() + 10))
                });
                let end = delist.or_else(|| on_or_after(calendar, date));
                if let Some(d) = delist {
                    rule(
                        audit,
                        format!("{index_id}/{stock}/{date}"),
                        "delist_date_transition_calibration",
                        d.to_string(),
                    )?;
                }
                rows.push(IndexConstituent {
                    index_id,
                    security_id: *stock,
                    in_date: start,
                    out_date: end.filter(|d| *d <= cutoff_date),
                });
            }
        }
        for stock in codes.difference(&prev) {
            let sec = by_id[stock];
            if let Some(start) = on_or_after(calendar, date.max(sec.list_date).max(list_date))
                .filter(|d| *d <= cutoff_date)
                && (csi300 || sec.delist_date.is_none_or(|end| start < end))
            {
                open.insert(*stock, start);
            }
        }
        prev = codes;
    }
    for (stock, start) in open {
        let end = by_id[&stock].delist_date.filter(|d| *d <= cutoff_date);
        if let Some(d) = end {
            rule(
                audit,
                format!("{index_id}/{stock}/{start}"),
                "delist_date_transition_calibration",
                d.to_string(),
            )?;
        }
        rows.push(IndexConstituent {
            index_id,
            security_id: stock,
            in_date: start,
            out_date: end,
        });
    }
    rows.sort_by_key(|r| (r.security_id, r.in_date));
    let mut merged: Vec<IndexConstituent> = Vec::new();
    for row in rows {
        if row.out_date.is_some_and(|d| d <= row.in_date) {
            rule(
                audit,
                format!("{index_id}/{}/{}", row.security_id, row.in_date),
                "invalid_short_pulse",
                format!("out_date {:?}", row.out_date),
            )?;
        } else if let Some(last) = merged.last_mut()
            && last.security_id == row.security_id
            && last.out_date == Some(row.in_date)
        {
            last.out_date = row.out_date
        } else {
            merged.push(row)
        }
    }
    Ok(merged)
}

pub fn prepare_index_constituents(
    store: &DataStore,
    cutoff: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexConstituent>, IngestError> {
    prepare_index_constituents_with_refs(
        store,
        cutoff,
        &store.read_trading_calendar()?,
        &store.read_security_info()?,
        audit,
    )
}
pub fn prepare_index_constituents_with_refs(
    store: &DataStore,
    cutoff: TradeDate,
    calendar: &TradingCalendar,
    securities: &[qsuite_core::SecurityInfo],
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<IndexConstituent>, IngestError> {
    let cache = RawCache::new(store.raw_dir());
    let read = |rel: String| cache.read_verified(&rel).map(|r| r.0);
    let mut rows = Vec::new();
    for sec in securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Index && s.list_date <= cutoff)
    {
        let id = sec.security_id;
        if !has_index_constituent_sources(id) && broad_index_spec(id).is_some() {
            continue;
        }
        let kind = BaoStockIndexKind::from_index_id(id)
            .ok_or_else(|| invalid(format!("unsupported index {id}")))?;
        let current = parse_csindex_cons_xls(&read(index_cons_xls_rel(id))?)?;
        let mut notices = Vec::new();
        for n in notices_for(kind) {
            notices.push(parse_csindex_adjustment_notice(&read(index_notice_rel(
                id, n,
            ))?)?);
        }
        let mut sina = Vec::new();
        let rel = index_sina_history_manifest_rel(id);
        if cache.data_path(&rel).exists() || cache.meta_path(&rel).exists() {
            for p in 1..=HistoryPages::read(&cache, id)?.pages {
                sina.extend(parse_sina_history_component_page(&read(
                    index_sina_history_page_rel(id, p),
                )?)?);
            }
        }
        let mut snapshots = Vec::new();
        let first_bs = baostock_floor(sec.list_date)?;
        let early_anchor = kind == BaoStockIndexKind::Hs300
            && cutoff < first_bs
            && cache
                .data_path(&index_baostock_year_rel(id, first_bs.year()))
                .exists();
        if cutoff >= first_bs || early_anchor {
            let cutoff_year = cutoff.year().max(first_bs.year());
            let mut last_year = cutoff_year;
            if kind == BaoStockIndexKind::Hs300 {
                for &(observed, effective) in CSI300_BAOSTOCK_EFFECTIVE_SHIFTS {
                    let effective: TradeDate = effective.parse()?;
                    if effective <= cutoff && calendar.contains(effective) {
                        last_year = last_year.max(observed.parse::<TradeDate>()?.year());
                    }
                }
            }
            for year in first_bs.year()..=last_year {
                let rel = index_baostock_year_rel(id, year);
                if year > cutoff_year && !cache.data_path(&rel).exists() {
                    continue;
                }
                let (bytes, meta) = cache.read_verified(&rel)?;
                let required_end = cutoff.min(TradeDate::from_ymd(year, 12, 31)?);
                if let Some((_, end)) = meta.url.rsplit_once("&end=")
                    && end.parse::<TradeDate>()? < required_end
                {
                    return Err(invalid(format!(
                        "BaoStock {year} cache ends {end}, requested {required_end}"
                    )));
                }
                let raw: BaoStockYearFile = serde_json::from_slice(&bytes)?;
                if year != raw.year
                    || (kind == BaoStockIndexKind::Hs300
                        && !raw.snapshots.iter().any(|s| !s.codes.is_empty()))
                {
                    return Err(invalid(format!("invalid or empty BaoStock year {year}")));
                }
                snapshots.extend(raw.snapshots);
            }
        }
        rows.extend(reconcile_index_constituents(
            id,
            sec.list_date,
            calendar,
            securities,
            &snapshots,
            &notices,
            Some(&current),
            &sina,
            cutoff,
            audit.as_deref_mut(),
        )?);
    }
    rows.sort_by_key(|r| (r.index_id, r.security_id, r.in_date));
    Ok(rows)
}
pub fn build_index_constituents(
    store: &DataStore,
    cutoff: TradeDate,
    audit: Option<&mut AuditLog>,
) -> Result<(Vec<IndexConstituent>, Manifest), IngestError> {
    let rows = prepare_index_constituents(store, cutoff, audit)?;
    let manifest = if rows.is_empty() {
        store.read_manifest()?
    } else {
        store.publish_index_constituent(&rows)?
    };
    Ok((rows, manifest))
}
pub fn build_index_tables(
    store: &DataStore,
    cutoff: TradeDate,
    mut audit: Option<&mut AuditLog>,
) -> Result<(Vec<IndexDailyBar>, Vec<IndexConstituent>, Manifest), IngestError> {
    let bars = prepare_index_daily_bars(store, cutoff, audit.as_deref_mut())?;
    let rows = prepare_index_constituents(store, cutoff, audit)?;
    let manifest = if rows.is_empty() {
        store.publish_index_daily_bar(&bars)?
    } else {
        store.publish_index_tables(&bars, &rows)?
    };
    Ok((bars, rows, manifest))
}
