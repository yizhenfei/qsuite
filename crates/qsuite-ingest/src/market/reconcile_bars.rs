use super::*;
use crate::{QuorumPolicy, SourceVote, resolve_quorum};
use qsuite_core::*;
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanMarketBar {
    pub trade_date: TradeDate,
    pub pre_close: Decimal,
    pub open: Decimal,
    pub high: Decimal,
    pub low: Decimal,
    pub close: Decimal,
    pub volume: i64,
    pub amount: Decimal,
    pub trade_status: TradeStatus,
    pub risk_status: RiskStatus,
    pub multi_source_confirmed: bool,
}

fn valid(b: &RawMarketBar, tick: Decimal) -> bool {
    b.volume >= 0
        && (b.volume > 0 || b.trade_status != Some(TradeStatus::Suspended))
        && b.low > Decimal::ZERO
        && [b.open, b.close]
            .iter()
            .all(|v| b.low <= *v && *v <= b.high)
        && [b.open, b.high, b.low, b.close].iter().all(|v| {
            (*v % tick).is_zero()
                && v.scale() <= PRICE_SCALE
                && to_scaled_i64(*v, PRICE_SCALE).is_ok()
        })
}

fn vote(
    candidates: &[(&str, &RawMarketBar)],
    field: &str,
    key: &str,
    value: impl Fn(&RawMarketBar) -> Option<Decimal>,
    tolerance: Decimal,
    mut audit: Option<&mut AuditLog>,
) -> Result<Decimal> {
    let votes: Vec<_> = candidates
        .iter()
        .filter_map(|(source, r)| {
            Some(SourceVote {
                source: (*source).into(),
                value: value(r)?,
            })
        })
        .collect();
    let exact_majority = votes
        .iter()
        .any(|v| votes.iter().filter(|w| w.value == v.value).count() > votes.len() / 2);
    if votes.len() >= 2 && !exact_majority {
        // Source priority breaks ties inside a rounding cluster. BaoStock and the
        // exchange report individual shares and yuan, unlike the lot-based feeds.
        let authoritative_pair =
            votes.len() == 2 && matches!(votes[0].source.as_str(), "baostock" | "sse_yunhq");
        let selected = if field == "amount" || authoritative_pair {
            votes.first()
        } else {
            votes.iter().find(|v| {
                votes
                    .iter()
                    .filter(|w| (w.value - v.value).abs() <= tolerance)
                    .count()
                    > votes.len() / 2
            })
        };
        if let Some(best) = selected {
            if let Some(log) = audit.as_deref_mut() {
                for v in votes.iter().filter(|v| v.value != best.value) {
                    log.record(AuditEvent::DiscrepancyResolved {
                        entity: field.into(),
                        key: key.into(),
                        chosen: best.value.to_string(),
                        majority_sources: vec![best.source.clone()],
                        dissenting_source: v.source.clone(),
                        dissenting_value: v.value.to_string(),
                    })?;
                }
            }
            return Ok(best.value);
        }
    }
    Ok(resolve_quorum(
        field,
        key,
        votes,
        QuorumPolicy::AllowSingleFallback,
        Some("sole valid historical observation"),
        audit,
    )?
    .into_value())
}

#[allow(clippy::too_many_arguments)]
pub fn reconcile_security_daily_bars(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    cutoff_date: TradeDate,
    baostock: &[RawMarketBar],
    tencent: &[RawMarketBar],
    sohu: &[RawMarketBar],
    fallback: &[RawMarketBar],
    risk_map: &BTreeMap<TradeDate, RiskStatus>,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<CleanMarketBar>> {
    reconcile_sources(
        sec,
        calendar,
        cutoff_date,
        &[
            ("baostock", baostock),
            ("sohu", sohu),
            ("tencent", tencent),
            ("fallback", fallback),
        ],
        risk_map,
        audit,
    )
}
pub(super) fn reconcile_sources(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    cutoff_date: TradeDate,
    sources: &[(&str, &[RawMarketBar])],
    risk_map: &BTreeMap<TradeDate, RiskStatus>,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<CleanMarketBar>> {
    let Some((start, end)) = sec.effective_bounds(cutoff_date) else {
        return Ok(vec![]);
    };
    let mut days: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for &(source, rows) in sources {
        for r in rows {
            let day = days.entry(r.trade_date).or_default();
            if day.iter().any(|(s, _)| *s == source) {
                return Err(invalid(format!("duplicate {source} {}", r.trade_date)));
            }
            day.push((source, r));
        }
    }
    let mut prev = None;
    let mut result = Vec::new();
    for &date in calendar
        .dates()
        .iter()
        .filter(|d| start <= **d && **d <= end)
    {
        let key = format!("{} {date}", sec.security_id);
        let risk_status = if sec.security_type == SecurityType::Etf {
            RiskStatus::Normal
        } else {
            risk_map.get(&date).copied().unwrap_or(RiskStatus::Normal)
        };
        let raw = days.get(&date).map(Vec::as_slice).unwrap_or_default();
        let tick = sec.tick_size();
        let mut candidates: Vec<_> = raw
            .iter()
            .copied()
            .filter(|(_, r)| valid(r, tick))
            .collect();
        if raw
            .iter()
            .any(|(s, r)| *s == "baostock" && r.trade_status == Some(TradeStatus::Suspended))
            && !candidates.iter().any(|(_, r)| r.volume > 0)
        {
            candidates.clear();
        }
        let bar = if candidates.is_empty() {
            if raw.iter().any(|(_, r)| r.volume != 0) {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "invalid trade observations",
                ));
            }
            let Some(p) = prev else {
                if !raw.is_empty() {
                    return Err(invalid(format!("no previous close for suspension {key}")));
                }
                continue;
            };
            CleanMarketBar {
                trade_date: date,
                pre_close: p,
                open: p,
                high: p,
                low: p,
                close: p,
                volume: 0,
                amount: Decimal::ZERO,
                trade_status: TradeStatus::Suspended,
                risk_status,
                multi_source_confirmed: false,
            }
        } else {
            if candidates.len() == 1
                && sec.delist_date.is_none()
                && sec.list_date.to_ymd() >= (1996, 12, 16)
            {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "single source outside historical fallback coverage",
                ));
            }
            let mut field = |name, f: fn(&RawMarketBar) -> Decimal| {
                vote(
                    &candidates,
                    name,
                    &key,
                    |r| Some(f(r)),
                    tick,
                    audit.as_deref_mut(),
                )
            };
            let open = field("open", |r| r.open)?;
            let high = field("high", |r| r.high)?;
            let low = field("low", |r| r.low)?;
            let close = field("close", |r| r.close)?;
            if low > open.min(close) || high < open.max(close) {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "inconsistent OHLC majority",
                ));
            }
            let volume = vote(
                &candidates,
                "volume",
                &key,
                |r| Some(r.volume.into()),
                100.into(),
                audit.as_deref_mut(),
            )?
            .mantissa() as i64;
            let pre_close = raw
                .iter()
                .find_map(|(_, r)| {
                    r.pre_close.filter(|p| {
                        *p > Decimal::ZERO
                            && p.scale() <= PRICE_SCALE
                            && to_scaled_i64(*p, PRICE_SCALE).is_ok()
                            && (*p % tick).is_zero()
                    })
                })
                .or(prev);
            if pre_close.is_none() {
                special(audit.as_deref_mut(), "daily_bar", &key, "first_open", open)?;
            }
            let amount = |r: &RawMarketBar| {
                r.amount.filter(|v| {
                    *v >= Decimal::ZERO
                        && v.scale() <= PRICE_SCALE
                        && to_scaled_i64(*v, PRICE_SCALE).is_ok()
                })
            };
            let amount = if candidates.iter().any(|(_, r)| amount(r).is_some()) {
                vote(
                    &candidates,
                    "amount",
                    &key,
                    amount,
                    Decimal::ZERO,
                    audit.as_deref_mut(),
                )?
            } else {
                special(audit.as_deref_mut(), "amount", &key, "missing_amount", 0)?;
                Decimal::ZERO
            };
            let multi_source_confirmed = candidates
                .iter()
                .filter(|(_, r)| [r.open, r.high, r.low, r.close] == [open, high, low, close])
                .count()
                >= 2;
            CleanMarketBar {
                trade_date: date,
                pre_close: pre_close.unwrap_or(open),
                open,
                high,
                low,
                close,
                volume,
                amount,
                trade_status: TradeStatus::Trading,
                risk_status,
                multi_source_confirmed,
            }
        };
        prev = Some(bar.close);
        result.push(bar);
    }
    if result.is_empty() && calendar.dates().iter().any(|d| start <= *d && *d <= end) {
        return Err(invalid(format!("no valid trades for {}", sec.security_id)));
    }
    Ok(result)
}
