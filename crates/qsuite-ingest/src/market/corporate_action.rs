use super::*;
use qsuite_core::*;
use std::collections::{BTreeMap, BTreeSet};

impl RawCorporateActionEvent {
    pub(super) fn terms(&self) -> (Decimal, Decimal, Decimal, Option<Decimal>, Option<Decimal>) {
        (
            self.cash_dividend_per_unit,
            self.bonus_ratio,
            self.rights_ratio,
            self.rights_price,
            self.split_multiplier,
        )
    }
    fn reference(&self, previous: Decimal, alpha: Decimal) -> Option<Decimal> {
        let (cash, bonus, rights, price, split) = self.terms();
        if [cash, bonus, rights, price.unwrap_or_default()]
            .iter()
            .any(|v| *v < Decimal::ZERO || to_scaled_i64(*v, DIVIDEND_SCALE).is_err())
            || split
                .is_some_and(|v| v <= Decimal::ZERO || to_scaled_i64(v, DIVIDEND_SCALE).is_err())
        {
            return None;
        }
        let proceeds = if rights.is_zero() {
            Decimal::ZERO
        } else {
            rights.checked_mul(price?)?
        };
        let denominator = split.unwrap_or(Decimal::ONE + (bonus + rights) * alpha);
        (previous + (proceeds - cash) * alpha)
            .checked_div(denominator)
            .filter(|p| *p > Decimal::ZERO)
    }
}

// F10 publishes dividend and split records in separate tables. A-share sources
// likewise separate allotments from ordinary distributions on the same ex-date.
pub(super) fn merge_provider_day(
    records: &[&RawCorporateActionEvent],
) -> Option<RawCorporateActionEvent> {
    let mut combined = records[0].clone();
    for other in records.iter().skip(1) {
        if other.terms() == records[0].terms() {
            continue;
        }
        for (current, additional) in [
            (
                &mut combined.cash_dividend_per_unit,
                other.cash_dividend_per_unit,
            ),
            (&mut combined.bonus_ratio, other.bonus_ratio),
            (&mut combined.rights_ratio, other.rights_ratio),
        ] {
            if current.is_zero() {
                *current = additional;
            } else if !additional.is_zero() && *current != additional {
                return None;
            }
        }
        for (current, additional) in [
            (&mut combined.rights_price, other.rights_price),
            (&mut combined.split_multiplier, other.split_multiplier),
        ] {
            if current.is_none() {
                *current = additional;
            } else if additional.is_some() && *current != additional {
                return None;
            }
        }
    }
    Some(combined)
}

fn consolidate(events: Vec<&RawCorporateActionEvent>) -> Vec<RawCorporateActionEvent> {
    let mut by_source: BTreeMap<&str, Vec<&RawCorporateActionEvent>> = BTreeMap::new();
    for e in events {
        let records = by_source.entry(&e.source).or_default();
        if !records.iter().any(|r| r.terms() == e.terms()) {
            records.push(e);
        }
    }
    let mut candidates = Vec::new();
    for records in by_source.into_values() {
        if let Some(combined) = merge_provider_day(&records) {
            candidates.push(combined);
        } else {
            candidates.extend(records.into_iter().cloned());
        }
    }
    candidates
}

pub fn reconcile_and_check_corporate_actions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<CorporateAction>> {
    if !bars.iter().map(|b| b.trade_date).is_sorted_by(|a, b| a < b) {
        return Err(invalid(format!(
            "duplicate or unordered daily bars for {}",
            sec.security_id
        )));
    }
    let mut by_date: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let Some(first) = bars.first().map(|b| b.trade_date) else {
        return Ok(vec![]);
    };
    let last = bars.last().unwrap().trade_date;
    for e in raw_events
        .iter()
        .filter(|e| e.security_id == sec.security_id && (first..=last).contains(&e.ex_date))
    {
        by_date.entry(e.ex_date).or_default().push(e);
    }
    let mut factor = Decimal::ONE;
    let mut previous = None;
    let mut result = Vec::new();
    for b in bars {
        let date = b.trade_date;
        let key = format!("{} {date}", sec.security_id);
        let tolerance = if date.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            sec.tick_size()
        };
        if let Some(events) = by_date.remove(&date) {
            let events = consolidate(events);
            let Some(prev) = previous else {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &key,
                    "ignore_first_day_event",
                    events.len(),
                )?;
                previous = Some(b.close);
                continue;
            };
            let mut matches = Vec::new();
            for e in &events {
                let Some(standard) = e.reference(prev, Decimal::ONE) else {
                    continue;
                };
                let alpha = if sec.security_type == SecurityType::Stock {
                    Decimal::new(9, 1)
                } else {
                    Decimal::ONE
                };
                let Some(reduced) = e.reference(prev, alpha) else {
                    continue;
                };
                if b.trade_status == TradeStatus::Trading
                    && (b.pre_close < standard.min(reduced) - tolerance
                        || b.pre_close > standard.max(reduced) + tolerance)
                {
                    continue;
                }
                let support: BTreeSet<_> = events
                    .iter()
                    .filter(|v| v.terms() == e.terms())
                    .map(|v| v.source.as_str())
                    .collect();
                matches.push((e, support, (standard - b.pre_close).abs()));
            }
            matches.sort_by_key(|(_, support, error)| (std::cmp::Reverse(support.len()), *error));
            let Some((chosen, sources, error)) = matches.first() else {
                let distinct_sources = events
                    .iter()
                    .map(|e| e.source.as_str())
                    .collect::<BTreeSet<_>>()
                    .len();
                if b.trade_status == TradeStatus::Trading
                    && (b.pre_close - prev).abs() < tolerance
                    && distinct_sources == 1
                {
                    special(
                        audit.as_deref_mut(),
                        "corporate_action",
                        &key,
                        "discard_misdated_single_source_event",
                        format!("{}: {:?}", events[0].source, events[0].terms()),
                    )?;
                    previous = Some(b.close);
                    continue;
                }
                return Err(failed(
                    audit,
                    "corporate_action",
                    &key,
                    "no event explains official reference price",
                ));
            };
            if let Some(log) = audit.as_deref_mut() {
                if events
                    .iter()
                    .map(|e| &e.source)
                    .collect::<BTreeSet<_>>()
                    .len()
                    == 1
                {
                    log.record(AuditEvent::SingleSourceFallback {
                        entity: "corporate_action".into(),
                        key: key.clone(),
                        source: chosen.source.clone(),
                        value: format!("{:?}", chosen.terms()),
                        reason: "sole event source".into(),
                    })?;
                }
                for other in events.iter().filter(|e| e.terms() != chosen.terms()) {
                    log.record(AuditEvent::DiscrepancyResolved {
                        entity: "corporate_action".into(),
                        key: key.clone(),
                        chosen: format!("{:?}", chosen.terms()),
                        majority_sources: sources.iter().map(|s| s.to_string()).collect(),
                        dissenting_source: other.source.clone(),
                        dissenting_value: format!("{:?}", other.terms()),
                    })?;
                }
            }
            if b.trade_status == TradeStatus::Suspended {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &key,
                    "suspended_without_quote",
                    b.pre_close,
                )?;
            } else if *error > tolerance {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &key,
                    "differential_distribution",
                    b.pre_close,
                )?;
            }
            let cash = chosen.cash_dividend_per_unit;
            let multiplier = if chosen.rights_ratio > Decimal::ZERO {
                mul_div_round_half_up(prev - cash, Decimal::ONE, b.pre_close, DIVIDEND_SCALE)?
            } else {
                chosen
                    .split_multiplier
                    .unwrap_or(Decimal::ONE + chosen.bonus_ratio)
            };
            factor = mul_div_round_half_up(factor, prev, b.pre_close, ADJ_FACTOR_SCALE)?;
            let action = CorporateAction {
                security_id: sec.security_id,
                ex_date: date,
                cash_dividend_per_unit: cash,
                share_multiplier: multiplier,
                cum_adj_factor: factor,
            };
            action.validate()?;
            result.push(action);
        } else if let Some(prev) = previous
            && b.trade_status == TradeStatus::Trading
            && (b.pre_close - prev).abs() >= tolerance
        {
            if date.to_ymd() >= (1996, 12, 16) {
                return Err(failed(
                    audit,
                    "corporate_action",
                    &key,
                    "official reference gap without event",
                ));
            }
            special(
                audit.as_deref_mut(),
                "corporate_action",
                &key,
                "early_reference_alignment",
                format!("{} -> {prev}", b.pre_close),
            )?;
            b.pre_close = prev;
        }
        previous = Some(b.close);
    }
    if let Some(date) = by_date.keys().next() {
        return Err(failed(
            audit,
            "corporate_action",
            &format!("{} {date}", sec.security_id),
            "ex-date missing from trading calendar",
        ));
    }
    Ok(result)
}
