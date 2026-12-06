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

fn provider_of(source: &str) -> &str {
    match source {
        "eastmoney_det" | "eastmoney_allot" | "eastmoney_bf" => "eastmoney",
        other => other,
    }
}

type ActionTerms = (Decimal, Decimal, Decimal, Option<Decimal>, Option<Decimal>);

enum DayResolution {
    MajorityNone {
        candidates: Vec<(RawCorporateActionEvent, BTreeSet<String>)>,
        none_voters: BTreeSet<String>,
    },
    Consensus(RawCorporateActionEvent),
    Tie {
        candidates: Vec<(RawCorporateActionEvent, BTreeSet<String>)>,
        none_voters: BTreeSet<String>,
        single_source: bool,
    },
}

/// Layer 2: resolve multi-source votes (including explicit `None` absence votes) before Layer 1.
fn resolve_day_quorum(
    key: &str,
    providers: &BTreeSet<String>,
    day_events: Vec<&RawCorporateActionEvent>,
    audit: Option<&mut AuditLog>,
) -> Result<DayResolution> {
    let mut by_provider: BTreeMap<&str, Vec<&RawCorporateActionEvent>> = BTreeMap::new();
    for e in day_events {
        let records = by_provider.entry(provider_of(&e.source)).or_default();
        if !records.iter().any(|r| r.terms() == e.terms()) {
            records.push(e);
        }
    }

    let mut none_voters: BTreeSet<String> = BTreeSet::new();
    let mut term_voters: BTreeMap<ActionTerms, (RawCorporateActionEvent, BTreeSet<String>)> =
        BTreeMap::new();
    let mut extra_candidates: Vec<(RawCorporateActionEvent, BTreeSet<String>)> = Vec::new();
    let mut all_provider_votes: Vec<(String, String)> = Vec::new();

    for provider in providers {
        let Some(records) = by_provider.get(provider.as_str()) else {
            none_voters.insert(provider.clone());
            all_provider_votes.push((provider.clone(), "None".into()));
            continue;
        };
        if let Some(combined) = merge_provider_day(records) {
            let terms = combined.terms();
            all_provider_votes.push((provider.clone(), format!("{terms:?}")));
            term_voters
                .entry(terms)
                .or_insert_with(|| (combined, BTreeSet::new()))
                .1
                .insert(provider.clone());
        } else {
            for r in records {
                let terms = r.terms();
                all_provider_votes.push((provider.clone(), format!("{terms:?}")));
                extra_candidates.push(((*r).clone(), BTreeSet::from([provider.clone()])));
            }
        }
    }

    let total_providers = providers.len();
    if total_providers >= 2 {
        if none_voters.len() * 2 > total_providers {
            let mut candidates: Vec<_> = term_voters.into_values().collect();
            candidates.extend(extra_candidates);
            return Ok(DayResolution::MajorityNone {
                candidates,
                none_voters,
            });
        }
        if let Some((best_terms, (chosen, voters))) = term_voters
            .iter()
            .max_by_key(|(_, (_, voters))| voters.len())
            && voters.len() * 2 > total_providers
        {
            if let Some(log) = audit {
                let chosen_str = format!("{best_terms:?}");
                let majority: Vec<String> = voters.iter().cloned().collect();
                for (source, value) in &all_provider_votes {
                    if value != &chosen_str {
                        log.record(AuditEvent::DiscrepancyResolved {
                            entity: "corporate_action".into(),
                            key: key.into(),
                            chosen: chosen_str.clone(),
                            majority_sources: majority.clone(),
                            dissenting_source: source.clone(),
                            dissenting_value: value.clone(),
                        })?;
                    }
                }
            }
            return Ok(DayResolution::Consensus(chosen.clone()));
        }
    }

    let mut candidates: Vec<_> = term_voters.into_values().collect();
    candidates.extend(extra_candidates);
    Ok(DayResolution::Tie {
        candidates,
        none_voters,
        single_source: total_providers <= 1,
    })
}

fn log_none_majority(
    audit: Option<&mut AuditLog>,
    key: &str,
    none_voters: &BTreeSet<String>,
    candidates: &[(RawCorporateActionEvent, BTreeSet<String>)],
) -> Result<()> {
    if let Some(log) = audit {
        let majority: Vec<String> = none_voters.iter().cloned().collect();
        for (other, other_sources) in candidates {
            for src in other_sources {
                log.record(AuditEvent::DiscrepancyResolved {
                    entity: "corporate_action".into(),
                    key: key.into(),
                    chosen: "None".into(),
                    majority_sources: majority.clone(),
                    dissenting_source: src.clone(),
                    dissenting_value: format!("{:?}", other.terms()),
                })?;
            }
        }
    }
    Ok(())
}

pub fn reconcile_and_check_corporate_actions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    audit: Option<&mut AuditLog>,
) -> Result<Vec<CorporateAction>> {
    let providers: Vec<&str> = raw_events
        .iter()
        .filter(|e| e.security_id == sec.security_id)
        .map(|e| provider_of(&e.source))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    reconcile_and_check_corporate_actions_with_providers(sec, bars, raw_events, &providers, audit)
}

pub fn reconcile_and_check_corporate_actions_with_providers(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    providers: &[&str],
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<CorporateAction>> {
    if !bars.iter().map(|b| b.trade_date).is_sorted_by(|a, b| a < b) {
        return Err(invalid(format!(
            "duplicate or unordered daily bars for {}",
            sec.security_id
        )));
    }
    let Some(first) = bars.first().map(|b| b.trade_date) else {
        return Ok(vec![]);
    };
    let last = bars.last().unwrap().trade_date;
    let mut provider_set: BTreeSet<String> = providers
        .iter()
        .map(|s| provider_of(s).to_owned())
        .collect();
    let mut raw_by_date: BTreeMap<TradeDate, Vec<&RawCorporateActionEvent>> = BTreeMap::new();
    for e in raw_events
        .iter()
        .filter(|e| e.security_id == sec.security_id && (first..=last).contains(&e.ex_date))
    {
        provider_set.insert(provider_of(&e.source).to_owned());
        raw_by_date.entry(e.ex_date).or_default().push(e);
    }

    // Layer 2: Multi-source quorum resolution across all candidate dates before Layer 1.
    let mut resolved_by_date: BTreeMap<TradeDate, DayResolution> = BTreeMap::new();
    for (date, day_events) in raw_by_date {
        let key = format!("{} {date}", sec.security_id);
        let resolution = resolve_day_quorum(&key, &provider_set, day_events, audit.as_deref_mut())?;
        resolved_by_date.insert(date, resolution);
    }

    // Layer 1: Strict domain verification and cumulative adjustment factor computation.
    let mut factor = Decimal::ONE;
    let mut previous: Option<Decimal> = None;
    let mut result = Vec::new();
    let alpha = if sec.security_type == SecurityType::Stock {
        Decimal::new(9, 1)
    } else {
        Decimal::ONE
    };
    for b in bars {
        let date = b.trade_date;
        let key = format!("{} {date}", sec.security_id);
        let tolerance = if date.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            sec.tick_size()
        };
        if let Some(resolution) = resolved_by_date.remove(&date) {
            let resolution = match resolution {
                DayResolution::MajorityNone {
                    candidates,
                    none_voters,
                } => {
                    let has_gap = previous.is_some_and(|prev| {
                        b.trade_status == TradeStatus::Trading
                            && (b.pre_close - prev).abs() >= tolerance
                    });
                    if !has_gap {
                        log_none_majority(audit.as_deref_mut(), &key, &none_voters, &candidates)?;
                        previous = Some(b.close);
                        continue;
                    }
                    DayResolution::Tie {
                        candidates,
                        none_voters,
                        single_source: false,
                    }
                }
                other => other,
            };
            let prev = previous
                .ok_or_else(|| invalid(format!("missing previous close for event {key}")))?;
            let (chosen, error) = match resolution {
                DayResolution::MajorityNone { .. } => unreachable!(),
                DayResolution::Consensus(chosen) => {
                    let Some(standard) = chosen.reference(prev, Decimal::ONE) else {
                        return Err(failed(
                            audit,
                            "corporate_action",
                            &key,
                            "no event explains official reference price",
                        ));
                    };
                    let Some(reduced) = chosen.reference(prev, alpha) else {
                        return Err(failed(
                            audit,
                            "corporate_action",
                            &key,
                            "no event explains official reference price",
                        ));
                    };
                    if b.trade_status == TradeStatus::Trading
                        && (b.pre_close < standard.min(reduced) - tolerance
                            || b.pre_close > standard.max(reduced) + tolerance)
                    {
                        return Err(failed(
                            audit,
                            "corporate_action",
                            &key,
                            "no event explains official reference price",
                        ));
                    }
                    (chosen, (standard - b.pre_close).abs())
                }
                DayResolution::Tie {
                    candidates,
                    none_voters,
                    single_source,
                } => {
                    let mut matches = Vec::new();
                    for (e, support) in &candidates {
                        let Some(standard) = e.reference(prev, Decimal::ONE) else {
                            continue;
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
                        matches.push((e, support, (standard - b.pre_close).abs()));
                    }
                    matches.sort_by_key(|(_, support, error)| {
                        (std::cmp::Reverse(support.len()), *error)
                    });
                    if let Some((chosen, sources, error)) = matches.first().copied() {
                        if let Some(log) = audit.as_deref_mut() {
                            if single_source {
                                log.record(AuditEvent::SingleSourceFallback {
                                    entity: "corporate_action".into(),
                                    key: key.clone(),
                                    source: chosen.source.clone(),
                                    value: format!("{:?}", chosen.terms()),
                                    reason: "sole event source".into(),
                                })?;
                            } else {
                                let chosen_str = format!("{:?}", chosen.terms());
                                let majority: Vec<String> = sources.iter().cloned().collect();
                                for (other, other_sources) in &candidates {
                                    if other.terms() != chosen.terms() {
                                        for src in other_sources {
                                            log.record(AuditEvent::DiscrepancyResolved {
                                                entity: "corporate_action".into(),
                                                key: key.clone(),
                                                chosen: chosen_str.clone(),
                                                majority_sources: majority.clone(),
                                                dissenting_source: src.clone(),
                                                dissenting_value: format!("{:?}", other.terms()),
                                            })?;
                                        }
                                    }
                                }
                                for src in &none_voters {
                                    log.record(AuditEvent::DiscrepancyResolved {
                                        entity: "corporate_action".into(),
                                        key: key.clone(),
                                        chosen: chosen_str.clone(),
                                        majority_sources: majority.clone(),
                                        dissenting_source: src.clone(),
                                        dissenting_value: "None".into(),
                                    })?;
                                }
                            }
                        }
                        (chosen.clone(), error)
                    } else if !none_voters.is_empty()
                        && b.trade_status == TradeStatus::Trading
                        && (b.pre_close - prev).abs() < tolerance
                    {
                        if let Some(log) = audit.as_deref_mut() {
                            let majority: Vec<String> = none_voters.iter().cloned().collect();
                            for (other, other_sources) in &candidates {
                                for src in other_sources {
                                    log.record(AuditEvent::DiscrepancyResolved {
                                        entity: "corporate_action".into(),
                                        key: key.clone(),
                                        chosen: "None".into(),
                                        majority_sources: majority.clone(),
                                        dissenting_source: src.clone(),
                                        dissenting_value: format!("{:?}", other.terms()),
                                    })?;
                                }
                            }
                        }
                        previous = Some(b.close);
                        continue;
                    } else {
                        return Err(failed(
                            audit,
                            "corporate_action",
                            &key,
                            "no event explains official reference price",
                        ));
                    }
                }
            };
            if b.trade_status == TradeStatus::Suspended {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &key,
                    "suspended_without_quote",
                    b.pre_close,
                )?;
            } else if error > tolerance {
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
    for (date, resolution) in resolved_by_date {
        let key = format!("{} {date}", sec.security_id);
        match resolution {
            DayResolution::MajorityNone {
                candidates,
                none_voters,
            } => {
                log_none_majority(audit.as_deref_mut(), &key, &none_voters, &candidates)?;
            }
            _ => {
                return Err(failed(
                    audit,
                    "corporate_action",
                    &key,
                    "ex-date missing from trading calendar",
                ));
            }
        }
    }
    Ok(result)
}
