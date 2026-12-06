use super::*;
use qsuite_core::*;
use std::collections::BTreeMap;

use daily_bar_sources::fixed;

struct CandidateAction {
    action_kind: ActionKind,
    cash_dividend_per_unit: Decimal,
    share_multiplier: Decimal,
    rights_ratio: Decimal,
    rights_price: Decimal,
}

impl CandidateAction {
    fn normalized(
        action_kind: ActionKind,
        cash_dividend_per_unit: Decimal,
        share_multiplier: Decimal,
        rights_ratio: Decimal,
        rights_price: Decimal,
    ) -> Result<Self> {
        Ok(Self {
            action_kind,
            cash_dividend_per_unit: fixed(cash_dividend_per_unit, DIVIDEND_SCALE)?,
            share_multiplier: fixed(share_multiplier, DIVIDEND_SCALE)?,
            rights_ratio: fixed(rights_ratio, DIVIDEND_SCALE)?,
            rights_price: fixed(rights_price, PRICE_SCALE)?,
        })
    }
}

fn is_supplement_source(source: &str) -> bool {
    matches!(source, "eastmoney_bf" | "pingzhongdata")
}

fn align_etf_split_dates(
    sec: &SecuritySeed,
    bars: &[CleanMarketBar],
    events: Vec<RawCorporateActionEvent>,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<RawCorporateActionEvent>> {
    if sec.security_type != SecurityType::Etf {
        return Ok(events);
    }
    let mut out = Vec::with_capacity(events.len());
    for mut ev in events {
        if ev.source != "fundf10" || ev.split_multiplier.is_none() {
            out.push(ev);
            continue;
        }
        let t = ev.ex_date;
        let tol = if t.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            sec.tick_size()
        };
        let idx = bars.partition_point(|b| b.trade_date < t);
        if idx < bars.len() && bars[idx].trade_date == t {
            let has_gap_on_t = idx > 0 && (bars[idx].pre_close - bars[idx - 1].close).abs() >= tol;
            if has_gap_on_t {
                out.push(ev);
            } else if idx + 1 < bars.len() {
                let next_date = bars[idx + 1].trade_date;
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &format!("{} {next_date}", sec.security_id),
                    "etf_split_t_plus_1",
                    format!("{t} -> {next_date}"),
                )?;
                ev.ex_date = next_date;
                out.push(ev);
            } else {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &format!("{} {t}", sec.security_id),
                    "etf_split_pending_next_trade_day",
                    t,
                )?;
            }
        } else if idx < bars.len() {
            let next_date = bars[idx].trade_date;
            special(
                audit.as_deref_mut(),
                "corporate_action",
                &format!("{} {next_date}", sec.security_id),
                "etf_split_t_plus_1",
                format!("{t} -> {next_date}"),
            )?;
            ev.ex_date = next_date;
            out.push(ev);
        }
    }
    Ok(out)
}

fn merge_day_events(
    key: &str,
    records: &[RawCorporateActionEvent],
) -> Result<Option<CandidateAction>> {
    let mut cash = Decimal::ZERO;
    let mut bonus = Decimal::ZERO;
    let mut rights = None;
    let mut split = None;
    let mut has_dist = false;

    for supplement in [false, true] {
        let use_dist = !has_dist;
        let use_rights = rights.is_none();
        let use_split = split.is_none();
        let source = if supplement { "supplement" } else { "primary" };
        for r in records
            .iter()
            .filter(|r| is_supplement_source(&r.source) == supplement)
        {
            if use_dist
                && (r.cash_dividend_per_unit > Decimal::ZERO || r.bonus_ratio > Decimal::ZERO)
            {
                has_dist = true;
                cash = cash
                    .checked_add(r.cash_dividend_per_unit)
                    .ok_or(CoreError::DecimalOverflow)?;
                bonus = bonus
                    .checked_add(r.bonus_ratio)
                    .ok_or(CoreError::DecimalOverflow)?;
            }
            if use_rights && r.rights_ratio > Decimal::ZERO {
                let terms = (r.rights_ratio, r.rights_price);
                if rights.is_some_and(|previous| previous != terms) {
                    return Err(invalid(format!(
                        "conflicting {source} rights terms on {key}"
                    )));
                }
                rights = Some(terms);
            }
            if use_split && let Some(multiplier) = r.split_multiplier {
                if split.is_some_and(|previous| previous != multiplier) {
                    return Err(invalid(format!(
                        "conflicting {source} split terms on {key}"
                    )));
                }
                split = Some(multiplier);
            }
        }
    }

    let (kind, multiplier, rights_ratio, rights_price) = if let Some((ratio, price)) = rights {
        let multiplier = Decimal::ONE
            .checked_add(bonus)
            .ok_or(CoreError::DecimalOverflow)?;
        (
            ActionKind::RightsIssue,
            multiplier,
            ratio,
            price.unwrap_or_default(),
        )
    } else if let Some(multiplier) = split {
        (
            ActionKind::EtfSplit,
            multiplier,
            Decimal::ZERO,
            Decimal::ZERO,
        )
    } else if has_dist {
        let multiplier = Decimal::ONE
            .checked_add(bonus)
            .ok_or(CoreError::DecimalOverflow)?;
        (
            ActionKind::Ordinary,
            multiplier,
            Decimal::ZERO,
            Decimal::ZERO,
        )
    } else {
        return Ok(None);
    };
    CandidateAction::normalized(kind, cash, multiplier, rights_ratio, rights_price).map(Some)
}

pub fn reconcile_and_check_corporate_actions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    audit: Option<&mut AuditLog>,
) -> Result<Vec<CorporateAction>> {
    check_and_apply_corporate_actions(sec, bars, raw_events, None, audit)
}

pub fn check_and_apply_corporate_actions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    ca_patch: Option<&SecurityCorporateActionPatch>,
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
    let id = sec.security_id;

    let in_window: Vec<RawCorporateActionEvent> = raw_events
        .iter()
        .filter(|e| e.security_id == id && (first..=last).contains(&e.ex_date))
        .cloned()
        .collect();
    let aligned = align_etf_split_dates(sec, bars, in_window, audit.as_deref_mut())?;

    let mut grouped: BTreeMap<TradeDate, Vec<RawCorporateActionEvent>> = BTreeMap::new();
    for ev in aligned {
        grouped.entry(ev.ex_date).or_default().push(ev);
    }
    let mut events_by_date: BTreeMap<TradeDate, CandidateAction> = BTreeMap::new();
    for (date, recs) in grouped {
        let key = format!("{id} {date}");
        if let Some(merged) = merge_day_events(&key, &recs)? {
            events_by_date.insert(date, merged);
        }
    }

    if let Some(patch) = ca_patch {
        for (&date, reason) in &patch.drops {
            events_by_date.remove(&date);
            if (first..=last).contains(&date) {
                special(
                    audit.as_deref_mut(),
                    "corporate_action",
                    &format!("{id} {date}"),
                    "patch_drop",
                    reason,
                )?;
            }
        }
        for (&date, up) in &patch.upserts {
            if !(first..=last).contains(&date) {
                continue;
            }
            events_by_date.insert(
                date,
                CandidateAction::normalized(
                    up.effective_kind(),
                    up.cash_dividend_per_unit,
                    up.effective_share_multiplier(),
                    up.rights_ratio,
                    up.rights_price.unwrap_or_default(),
                )?,
            );
            special(
                audit.as_deref_mut(),
                "corporate_action",
                &format!("{id} {date}"),
                "patch_upsert",
                &up.reason,
            )?;
        }
    }

    let mut factor = Decimal::ONE;
    let mut previous: Option<Decimal> = None;
    let mut result = Vec::new();

    for b in bars {
        let date = b.trade_date;
        let key = format!("{id} {date}");
        let tolerance = if date.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            sec.tick_size()
        };
        if let Some(ev) = events_by_date.remove(&date) {
            let prev = previous
                .ok_or_else(|| invalid(format!("missing previous close for event {key}")))?;
            let mut action = CorporateAction {
                security_id: id,
                ex_date: date,
                action_kind: ev.action_kind,
                cash_dividend_per_unit: ev.cash_dividend_per_unit,
                share_multiplier: ev.share_multiplier,
                rights_ratio: ev.rights_ratio,
                rights_price: ev.rights_price,
                cum_adj_factor: Decimal::ONE,
            };
            let has_gap = (b.pre_close - prev).abs() >= tolerance;
            let error = if b.trade_status == TradeStatus::Trading
                || (has_gap && ev.action_kind != ActionKind::ShareReform)
            {
                let Some(err) = action.check_reference_price(
                    prev,
                    b.pre_close,
                    sec.security_type,
                    sec.tick_size(),
                ) else {
                    return Err(failed(
                        audit,
                        "corporate_action",
                        &key,
                        "no event explains official reference price",
                    ));
                };
                err
            } else {
                Decimal::ZERO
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
            factor = fixed(
                action.next_cum_adj_factor(factor, prev, b.pre_close)?,
                ADJ_FACTOR_SCALE,
            )?;
            action.cum_adj_factor = factor;
            action.validate()?;
            action.validate_for_security_type(sec.security_type)?;
            result.push(action);
        } else if let Some(prev) = previous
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
            if b.trade_status == TradeStatus::Suspended {
                b.open = prev;
                b.high = prev;
                b.low = prev;
                b.close = prev;
            }
        }
        previous = Some(b.close);
    }

    if let Some((&date, _)) = events_by_date.first_key_value() {
        let key = format!("{id} {date}");
        return Err(failed(
            audit,
            "corporate_action",
            &key,
            "ex-date missing from trading calendar",
        ));
    }

    Ok(result)
}
