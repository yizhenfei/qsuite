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
    fn action(&self, id: SecurityId, date: TradeDate) -> CorporateAction {
        CorporateAction {
            security_id: id,
            ex_date: date,
            action_kind: self.action_kind,
            cash_dividend_per_unit: self.cash_dividend_per_unit,
            share_multiplier: self.share_multiplier,
            rights_ratio: self.rights_ratio,
            rights_price: self.rights_price,
            cum_adj_factor: Decimal::ONE,
        }
    }

    fn reference_price(&self, previous: Decimal, tick: Decimal) -> Result<Decimal> {
        let proceeds = self.rights_ratio * self.rights_price;
        let price = (previous - self.cash_dividend_per_unit + proceeds)
            .checked_div(self.share_multiplier + self.rights_ratio)
            .ok_or(CoreError::DecimalOverflow)?;
        Ok(round_to_tick_half_up(price, tick)?)
    }
}

fn align_etf_action_dates(
    sec: &SecuritySeed,
    bars: &[CleanMarketBar],
    events: Vec<RawCorporateActionEvent>,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<RawCorporateActionEvent>> {
    if sec.security_type != SecurityType::Etf {
        return Ok(events);
    }
    let mut out = Vec::with_capacity(events.len());
    for mut ev in events.iter().cloned() {
        if ev.source != "fundf10" {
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
        let on_date = bars.get(idx).is_some_and(|b| b.trade_date == t);
        let after = idx + usize::from(on_date);
        if on_date
            && bars[idx].trade_status == TradeStatus::Trading
            && idx > 0
            && (bars[idx].pre_close - bars[idx - 1].close).abs() >= tol
        {
            out.push(ev);
            continue;
        }
        if after == bars.len() && ev.split_multiplier.is_some() {
            special(
                audit.as_deref_mut(),
                "corporate_action",
                &format!("{} {t}", sec.security_id),
                "etf_split_pending_next_trade_day",
                t,
            )?;
            continue;
        }
        if let Some(k) = (after..bars.len().min(after + 3))
            .find(|&k| k > 0 && bars[k].trade_status == TradeStatus::Trading)
        {
            let next_date = bars[k].trade_date;
            let prev = bars[k - 1].close;
            let pre = bars[k].pre_close;
            let key = format!("{} {next_date}", sec.security_id);
            let explains = |e: CandidateAction| {
                e.action(sec.security_id, next_date)
                    .check_reference_price(prev, pre, sec.security_type, sec.tick_size())
                    .is_some()
            };
            if (pre - prev).abs() >= tol
                && merge_day_events(&key, std::slice::from_ref(&ev))?.is_some_and(explains)
            {
                let existing: Vec<_> = events
                    .iter()
                    .filter(|e| e.ex_date == next_date && e.source == ev.source)
                    .cloned()
                    .collect();
                if !merge_day_events(&key, &existing)?.is_some_and(explains) {
                    special(
                        audit.as_deref_mut(),
                        "corporate_action",
                        &key,
                        "etf_action_deferred_ex_date",
                        format!("{t} -> {next_date}"),
                    )?;
                    ev.ex_date = next_date;
                }
            }
        }
        out.push(ev);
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

    type IsActive = fn(&RawCorporateActionEvent) -> bool;
    let priorities: [(&[&str], IsActive); 3] = [
        (
            &[
                "eastmoney_det",
                "fundf10",
                "sina",
                "eastmoney_bf",
                "pingzhongdata",
            ],
            |r| r.cash_dividend_per_unit > Decimal::ZERO || r.bonus_ratio > Decimal::ZERO,
        ),
        (&["eastmoney_allot", "sina", "eastmoney_bf"], |r| {
            r.rights_ratio > Decimal::ZERO
        }),
        (&["fundf10", "pingzhongdata"], |r| {
            r.split_multiplier.is_some()
        }),
    ];
    for (kind, (priority, active)) in priorities.into_iter().enumerate() {
        let Some(source) = priority
            .iter()
            .copied()
            .find(|&source| records.iter().any(|r| r.source == source && active(r)))
        else {
            continue;
        };
        let use_dist = kind == 0;
        let use_rights = kind == 1;
        let use_split = kind == 2;
        for r in records.iter().filter(|r| r.source == source) {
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
                if rights.is_some_and(|(_, price)| price != terms.1) {
                    return Err(invalid(format!(
                        "conflicting {source} rights terms on {key}"
                    )));
                }
                rights = Some((
                    rights
                        .map_or(Decimal::ZERO, |(ratio, _)| ratio)
                        .checked_add(terms.0)
                        .ok_or(CoreError::DecimalOverflow)?,
                    terms.1,
                ));
            }
            if use_split && let Some(multiplier) = r.split_multiplier {
                split = Some(
                    split
                        .unwrap_or(Decimal::ONE)
                        .checked_mul(multiplier)
                        .ok_or(CoreError::DecimalOverflow)?,
                );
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

fn backfill_suspensions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    events: &BTreeMap<TradeDate, CandidateAction>,
    mut audit: Option<&mut AuditLog>,
) -> Result<()> {
    let tick = sec.tick_size();
    for (&date, _) in events
        .iter()
        .filter(|(_, e)| e.action_kind != ActionKind::ShareReform)
    {
        let Ok(i @ 1..) = bars.binary_search_by_key(&date, |b| b.trade_date) else {
            continue;
        };
        let previous = bars[i - 1].close;
        let tol = if date.year() < 1995 {
            Decimal::new(5, 2)
        } else {
            tick
        };
        if bars[i].trade_status != TradeStatus::Suspended
            || (bars[i].pre_close - previous).abs() >= tol
        {
            continue;
        }
        let end = i + bars[i..]
            .iter()
            .take_while(|b| {
                b.trade_status == TradeStatus::Suspended && (b.pre_close - previous).abs() < tol
            })
            .count();
        let target = bars.get(end).map(|b| b.pre_close);
        let mut prices = BTreeMap::new();
        let mut cur = previous;
        let pending = events
            .range(date..=bars[end - 1].trade_date)
            .filter(|(_, e)| e.action_kind != ActionKind::ShareReform);
        let last_event = pending.clone().next_back().map(|(d, _)| d);
        let mut pending = pending.peekable();
        while let Some((&day, event)) = pending.next() {
            let action = event.action(sec.security_id, day);
            let p = match (target, pending.peek()) {
                (Some(p), None) => p,
                (None, Some(_)) => break,
                _ => event.reference_price(cur, tick)?,
            };
            if p <= Decimal::ZERO
                || action
                    .check_reference_price(cur, p, sec.security_type, tick)
                    .is_none()
            {
                break;
            }
            prices.insert(day, p);
            cur = p;
        }
        if prices.last_key_value().map(|(d, _)| d) == last_event {
            let mut p = previous;
            for b in &mut bars[i..end] {
                p = prices.get(&b.trade_date).copied().unwrap_or(p);
                b.pre_close = p;
                b.open = p;
                b.high = p;
                b.low = p;
                b.close = p;
            }
            special(
                audit.as_deref_mut(),
                "corporate_action",
                &format!("{} {date}", sec.security_id),
                "suspended_ex_date_backfill",
                cur,
            )?;
        } else {
            return Err(failed(
                audit,
                "corporate_action",
                &format!("{} {date}", sec.security_id),
                "no event explains official reference price",
            ));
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
    check_and_apply_corporate_actions(sec, bars, raw_events, None, audit)
}

pub fn check_and_apply_corporate_actions(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    ca_patch: Option<&SecurityCorporateActionPatch>,
    audit: Option<&mut AuditLog>,
) -> Result<Vec<CorporateAction>> {
    check_and_apply_corporate_actions_with_reference(sec, bars, raw_events, ca_patch, false, audit)
}

pub(super) fn check_and_apply_corporate_actions_with_reference(
    sec: &SecuritySeed,
    bars: &mut [CleanMarketBar],
    raw_events: &[RawCorporateActionEvent],
    ca_patch: Option<&SecurityCorporateActionPatch>,
    reference_from_actions: bool,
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
    let aligned = if reference_from_actions {
        in_window
    } else {
        align_etf_action_dates(sec, bars, in_window, audit.as_deref_mut())?
    };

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

    if !reference_from_actions {
        backfill_suspensions(sec, bars, &events_by_date, audit.as_deref_mut())?;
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
        if reference_from_actions && let Some(prev) = previous {
            b.pre_close = match events_by_date.get(&date) {
                Some(event) => event.reference_price(prev, sec.tick_size())?,
                None => prev,
            };
            if b.trade_status == TradeStatus::Suspended {
                b.open = b.pre_close;
                b.high = b.pre_close;
                b.low = b.pre_close;
                b.close = b.pre_close;
            }
        }
        if let Some(reset) = ExchangeReferencePriceReset::for_day(id, date) {
            let has_action = events_by_date.remove(&date).is_some();
            let prev = reset
                .check(previous, b.pre_close, b.trade_status, has_action)
                .map_err(|e| failed(audit.as_deref_mut(), "daily_bar", &key, &e.to_string()))?;
            let (pre_close, announcement) = (b.pre_close, reset.announcement);
            special(
                audit.as_deref_mut(),
                "daily_bar",
                &key,
                ExchangeReferencePriceReset::RULE,
                format!("previous close {prev}, pre_close {pre_close} ({announcement})"),
            )?;
            previous = Some(b.close);
            continue;
        }
        if let Some(ev) = events_by_date.remove(&date) {
            let prev = previous
                .ok_or_else(|| invalid(format!("missing previous close for event {key}")))?;
            let mut action = ev.action(id, date);
            let error = if b.trade_status == TradeStatus::Trading
                || ev.action_kind != ActionKind::ShareReform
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_reference_from_dividend_when_archived_quotes_omit_it() {
        let listed: TradeDate = "2026-01-16".parse().unwrap();
        let ex_date: TradeDate = "2026-01-19".parse().unwrap();
        let next: TradeDate = "2026-01-20".parse().unwrap();
        let id = "560890.SH".parse().unwrap();
        let sec = SecuritySeed {
            security_id: id,
            security_type: SecurityType::Etf,
            board: Board::Etf,
            list_date: listed,
            delist_date: Some(next.next_day().unwrap()),
            is_limit_20_etf: false,
            is_recode_continuation: false,
        };
        let quote = Decimal::new(1177, 3);
        let trading = CleanMarketBar {
            trade_date: listed,
            pre_close: quote,
            open: quote,
            high: quote,
            low: quote,
            close: quote,
            volume: 100,
            amount: Decimal::new(1177, 1),
            trade_status: TradeStatus::Trading,
            risk_status: RiskStatus::Normal,
            multi_source_confirmed: false,
        };
        let mut bars = [
            trading.clone(),
            CleanMarketBar {
                trade_date: ex_date,
                trade_status: TradeStatus::Suspended,
                volume: 0,
                amount: Decimal::ZERO,
                ..trading.clone()
            },
            CleanMarketBar {
                trade_date: next,
                ..trading
            },
        ];
        let event = RawCorporateActionEvent {
            source: "fundf10".into(),
            security_id: id,
            ex_date,
            cash_dividend_per_unit: Decimal::new(24, 3),
            bonus_ratio: Decimal::ZERO,
            rights_ratio: Decimal::ZERO,
            rights_price: None,
            split_multiplier: None,
        };
        let actions = check_and_apply_corporate_actions_with_reference(
            &sec,
            &mut bars,
            &[event],
            None,
            true,
            None,
        )
        .unwrap();
        assert_eq!(actions[0].ex_date, ex_date);
        assert_eq!(actions[0].cash_dividend_per_unit, Decimal::new(24, 3));
        assert_eq!(bars[1].close, Decimal::new(1153, 3));
        assert_eq!(bars[2].pre_close, bars[1].close);
    }
}
