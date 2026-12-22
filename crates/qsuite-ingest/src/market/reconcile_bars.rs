use super::*;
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

fn valid_price(v: Decimal, tick: Decimal) -> bool {
    v > Decimal::ZERO
        && v.scale() <= PRICE_SCALE
        && to_scaled_i64(v, PRICE_SCALE).is_ok()
        && (v % tick).is_zero()
}

fn valid_amount(v: Decimal) -> bool {
    v >= Decimal::ZERO && v.scale() <= PRICE_SCALE && to_scaled_i64(v, PRICE_SCALE).is_ok()
}

fn vwap_consistent(
    trade_date: TradeDate,
    amount: Decimal,
    volume: i64,
    low: Decimal,
    high: Decimal,
    tick: Decimal,
) -> bool {
    let (Ok(amount), Ok(low), Ok(high), Ok(tick)) = (
        to_scaled_i64(amount, PRICE_SCALE),
        to_scaled_i64(low, PRICE_SCALE),
        to_scaled_i64(high, PRICE_SCALE),
        to_scaled_i64(tick, PRICE_SCALE),
    ) else {
        return false;
    };
    let ymd = trade_date.to_ymd();
    let (low_mul, high_mul) = if ymd < (1995, 1, 1) {
        (980, 1020)
    } else {
        (995, 1005)
    };
    let amount = i128::from(amount) * 1000;
    let low = i128::from(low) * low_mul;
    let high = i128::from(high) * high_mul;
    let tick = i128::from(tick) * 1000;
    let amt_tol = if ymd < (1995, 1, 1) {
        10_000_000_000_i128
    } else {
        10_000_000_i128
    };
    let vol_tol = if ymd < (1996, 12, 16) && volume % 100 == 0 {
        50_i128
    } else if ymd < (1995, 1, 1) && volume % 10 == 0 {
        5_i128
    } else {
        0_i128
    };
    let lo_amt = (amount - amt_tol).max(0);
    let hi_amt = amount + amt_tol;
    let hi_vol = i128::from(volume) + vol_tol;
    let lo_vol = (i128::from(volume) - vol_tol).max(1);
    let floor_lo = lo_amt.div_euclid(hi_vol);
    let ceil_hi = hi_amt.div_euclid(lo_vol) + i128::from(hi_amt.rem_euclid(lo_vol) != 0);
    ceil_hi >= (low - tick).max(0) && floor_lo <= high + tick
}

#[allow(clippy::too_many_arguments)]
pub fn build_security_daily_bars(
    sec: &SecuritySeed,
    calendar: &TradingCalendar,
    cutoff_date: TradeDate,
    primary: &[RawMarketBar],
    sse_yunhq_fallback: &[RawMarketBar],
    bar_patch: Option<&SecurityDailyBarPatch>,
    regime_patch: Option<&SecurityRegimePatch>,
    notice_delist_start: Option<TradeDate>,
    mut audit: Option<&mut AuditLog>,
) -> Result<Vec<CleanMarketBar>> {
    let Some((start, end)) = sec.effective_bounds(cutoff_date) else {
        return Ok(vec![]);
    };
    let id = sec.security_id.to_string();
    let (source_name, base_rows) = if !primary.is_empty() {
        ("baostock", primary)
    } else if !sse_yunhq_fallback.is_empty() {
        if let Some(log) = audit.as_deref_mut() {
            log.record(AuditEvent::SingleSourceFallback {
                entity: "daily_bar".into(),
                key: id.clone(),
                source: "sse_yunhq".into(),
                value: format!("{} rows", sse_yunhq_fallback.len()),
                reason: "primary BaoStock returned no rows".into(),
            })?;
        }
        ("sse_yunhq", sse_yunhq_fallback)
    } else {
        ("baostock", &[][..])
    };

    let trunc = bar_patch.and_then(|p| p.truncate.as_ref());
    if let Some(t) = trunc {
        special(
            audit.as_deref_mut(),
            "daily_bar",
            &id,
            "patch_truncate",
            &t.reason,
        )?;
    }

    let mut bars_by_date: BTreeMap<TradeDate, RawMarketBar> = BTreeMap::new();
    let first_primary = primary.iter().map(|row| row.trade_date).min();
    let etf_gap_fill = sec.security_type == SecurityType::Etf && !sse_yunhq_fallback.is_empty();
    let primary_dates: std::collections::BTreeSet<_> = primary
        .iter()
        .filter(|_| etf_gap_fill)
        .map(|r| r.trade_date)
        .collect();
    let supplementary = sse_yunhq_fallback.iter().filter(|r| {
        first_primary.is_some_and(|first| {
            r.trade_date < first || (etf_gap_fill && !primary_dates.contains(&r.trade_date))
        }) && (start..=end).contains(&r.trade_date)
    });
    let mut backfilled = 0;
    for (source_name, r) in base_rows
        .iter()
        .map(|r| (source_name, r))
        .chain(supplementary.map(|r| ("sse_yunhq", r)))
    {
        if let Some(t) = trunc
            && (t.before.is_some_and(|b| r.trade_date < b)
                || t.after.is_some_and(|a| r.trade_date > a))
        {
            continue;
        }
        if bars_by_date.insert(r.trade_date, r.clone()).is_some() {
            return Err(invalid(format!("duplicate {source_name} {}", r.trade_date)));
        }
        backfilled += usize::from(first_primary.is_some() && source_name == "sse_yunhq");
    }
    if backfilled > 0
        && let Some(log) = audit.as_deref_mut()
    {
        log.record(AuditEvent::SingleSourceFallback {
            entity: "daily_bar".into(),
            key: id.clone(),
            source: "sse_yunhq".into(),
            value: format!("{backfilled} rows"),
            reason: "BaoStock history gap".into(),
        })?;
    }

    if let Some(patch) = bar_patch {
        for (&d, reason) in &patch.drops {
            bars_by_date.remove(&d);
            if (start..=end).contains(&d) {
                special(
                    audit.as_deref_mut(),
                    "daily_bar",
                    &format!("{id} {d}"),
                    "patch_drop",
                    reason,
                )?;
            }
        }
        for (&d, ov) in &patch.overrides {
            if !(start..=end).contains(&d) {
                continue;
            }
            if let Some(existing) = bars_by_date.get_mut(&d) {
                if let Some(v) = ov.pre_close {
                    existing.pre_close = Some(v);
                }
                if let Some(v) = ov.open {
                    existing.open = v;
                }
                if let Some(v) = ov.high {
                    existing.high = v;
                }
                if let Some(v) = ov.low {
                    existing.low = v;
                }
                if let Some(v) = ov.close {
                    existing.close = v;
                }
                if let Some(v) = ov.volume {
                    existing.volume = v;
                }
                if let Some(v) = ov.amount {
                    existing.amount = Some(v);
                }
                if let Some(v) = ov.trade_status {
                    existing.trade_status = Some(v);
                }
                if let Some(v) = ov.is_st {
                    existing.is_st = Some(v);
                }
            } else {
                let status = ov.trade_status.unwrap_or(TradeStatus::Trading);
                let new_bar = if status == TradeStatus::Suspended {
                    let p = ov.pre_close.or(ov.close).unwrap_or(Decimal::ZERO);
                    RawMarketBar {
                        trade_date: d,
                        pre_close: ov.pre_close,
                        open: p,
                        high: p,
                        low: p,
                        close: p,
                        volume: ov.volume.unwrap_or(0),
                        amount: Some(ov.amount.unwrap_or(Decimal::ZERO)),
                        trade_status: Some(TradeStatus::Suspended),
                        is_st: ov.is_st,
                    }
                } else {
                    let (Some(open), Some(high), Some(low), Some(close), Some(volume)) =
                        (ov.open, ov.high, ov.low, ov.close, ov.volume)
                    else {
                        return Err(invalid(format!(
                            "incomplete trading bar override for {id} {d}"
                        )));
                    };
                    RawMarketBar {
                        trade_date: d,
                        pre_close: ov.pre_close,
                        open,
                        high,
                        low,
                        close,
                        volume,
                        amount: ov.amount,
                        trade_status: Some(TradeStatus::Trading),
                        is_st: ov.is_st,
                    }
                };
                bars_by_date.insert(d, new_bar);
            }
            special(
                audit.as_deref_mut(),
                "daily_bar",
                &format!("{id} {d}"),
                "patch_override",
                &ov.reason,
            )?;
        }
    }

    let st_dates = bars_by_date
        .values()
        .filter(|b| b.is_st == Some(true))
        .map(|b| b.trade_date)
        .collect();
    let delisting_dates = resolve_delisting_arrangement_dates(
        sec,
        calendar,
        cutoff_date,
        &bars_by_date,
        regime_patch,
        notice_delist_start,
        audit.as_deref_mut(),
    )?;
    let risk_map = resolve_daily_risk_status_map(sec, calendar, &st_dates, &delisting_dates);

    let tick = sec.tick_size();
    let mut prev: Option<Decimal> = None;
    let mut result = Vec::new();

    for &date in calendar
        .dates()
        .iter()
        .filter(|d| start <= **d && **d <= end)
    {
        let key = format!("{id} {date}");
        let risk_status = if sec.security_type == SecurityType::Etf {
            RiskStatus::Normal
        } else {
            risk_map.get(&date).copied().unwrap_or(RiskStatus::Normal)
        };
        let raw_opt = bars_by_date.get(&date);
        let is_suspended = raw_opt.is_none_or(RawMarketBar::is_suspended);

        let bar = if is_suspended {
            if let Some(r) = raw_opt
                && (r.volume != 0 || r.amount.is_some_and(|a| !a.is_zero()))
            {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "suspended bar has non-zero turnover",
                ));
            }
            let raw_pre = raw_opt.and_then(|r| r.pre_close);
            if let Some(pc) = raw_pre
                && !valid_price(pc, tick)
            {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "invalid pre_close on suspended bar",
                ));
            }
            let Some(p) = raw_pre.or(prev) else {
                if raw_opt.is_some() {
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
            let r = raw_opt.unwrap();
            if r.volume < 0
                || ![r.open, r.high, r.low, r.close]
                    .into_iter()
                    .all(|v| valid_price(v, tick))
                || r.low > r.open.min(r.close)
                || r.high < r.open.max(r.close)
            {
                return Err(failed(
                    audit,
                    "daily_bar",
                    &key,
                    "invalid primary OHLCV observation",
                ));
            }
            let pre_close = match r.pre_close {
                Some(pc) => {
                    if !valid_price(pc, tick) {
                        return Err(failed(
                            audit,
                            "daily_bar",
                            &key,
                            "invalid primary pre_close",
                        ));
                    }
                    pc
                }
                None => match prev {
                    Some(p) => p,
                    None => {
                        special(
                            audit.as_deref_mut(),
                            "daily_bar",
                            &key,
                            "first_open",
                            r.open,
                        )?;
                        r.open
                    }
                },
            };
            let amount = if r.volume == 0 {
                if r.amount.is_some_and(|a| !a.is_zero())
                    || [r.open, r.high, r.low, r.close] != [pre_close; 4]
                {
                    return Err(failed(
                        audit,
                        "daily_bar",
                        &key,
                        "inconsistent zero-volume trading bar",
                    ));
                }
                Decimal::ZERO
            } else {
                match r.amount {
                    Some(a) => {
                        if !valid_amount(a)
                            || !vwap_consistent(date, a, r.volume, r.low, r.high, tick)
                        {
                            return Err(failed(
                                audit,
                                "daily_bar",
                                &key,
                                "amount inconsistent with volume and [low, high]",
                            ));
                        }
                        a
                    }
                    None => {
                        return Err(failed(
                            audit,
                            "daily_bar",
                            &key,
                            "missing amount on non-zero volume bar",
                        ));
                    }
                }
            };
            if r.trade_status == Some(TradeStatus::Suspended) {
                special(
                    audit.as_deref_mut(),
                    "daily_bar",
                    &key,
                    "intraday_suspension_traded",
                    r.volume,
                )?;
            }
            CleanMarketBar {
                trade_date: date,
                pre_close,
                open: r.open,
                high: r.high,
                low: r.low,
                close: r.close,
                volume: r.volume,
                amount,
                trade_status: TradeStatus::Trading,
                risk_status,
                multi_source_confirmed: true,
            }
        };
        prev = Some(bar.close);
        result.push(bar);
    }
    if result.is_empty() && calendar.dates().iter().any(|d| start <= *d && *d <= end) {
        return Err(invalid(format!("no valid trades for {id}")));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn etf_gaps_backfill_from_exchange_fallback_or_mark_suspended() {
        let [a, b, c] = ["2024-01-02", "2024-01-03", "2024-01-04"].map(|d| d.parse().unwrap());
        let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, a, b, c]).unwrap();
        let sec = SecuritySeed {
            security_id: "511260.SH".parse().unwrap(),
            security_type: SecurityType::Etf,
            board: qsuite_core::Board::Etf,
            list_date: a,
            delist_date: None,
            is_limit_20_etf: false,
            is_recode_continuation: false,
        };
        let row = |trade_date| RawMarketBar {
            trade_date,
            pre_close: Some(100.into()),
            open: 100.into(),
            high: 100.into(),
            low: 100.into(),
            close: 100.into(),
            volume: 100,
            amount: Some(10000.into()),
            trade_status: Some(TradeStatus::Trading),
            is_st: None,
        };
        let build = |primary: &[_], fallback: &[_]| {
            build_security_daily_bars(&sec, &cal, c, primary, fallback, None, None, None, None)
        };
        // Absent raw session with no fallback marks the day suspended without failing.
        let missing = build(&[row(a), row(c)], &[]).unwrap();
        assert_eq!(missing.len(), 3);
        assert_eq!(missing[1].trade_status, TradeStatus::Suspended);
        // Exchange fallback fills the internal gap with real trading volume.
        let rows = build(&[row(a), row(c)], &[row(a), row(b), row(c)]).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1].volume, 100);
        assert_eq!(rows[1].trade_status, TradeStatus::Trading);
        let pause = RawMarketBar {
            volume: 0,
            amount: Some(Decimal::ZERO),
            trade_status: Some(TradeStatus::Suspended),
            ..row(b)
        };
        let rows = build(&[row(a), pause, row(c)], &[row(b)]).unwrap();
        assert_eq!(rows[1].trade_status, TradeStatus::Suspended);
    }

    #[test]
    fn vwap_tolerates_integer_yuan_rounding() {
        let date = "2025-06-02".parse().unwrap();
        let price = Decimal::new(949, 3);
        assert!(vwap_consistent(
            date,
            94.into(),
            100,
            price,
            price,
            Decimal::new(1, 3)
        ));
        let price = Decimal::new(591, 2);
        assert!(!vwap_consistent(
            date,
            1_242_582.into(),
            221_100,
            price,
            price,
            Decimal::new(1, 2)
        ));
    }
}
