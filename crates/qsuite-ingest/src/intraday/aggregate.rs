#![expect(
    clippy::float_arithmetic,
    reason = "Dimensionless intraday statistical aggregates only; does not touch quote storage, order matching, or cash ledger"
)]

use qsuite_core::{Decimal, IntradayAggDaily, MinuteBar, is_regular_minute_bar_time};

pub const MIN_BARS_1M: usize = 30;
pub const MIN_BARS_5M: usize = 12;
const STD_EPS: f64 = 1e-12;
const VAR_EPS: f64 = 1e-24;
const SS_EPS: f64 = 1e-18;
const DENOM_EPS: f64 = 1e-12;
const AMIHUD_AMOUNT_SCALE: f64 = 10_000.0;

#[derive(Clone, Copy, Debug)]
struct BarF64 {
    bar_time: i32,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    amount: f64,
}

fn decimal_to_f64(value: Decimal) -> f64 {
    value.mantissa() as f64 / 10_f64.powi(value.scale() as i32)
}

fn finite_opt(value: f64) -> Option<f64> {
    value.is_finite().then_some(value)
}

fn pearson_corr(xs: &[f64], ys: &[f64]) -> Option<f64> {
    let n = xs.len();
    if n < 3 || n != ys.len() {
        return None;
    }
    let nf = n as f64;
    let mean_x = xs.iter().sum::<f64>() / nf;
    let mean_y = ys.iter().sum::<f64>() / nf;
    let mut cov = 0.0;
    let mut var_x = 0.0;
    let mut var_y = 0.0;
    for (&x, &y) in xs.iter().zip(ys.iter()) {
        let dx = x - mean_x;
        let dy = y - mean_y;
        cov += dx * dy;
        var_x += dx * dx;
        var_y += dy * dy;
    }
    if var_x <= VAR_EPS || var_y <= VAR_EPS {
        return None;
    }
    let r = cov / (var_x * var_y).sqrt();
    finite_opt(r.clamp(-1.0, 1.0))
}

fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    let med = if values.len() % 2 == 1 {
        values[mid]
    } else {
        0.5 * (values[mid - 1] + values[mid])
    };
    finite_opt(med)
}

fn normalize_bars(raw: &[MinuteBar], bar_mins: i32) -> Vec<BarF64> {
    let mut bars: Vec<BarF64> = raw
        .iter()
        .filter(|b| is_regular_minute_bar_time(b.bar_time) && b.bar_mins == bar_mins)
        .map(|b| BarF64 {
            bar_time: b.bar_time,
            open: decimal_to_f64(b.open),
            high: decimal_to_f64(b.high),
            low: decimal_to_f64(b.low),
            close: decimal_to_f64(b.close),
            volume: b.volume as f64,
            amount: decimal_to_f64(b.amount),
        })
        .filter(|b| {
            b.open.is_finite()
                && b.high.is_finite()
                && b.low.is_finite()
                && b.close.is_finite()
                && b.volume.is_finite()
                && b.amount.is_finite()
                && b.open > 0.0
                && b.high > 0.0
                && b.low > 0.0
                && b.close > 0.0
                && b.high >= b.low
                && b.volume >= 0.0
                && b.amount >= 0.0
        })
        .collect();
    bars.sort_by_key(|b| b.bar_time);
    bars.dedup_by_key(|b| b.bar_time);

    if bar_mins == 1
        && let Some(first) = bars.first().copied()
        && first.bar_time == 930
    {
        if let Some(second) = bars.get_mut(1)
            && second.bar_time == 931
        {
            second.open = first.open;
            second.high = second.high.max(first.high);
            second.low = second.low.min(first.low);
            second.volume += first.volume;
            second.amount += first.amount;
            bars.remove(0);
        } else {
            bars[0].bar_time = 931;
        }
    }
    bars
}

fn is_am(hhmm: i32) -> bool {
    hhmm <= 1130
}

fn window_return_and_share(
    bars: &[BarF64],
    lo: i32,
    hi: i32,
    total_vol: f64,
) -> (Option<f64>, Option<f64>) {
    let mut first_open = None;
    let mut last_close = None;
    let mut vol_sum = 0.0;
    let mut found = false;
    for b in bars {
        if b.bar_time >= lo && b.bar_time <= hi {
            if first_open.is_none() {
                first_open = Some(b.open);
            }
            last_close = Some(b.close);
            vol_sum += b.volume;
            found = true;
        }
    }
    if !found {
        return (None, None);
    }
    let ret = match (first_open, last_close) {
        (Some(o), Some(c)) if o > 0.0 => finite_opt(c / o - 1.0),
        _ => None,
    };
    let share = finite_opt((vol_sum / total_vol).clamp(0.0, 1.0));
    (ret, share)
}

/// Aggregates canonical regular-session `MinuteBar`s for one `(security_id, trade_date)` into
/// 16 dimensionless daily features.
///
/// Returns `None` when the day is empty, suspended, has fewer than the minimum valid bar count
/// (`30` for 1m, `12` for 5m), or has non-positive total volume / turnover.
///
/// When intra-day return standard deviation `<= 1e-12` (e.g. full-day one-line limit-up/down),
/// `id_vol`, `id_skew`, `id_kurt`, correlations, `id_down_vol_share`, and `id_path_efficiency`
/// all evaluate to `None` (`NaN` in `MarketPanel`).
pub fn aggregate_day(raw_bars: &[MinuteBar]) -> Option<IntradayAggDaily> {
    let first = raw_bars.first()?;
    let bar_mins = first.bar_mins;
    let min_bars = match bar_mins {
        1 => MIN_BARS_1M,
        5 => MIN_BARS_5M,
        _ => return None,
    };
    let bars = normalize_bars(raw_bars, bar_mins);
    let n = bars.len();
    if n < min_bars {
        return None;
    }
    let total_vol: f64 = bars.iter().map(|b| b.volume).sum();
    let total_amt: f64 = bars.iter().map(|b| b.amount).sum();
    if total_vol <= 0.0 || total_amt <= 0.0 || !total_vol.is_finite() || !total_amt.is_finite() {
        return None;
    }
    let vwap_all = total_amt / total_vol;
    if vwap_all <= 0.0 || !vwap_all.is_finite() {
        return None;
    }

    // 1. Session-bucket returns & volume shares
    let (id_ret_first30m, id_vol_share_first30m) =
        window_return_and_share(&bars, 931, 1000, total_vol);
    let (id_ret_last30m, id_vol_share_last30m) =
        window_return_and_share(&bars, 1431, 1500, total_vol);

    // 2. Minute returns isolating overnight & midday jumps + path efficiency denominator
    let mut rets = Vec::with_capacity(n);
    let mut closes = Vec::with_capacity(n);
    let mut vols = Vec::with_capacity(n);
    let mut lag_rets = Vec::with_capacity(n.saturating_sub(1));
    let mut lag_vols = Vec::with_capacity(n.saturating_sub(1));
    let mut amihud_samples = Vec::with_capacity(n);
    let mut path_len = 0.0;
    let mut up_vol = 0.0;
    let mut down_r2 = 0.0;
    let mut total_r2 = 0.0;

    for (i, b) in bars.iter().enumerate() {
        let is_session_start = i == 0 || (!is_am(b.bar_time) && is_am(bars[i - 1].bar_time));
        let prev_price = if is_session_start {
            b.open
        } else {
            bars[i - 1].close
        };
        let r = b.close / prev_price - 1.0;
        rets.push(r);
        closes.push(b.close);
        vols.push(b.volume);

        if i == 0 {
            path_len += (b.close - b.open).abs();
        } else {
            path_len += (b.close - bars[i - 1].close).abs();
            if is_am(b.bar_time) == is_am(bars[i - 1].bar_time) {
                lag_rets.push(r);
                lag_vols.push(bars[i - 1].volume);
            }
        }
        let r2 = r * r;
        total_r2 += r2;
        if r < 0.0 {
            down_r2 += r2;
        } else if r > 0.0 {
            up_vol += b.volume;
        }
        if b.amount > 0.0 {
            let impact = r.abs() / (b.amount / AMIHUD_AMOUNT_SCALE);
            if impact.is_finite() {
                amihud_samples.push(impact);
            }
        }
    }

    // 3. Moments (population)
    let nf = n as f64;
    let mean_r = rets.iter().sum::<f64>() / nf;
    let mut m2 = 0.0;
    let mut m3 = 0.0;
    let mut m4 = 0.0;
    for &r in &rets {
        let d = r - mean_r;
        let d2 = d * d;
        m2 += d2;
        m3 += d2 * d;
        m4 += d2 * d2;
    }
    m2 /= nf;
    m3 /= nf;
    m4 /= nf;
    let std_r = m2.sqrt();
    let (id_vol, id_skew, id_kurt) = if std_r <= STD_EPS || !std_r.is_finite() {
        (None, None, None)
    } else {
        (
            finite_opt(std_r * nf.sqrt()),
            finite_opt(m3 / (std_r * std_r * std_r)),
            finite_opt(m4 / (m2 * m2) - 3.0),
        )
    };
    let id_down_vol_share = if total_r2 <= SS_EPS {
        None
    } else {
        finite_opt((down_r2 / total_r2).clamp(0.0, 1.0))
    };

    // 4. Intraday correlations
    let id_corr_close_vol = pearson_corr(&closes, &vols);
    let id_corr_ret_vol = pearson_corr(&rets, &vols);
    let id_corr_ret_vol_lag1 = pearson_corr(&lag_rets, &lag_vols);

    // 5. Smart money / heavy-volume VWAP structure
    let top_k = ((0.2 * nf).ceil() as usize).clamp(1, n);
    let mut vol_order: Vec<usize> = (0..n).collect();
    vol_order.sort_by(|&a, &b| bars[b].volume.total_cmp(&bars[a].volume).then(a.cmp(&b)));
    let mut top_vol = 0.0;
    let mut top_amt = 0.0;
    for &idx in &vol_order[..top_k] {
        top_vol += bars[idx].volume;
        top_amt += bars[idx].amount;
    }
    let id_smart_vwap_ratio = if top_vol > 0.0 {
        let ratio = (top_amt / top_vol) / vwap_all - 1.0;
        if ratio > -1.0 {
            finite_opt(ratio)
        } else {
            None
        }
    } else {
        None
    };

    let mut smart_candidates: Vec<(f64, usize)> = bars
        .iter()
        .enumerate()
        .filter(|(_, b)| b.volume > 0.0)
        .map(|(i, b)| (rets[i].abs() / b.volume.sqrt(), i))
        .collect();
    smart_candidates.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    let target_vol = 0.2 * total_vol;
    let mut acc_vol = 0.0;
    let mut acc_amt = 0.0;
    for (_, idx) in smart_candidates {
        if acc_vol >= target_vol {
            break;
        }
        let b = &bars[idx];
        let remaining = target_vol - acc_vol;
        if b.volume <= remaining {
            acc_vol += b.volume;
            acc_amt += b.amount;
        } else {
            let weight = remaining / b.volume;
            acc_vol += remaining;
            acc_amt += b.amount * weight;
            break;
        }
    }
    let id_smart_q_vwap_ratio = if acc_vol > 0.0 {
        let ratio = (acc_amt / acc_vol) / vwap_all - 1.0;
        if ratio > -1.0 {
            finite_opt(ratio)
        } else {
            None
        }
    } else {
        None
    };
    let id_up_vol_share = finite_opt((up_vol / total_vol).clamp(0.0, 1.0));

    // 6. Amihud illiquidity & path efficiency
    let id_amihud = median(&mut amihud_samples);
    let id_path_efficiency = if path_len <= DENOM_EPS {
        None
    } else {
        finite_opt(((bars[n - 1].close - bars[0].open).abs() / path_len).clamp(0.0, 1.0))
    };

    Some(IntradayAggDaily {
        security_id: first.security_id,
        trade_date: first.trade_date,
        source_bar_mins: bar_mins,
        valid_bars: n as i32,
        id_ret_first30m,
        id_ret_last30m,
        id_vol_share_first30m,
        id_vol_share_last30m,
        id_vol,
        id_skew,
        id_kurt,
        id_down_vol_share,
        id_corr_close_vol,
        id_corr_ret_vol,
        id_corr_ret_vol_lag1,
        id_smart_vwap_ratio,
        id_smart_q_vwap_ratio,
        id_up_vol_share,
        id_amihud,
        id_path_efficiency,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{SecurityId, TradeDate, parse_decimal_exact};

    fn dec(s: &str) -> Decimal {
        parse_decimal_exact(s).unwrap()
    }

    fn sec(s: &str) -> SecurityId {
        s.parse().unwrap()
    }

    fn date(y: i32, m: u8, d: u8) -> TradeDate {
        TradeDate::from_ymd(y, m, d).unwrap()
    }

    #[expect(clippy::too_many_arguments, reason = "Compact test bar constructor")]
    fn make_bar(
        id: SecurityId,
        d: TradeDate,
        bar_time: i32,
        bar_mins: i32,
        o: &str,
        h: &str,
        l: &str,
        c: &str,
        vol: i64,
        amt: &str,
    ) -> MinuteBar {
        MinuteBar {
            security_id: id,
            trade_date: d,
            bar_time,
            bar_mins,
            open: dec(o),
            high: dec(h),
            low: dec(l),
            close: dec(c),
            volume: vol,
            amount: dec(amt),
        }
    }

    fn make_full_1m_day(id: SecurityId, d: TradeDate, include_0930: bool) -> Vec<MinuteBar> {
        let mut bars = Vec::new();
        if include_0930 {
            bars.push(make_bar(
                id, d, 930, 1, "10.00", "10.00", "10.00", "10.00", 5_000, "50000",
            ));
        }
        let mut price = 10.00_f64;
        let mut idx = 0_i32;
        for session in [(9, 31, 11, 30), (13, 1, 15, 0)] {
            let mut h = session.0;
            let mut m = session.1;
            while (h, m) <= (session.2, session.3) {
                let step = match idx % 4 {
                    0 => 0.02,
                    1 => -0.01,
                    2 => 0.03,
                    _ => -0.015,
                };
                let o = price;
                let c = (price + step).max(1.0);
                let hi = o.max(c) + 0.01;
                let lo = (o.min(c) - 0.01).max(0.5);
                let vol = 1_000 + i64::from((idx % 10) * 500);
                let amt = vol as f64 * (o + c) * 0.5;
                bars.push(make_bar(
                    id,
                    d,
                    h * 100 + m,
                    1,
                    &format!("{o:.4}"),
                    &format!("{hi:.4}"),
                    &format!("{lo:.4}"),
                    &format!("{c:.4}"),
                    vol,
                    &format!("{amt:.4}"),
                ));
                price = c;
                idx += 1;
                m += 1;
                if m == 60 {
                    h += 1;
                    m = 0;
                }
            }
        }
        bars
    }

    #[test]
    fn aggregate_day_folds_0930_and_computes_all_16_finite_features() {
        let id = sec("600000.SH");
        let d = date(2024, 6, 3);
        let bars = make_full_1m_day(id, d, true);
        assert_eq!(bars.len(), 241);

        let agg = aggregate_day(&bars).expect("expected aggregate row");
        assert_eq!(agg.source_bar_mins, 1);
        assert_eq!(agg.valid_bars, 240);
        let first30 = agg.id_vol_share_first30m.unwrap();
        let last30 = agg.id_vol_share_last30m.unwrap();
        assert!(first30 > last30 && first30 <= 1.0);
        assert!(agg.id_vol.unwrap() > 0.0);
        assert!(agg.id_kurt.unwrap() >= -2.0);
        assert!(agg.id_skew.unwrap().is_finite());
        assert!((0.0..=1.0).contains(&agg.id_down_vol_share.unwrap()));
        assert!((0.0..=1.0).contains(&agg.id_up_vol_share.unwrap()));
        assert!((-1.0..=1.0).contains(&agg.id_corr_close_vol.unwrap()));
        assert!((-1.0..=1.0).contains(&agg.id_corr_ret_vol.unwrap()));
        assert!((-1.0..=1.0).contains(&agg.id_corr_ret_vol_lag1.unwrap()));
        assert!(agg.id_smart_vwap_ratio.unwrap() > -1.0);
        assert!(agg.id_smart_q_vwap_ratio.unwrap() > -1.0);
        assert!(agg.id_amihud.unwrap() > 0.0);
        assert!((0.0..=1.0).contains(&agg.id_path_efficiency.unwrap()));
        assert!(agg.id_ret_first30m.unwrap().is_finite());
        assert!(agg.id_ret_last30m.unwrap().is_finite());

        // Without 09:30, first 30m volume share must be strictly smaller.
        let without_930 = aggregate_day(&bars[1..]).expect("240 bars without 09:30");
        assert!(without_930.id_vol_share_first30m.unwrap() < first30);
    }

    fn hhmm_plus_mins(start_hh: i32, start_mm: i32, add_mins: i32) -> i32 {
        let total = start_hh * 60 + start_mm + add_mins;
        (total / 60) * 100 + (total % 60)
    }

    #[test]
    fn aggregate_day_one_line_limit_up_returns_nan_for_id_vol_and_undefined_stats() {
        let id = sec("000001.SZ");
        let d = date(2024, 6, 4);
        let bars: Vec<_> = (0..30)
            .map(|i| {
                make_bar(
                    id,
                    d,
                    hhmm_plus_mins(9, 31, i),
                    1,
                    "11.00",
                    "11.00",
                    "11.00",
                    "11.00",
                    1_000,
                    "11000",
                )
            })
            .collect();
        let agg = aggregate_day(&bars).expect("one-line day still meets min_bars=30");
        assert_eq!(agg.valid_bars, 30);
        assert!(agg.id_vol.is_none());
        assert!(agg.id_skew.is_none());
        assert!(agg.id_kurt.is_none());
        assert!(agg.id_down_vol_share.is_none());
        assert!(agg.id_corr_close_vol.is_none());
        assert!(agg.id_corr_ret_vol.is_none());
        assert!(agg.id_corr_ret_vol_lag1.is_none());
        assert!(agg.id_path_efficiency.is_none());
        assert!((agg.id_up_vol_share.unwrap() - 0.0).abs() < 1e-12);
        assert!((agg.id_amihud.unwrap() - 0.0).abs() < 1e-12);
        assert!((agg.id_smart_vwap_ratio.unwrap() - 0.0).abs() < 1e-12);
        assert!((agg.id_smart_q_vwap_ratio.unwrap() - 0.0).abs() < 1e-12);
    }

    #[test]
    fn aggregate_day_respects_min_bars_for_1m_and_5m_and_isolates_midday_jump() {
        let id = sec("600000.SH");
        let d = date(2024, 6, 5);
        let short_1m: Vec<_> = (0..29)
            .map(|i| {
                make_bar(
                    id,
                    d,
                    hhmm_plus_mins(9, 31, i),
                    1,
                    "10",
                    "10.1",
                    "9.9",
                    "10",
                    100,
                    "1000",
                )
            })
            .collect();
        assert!(aggregate_day(&short_1m).is_none());

        let short_5m: Vec<_> = (0..11)
            .map(|i| {
                make_bar(
                    id,
                    d,
                    hhmm_plus_mins(9, 35, i * 5),
                    5,
                    "10",
                    "10.1",
                    "9.9",
                    "10",
                    100,
                    "1000",
                )
            })
            .collect();
        assert!(aggregate_day(&short_5m).is_none());

        // Unsupported bar_mins => None.
        let bad_15m: Vec<_> = (0..20)
            .map(|i| {
                make_bar(
                    id,
                    d,
                    hhmm_plus_mins(9, 35, i),
                    15,
                    "10",
                    "10.1",
                    "9.9",
                    "10",
                    100,
                    "1000",
                )
            })
            .collect();
        assert!(aggregate_day(&bad_15m).is_none());

        // 12 bars of 5m spanning morning and afternoon with a huge midday jump.
        let mut bars_5m = Vec::new();
        for i in 0..6 {
            bars_5m.push(make_bar(
                id,
                d,
                hhmm_plus_mins(9, 35, i * 5),
                5,
                "10.00",
                "10.01",
                "10.00",
                "10.00",
                1_000,
                "10000",
            ));
        }
        for i in 0..6 {
            bars_5m.push(make_bar(
                id,
                d,
                hhmm_plus_mins(13, 5, i * 5),
                5,
                "12.00",
                "12.01",
                "12.00",
                "12.00",
                1_000,
                "12000",
            ));
        }
        let agg = aggregate_day(&bars_5m).expect("12 5m bars accepted");
        assert_eq!(agg.source_bar_mins, 5);
        assert_eq!(agg.valid_bars, 12);
        assert!(agg.id_vol.is_none());
        assert!((agg.id_path_efficiency.unwrap() - 1.0).abs() < 1e-12);
    }

    #[test]
    fn aggregate_day_smart_q_vwap_ratio_and_lag1_exclude_midday_pair() {
        let id = sec("600000.SH");
        let d = date(2024, 6, 6);
        let mut bars = vec![make_bar(
            id, d, 935, 5, "10.00", "20.00", "10.00", "20.00", 400, "8000",
        )];
        for i in 1..12 {
            bars.push(make_bar(
                id,
                d,
                hhmm_plus_mins(9, 35, i * 5),
                5,
                "10.00",
                "10.00",
                "10.00",
                "10.00",
                100,
                "1000",
            ));
        }
        let agg = aggregate_day(&bars).unwrap();
        let vwap_all = (8000.0 + 11000.0) / 1500.0;
        let expected = 20.0 / vwap_all - 1.0;
        assert!((agg.id_smart_q_vwap_ratio.unwrap() - expected).abs() < 1e-12);

        // Verify correlation with lag1 excludes cross-lunch pair:
        // AM bars have flat r=0 and huge vol at 11:30; PM bars have small vol and nonzero r at 13:05.
        let mut lunch_bars = Vec::new();
        for i in 0..5 {
            lunch_bars.push(make_bar(
                id,
                d,
                1105 + i * 5,
                5,
                "10.00",
                "10.00",
                "10.00",
                "10.00",
                1_000,
                "10000",
            ));
        }
        lunch_bars.push(make_bar(
            id, d, 1130, 5, "10.00", "10.00", "10.00", "10.00", 999_000, "9990000",
        ));
        for i in 0..6 {
            let o = "10.00";
            let c = if i == 0 { "10.50" } else { "10.00" };
            let amt = if i == 0 { "10500" } else { "10000" };
            lunch_bars.push(make_bar(
                id,
                d,
                1305 + i * 5,
                5,
                o,
                c,
                "10.00",
                c,
                1_000,
                amt,
            ));
        }
        // Only the excluded cross-lunch pair had varying lagged volume (999_000); all same-session
        // lagged volumes are constant 1_000 => variance 0 => id_corr_ret_vol_lag1 MUST be None.
        let lunch_agg = aggregate_day(&lunch_bars).unwrap();
        assert!(lunch_agg.id_corr_ret_vol_lag1.is_none());
    }

    #[test]
    fn aggregate_day_rejects_zero_volume_or_turnover() {
        let id = sec("600000.SH");
        let d = date(2024, 6, 7);
        let zero_vol: Vec<_> = (0..35)
            .map(|i| {
                make_bar(
                    id,
                    d,
                    hhmm_plus_mins(9, 31, i),
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    0,
                    "0",
                )
            })
            .collect();
        assert!(aggregate_day(&zero_vol).is_none());
    }
}
