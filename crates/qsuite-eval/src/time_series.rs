#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::collections::BTreeMap;

use qsuite_core::{CryptoInstrumentId, CryptoProductKind, DAY_MS, MarketDomain};
use qsuite_data_engine::{CryptoDataRequest, CryptoDataView, load_crypto_view};
use qsuite_factor::{
    CheckedFactor, FactorSpec, FieldSet, check_factor_for_market, evaluate_on_panel_from,
};
use qsuite_factor_types::eval::ExecPriceMode;
pub use qsuite_factor_types::eval::{
    TimeSeriesDailyRow, TimeSeriesEvalConfig, TimeSeriesEvalMetrics, TimeSeriesEvalReport,
    TimeSeriesFingerprint, TimeSeriesPositionMode, TimeSeriesSubperiodMetric,
};
use qsuite_store::CryptoDataStore;
use sha2::{Digest, Sha256};

use crate::EvalError;

const SECONDS_PER_DAY_MS: f64 = 86_400_000.0;
const DAYS_PER_YEAR: f64 = 365.0;
const MAD_SCALE: f64 = 1.4826;
const ZERO_STD_EPS: f64 = 1e-12;

pub fn time_series_eval_config_hash(
    expr_hash: &str,
    instruments: &[String],
    cfg: &TimeSeriesEvalConfig,
    data_cutoff_time_ms: i64,
) -> Result<String, EvalError> {
    let canonical_ids: Vec<String> = instruments
        .iter()
        .map(|s| {
            s.trim()
                .parse::<CryptoInstrumentId>()
                .map(|id| id.to_string())
                .map_err(|e| {
                    EvalError::InvalidConfig(format!("invalid crypto instrument {s:?}: {e}"))
                })
        })
        .collect::<Result<_, _>>()?;
    let bytes = serde_json::to_vec(&(
        expr_hash,
        cfg.interval.as_str(),
        cfg.start_time_ms,
        cfg.end_time_ms,
        data_cutoff_time_ms,
        cfg.position_mode,
        cfg.exec_price,
        cfg.fee_bps.to_bits(),
        cfg.resolved_norm_window(),
        cfg.z_max.to_bits(),
        &cfg.param_overrides,
        canonical_ids,
    ))
    .map_err(|e| EvalError::DataError(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn ts_config_hash(
    view: &CryptoDataView,
    cfg: &TimeSeriesEvalConfig,
    expr_hash: &str,
) -> Result<String, EvalError> {
    let instruments: Vec<String> = view
        .instrument_ids
        .iter()
        .map(ToString::to_string)
        .collect();
    time_series_eval_config_hash(expr_hash, &instruments, cfg, view.data_cutoff_time_ms)
}

fn median_sorted(values: &mut [f64]) -> f64 {
    let n = values.len();
    debug_assert!(n > 0);
    values.sort_unstable_by(f64::total_cmp);
    if n.is_multiple_of(2) {
        0.5 * (values[n / 2 - 1] + values[n / 2])
    } else {
        values[n / 2]
    }
}

/// Maps raw factor observations `alpha[t]` causally to bounded target positions `w_target[t]`
/// using only information up to and including index `t - 1` (`Delay = 1 Bar`).
pub fn map_signals_to_positions(
    raw: &[f64],
    cols: usize,
    eval_start: usize,
    norm_window: usize,
    z_max: f64,
    mode: TimeSeriesPositionMode,
) -> Vec<f64> {
    let rows = raw.len() / cols.max(1);
    let mut positions = vec![0.0; rows * cols];
    let min_valid = (norm_window / 4).max(30).min(norm_window).max(2);
    let mut window_vals = Vec::with_capacity(norm_window);
    let mut devs = Vec::with_capacity(norm_window);

    for col in 0..cols {
        for t in eval_start..rows {
            if t == 0 {
                positions[t * cols + col] = 0.0;
                continue;
            }
            let obs_idx = t - 1;
            let obs = raw[obs_idx * cols + col];
            if !obs.is_finite() {
                // Late-start / missing observation stays flat at 0.0 and remains in full denominator.
                positions[t * cols + col] = 0.0;
                continue;
            }
            let win_start = (obs_idx + 1).saturating_sub(norm_window);
            window_vals.clear();
            for s in win_start..=obs_idx {
                let v = raw[s * cols + col];
                if v.is_finite() {
                    window_vals.push(v);
                }
            }
            if window_vals.len() < min_valid {
                positions[t * cols + col] = 0.0;
                continue;
            }
            let med = median_sorted(&mut window_vals);
            devs.clear();
            devs.extend(window_vals.iter().map(|&v| (v - med).abs()));
            let mad = median_sorted(&mut devs);
            let radius = 3.0 * MAD_SCALE * mad;
            let (lo, hi) = (med - radius, med + radius);
            let n = window_vals.len() as f64;
            let mean = window_vals.iter().map(|&v| v.clamp(lo, hi)).sum::<f64>() / n;
            let var = window_vals
                .iter()
                .map(|&v| {
                    let c = v.clamp(lo, hi) - mean;
                    c * c
                })
                .sum::<f64>()
                / (n - 1.0);
            let std = var.sqrt();
            let z = if std <= ZERO_STD_EPS {
                0.0
            } else {
                (obs.clamp(lo, hi) - mean) / std
            };
            let w = match mode {
                TimeSeriesPositionMode::LongShort => (z / z_max).clamp(-1.0, 1.0),
                TimeSeriesPositionMode::LongOnly => (z / z_max).clamp(0.0, 1.0),
            };
            positions[t * cols + col] = w;
        }
    }
    positions
}

fn mean_and_sample_std(xs: &[f64]) -> (f64, Option<f64>) {
    if xs.is_empty() {
        return (0.0, None);
    }
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    if xs.len() < 2 {
        return (mean, None);
    }
    let var = xs.iter().map(|&x| (x - mean) * (x - mean)).sum::<f64>() / (n - 1.0);
    let std = var.sqrt();
    (mean, (std > ZERO_STD_EPS && std.is_finite()).then_some(std))
}

fn sharpe_of(xs: &[f64], ann_bars: f64) -> Option<f64> {
    let (mean, std) = mean_and_sample_std(xs);
    std.map(|s| mean / s * ann_bars.sqrt())
}

fn max_dd_and_duration_days(returns: &[f64], bar_days: f64) -> (f64, f64) {
    let mut eq = 1.0;
    let mut peak = 1.0;
    let mut max_dd = 0.0_f64;
    let mut cur_bars = 0_usize;
    let mut longest_bars = 0_usize;
    for &r in returns {
        eq = (eq * (1.0 + r)).max(0.0);
        if eq >= peak {
            peak = eq;
            cur_bars = 0;
        } else {
            cur_bars += 1;
            longest_bars = longest_bars.max(cur_bars);
            if peak > 0.0 {
                max_dd = max_dd.max((peak - eq) / peak);
            }
        }
    }
    (max_dd, longest_bars as f64 * bar_days)
}

fn autocorr_lag1(xs: &[f64]) -> Option<f64> {
    if xs.len() < 4 {
        return None;
    }
    let (mean, std) = mean_and_sample_std(xs);
    let s = std?;
    let n = (xs.len() - 1) as f64;
    let cov = xs
        .windows(2)
        .map(|w| (w[0] - mean) * (w[1] - mean))
        .sum::<f64>()
        / n;
    let rho = cov / (s * s);
    rho.is_finite().then_some(rho.clamp(-1.0, 1.0))
}

fn pearson_corr(a: &[f64], b: &[f64]) -> f64 {
    let n = a.len().min(b.len());
    if n < 2 {
        return 0.0;
    }
    let ma = a[..n].iter().sum::<f64>() / n as f64;
    let mb = b[..n].iter().sum::<f64>() / n as f64;
    let mut num = 0.0;
    let mut da = 0.0;
    let mut db = 0.0;
    for i in 0..n {
        let xa = a[i] - ma;
        let xb = b[i] - mb;
        num += xa * xb;
        da += xa * xa;
        db += xb * xb;
    }
    let denom = (da * db).sqrt();
    if denom <= ZERO_STD_EPS || !denom.is_finite() {
        0.0
    } else {
        (num / denom).clamp(-1.0, 1.0)
    }
}

/// Evaluates a crypto factor expression end-to-end from a `CryptoDataStore`.
pub fn evaluate_time_series_factor(
    store: &CryptoDataStore,
    spec: &FactorSpec,
    instrument_ids: &[CryptoInstrumentId],
    config: &TimeSeriesEvalConfig,
) -> Result<TimeSeriesEvalReport, EvalError> {
    config.validate()?;
    let effective = spec
        .with_param_overrides(&config.param_overrides)
        .map_err(|e| EvalError::InvalidConfig(e.to_string()))?;
    let checked = check_factor_for_market(&effective, MarketDomain::Crypto)?;
    let norm_w = config.resolved_norm_window();
    let mut fields = FieldSet::from_checked(&checked);
    fields.insert(qsuite_factor::BuiltinField::AdjClose);
    let view = load_crypto_view(
        store,
        &CryptoDataRequest {
            interval: config.interval,
            instrument_ids: instrument_ids.to_vec(),
            start_time_ms: config.start_time_ms,
            end_time_ms: config.end_time_ms,
            warmup_bars: checked.warmup_days.saturating_add(norm_w),
            fields,
        },
    )?;
    evaluate_time_series_on_view(&checked, &view, config)
}

/// Evaluates a checked crypto factor against an already loaded `CryptoDataView`.
pub fn evaluate_time_series_on_view(
    checked: &CheckedFactor,
    view: &CryptoDataView,
    config: &TimeSeriesEvalConfig,
) -> Result<TimeSeriesEvalReport, EvalError> {
    config.validate()?;
    if view.interval != config.interval {
        return Err(EvalError::InvalidConfig(format!(
            "view interval {} != config interval {}",
            view.interval, config.interval
        )));
    }
    let sig_start = view
        .eval_start_idx
        .saturating_sub(config.resolved_norm_window() + 1);
    let output = evaluate_on_panel_from(checked, &view.panel, &view.mask, sig_start)?;
    let cols = view.instrument_ids.len();
    let rows = view.panel.rows();
    // Reconstruct full-length raw array preserving warmup bars prior to eval_start_idx.
    let raw_full = if sig_start == 0 && output.values.len() == rows * cols {
        output.values
    } else {
        let mut padded = vec![f64::NAN; rows * cols];
        let offset = sig_start * cols;
        if offset + output.values.len() <= padded.len() {
            padded[offset..offset + output.values.len()].copy_from_slice(&output.values);
        }
        padded
    };
    let positions = map_signals_to_positions(
        &raw_full,
        cols,
        view.eval_start_idx,
        config.resolved_norm_window(),
        config.z_max,
        config.position_mode,
    );
    let valid_mask: Vec<bool> = raw_full[view.eval_start_idx * cols..]
        .iter()
        .map(|v| v.is_finite())
        .collect();
    evaluate_time_series_positions(
        view,
        &positions,
        Some(&valid_mask),
        &checked.expr_hash,
        config,
    )
}

/// Simulates equal-weight 1x compounding net returns for explicit positions `[T * N]` (or `[eval_len * N]`).
/// Used directly by both factor evaluation and Stage 3 GRU/LGBM out-of-sample position evaluation.
pub fn evaluate_time_series_positions(
    view: &CryptoDataView,
    positions_in: &[f64],
    valid_mask: Option<&[bool]>,
    expr_hash: &str,
    config: &TimeSeriesEvalConfig,
) -> Result<TimeSeriesEvalReport, EvalError> {
    config.validate()?;
    let rows = view.panel.rows();
    let cols = view.instrument_ids.len();
    if cols == 0 || view.eval_start_idx + 2 > rows {
        return Err(EvalError::DataError(
            "time-series evaluation requires at least 2 bars and 1 instrument".into(),
        ));
    }
    let eval_start = view.eval_start_idx;
    let eval_rows = rows - eval_start;
    let expected_full = rows * cols;
    let expected_eval = eval_rows * cols;
    let padded_pos: Vec<f64>;
    let pos_full: &[f64] = if positions_in.len() == expected_full {
        positions_in
    } else if positions_in.len() == expected_eval {
        let mut buf = vec![0.0; expected_full];
        buf[eval_start * cols..].copy_from_slice(positions_in);
        padded_pos = buf;
        &padded_pos
    } else {
        return Err(EvalError::DataError(format!(
            "positions length {} incompatible with panel ({expected_full} full or {expected_eval} eval)",
            positions_in.len()
        )));
    };

    let step = view.interval.millis();
    let bar_days = step as f64 / SECONDS_PER_DAY_MS;
    let ann_bars = DAYS_PER_YEAR / bar_days;
    let fee_rate = config.fee_bps / 10_000.0;
    let prices = match config.exec_price {
        ExecPriceMode::Open => &view.exec_open,
        ExecPriceMode::Vwap => &view.exec_vwap,
    };

    let sim_steps = eval_rows - 1;
    let mut prev_w = vec![0.0; cols];
    let mut funding_cursors = vec![0_usize; cols];

    let mut net_rets = Vec::with_capacity(sim_steps);
    let mut gross_rets = Vec::with_capacity(sim_steps);
    let mut fee_drags = Vec::with_capacity(sim_steps);
    let mut funding_drags = Vec::with_capacity(sim_steps);
    let mut turnovers = Vec::with_capacity(sim_steps);
    let mut long_rets = Vec::with_capacity(sim_steps);
    let mut short_rets = Vec::with_capacity(sim_steps);
    let mut abs_exposures = Vec::with_capacity(sim_steps);
    let mut port_positions = Vec::with_capacity(sim_steps);
    let mut bench_rets = Vec::with_capacity(sim_steps);
    let mut step_times_ms = Vec::with_capacity(sim_steps);

    let mut eq = 1.0_f64;
    let mut bench_eq = 1.0_f64;
    let mut bankrupted = false;
    let mut bankruptcy_time_ms = None;

    // Daily UTC aggregation bucket.
    struct DayAcc {
        pos_sum: f64,
        bars: usize,
        net_eq: f64,
        gross_eq: f64,
        fee_sum: f64,
        fund_sum: f64,
        turn_sum: f64,
        end_eq: f64,
        end_bench_eq: f64,
    }
    let mut daily_map: BTreeMap<i64, DayAcc> = BTreeMap::new();

    for offset in 0..sim_steps {
        let t = eval_start + offset;
        let t_open = view.panel.bar_times[t].as_millis();
        let t_next = view.panel.bar_times[t + 1].as_millis();
        step_times_ms.push(t_open);

        if bankrupted {
            net_rets.push(0.0);
            gross_rets.push(0.0);
            fee_drags.push(0.0);
            funding_drags.push(0.0);
            turnovers.push(0.0);
            long_rets.push(0.0);
            short_rets.push(0.0);
            abs_exposures.push(0.0);
            port_positions.push(0.0);
            let mut b_ret_sum = 0.0;
            for c in 0..cols {
                let p0 = prices[t * cols + c];
                let p1 = prices[(t + 1) * cols + c];
                if p0.is_finite() && p1.is_finite() && p0 > 0.0 {
                    b_ret_sum += p1 / p0 - 1.0;
                }
            }
            let b_ret = b_ret_sum / cols as f64;
            bench_rets.push(b_ret);
            bench_eq = (bench_eq * (1.0 + b_ret)).max(0.0);
            let day = t_open.div_euclid(DAY_MS) * DAY_MS;
            let acc = daily_map.entry(day).or_insert(DayAcc {
                pos_sum: 0.0,
                bars: 0,
                net_eq: 1.0,
                gross_eq: 1.0,
                fee_sum: 0.0,
                fund_sum: 0.0,
                turn_sum: 0.0,
                end_eq: 0.0,
                end_bench_eq: bench_eq,
            });
            acc.bars += 1;
            acc.end_eq = 0.0;
            acc.end_bench_eq = bench_eq;
            continue;
        }

        let mut step_net = 0.0;
        let mut step_gross = 0.0;
        let mut step_fee = 0.0;
        let mut step_fund = 0.0;
        let mut step_turn = 0.0;
        let mut step_long = 0.0;
        let mut step_short = 0.0;
        let mut step_abs_w = 0.0;
        let mut step_w = 0.0;
        let mut step_bench = 0.0;
        let inv_n = 1.0 / cols as f64;

        for (c, inst) in view.instrument_ids.iter().enumerate() {
            let k = t * cols + c;
            let k_next = (t + 1) * cols + c;
            let target_raw = pos_full[k];
            let clamped = if target_raw.is_finite() {
                match config.position_mode {
                    TimeSeriesPositionMode::LongShort => target_raw.clamp(-1.0, 1.0),
                    TimeSeriesPositionMode::LongOnly => target_raw.clamp(0.0, 1.0),
                }
            } else {
                0.0
            };
            let w = if view.halted[k] { prev_w[c] } else { clamped };
            let turn = (w - prev_w[c]).abs();
            let fee = fee_rate * turn;

            let p0 = prices[k];
            let p1 = prices[k_next];
            let r_asset = if p0.is_finite() && p1.is_finite() && p0 > 0.0 {
                p1 / p0 - 1.0
            } else {
                0.0
            };

            let mut fund = 0.0;
            if inst.product_kind() == CryptoProductKind::UsdtPerp && p0.is_finite() && p0 > 0.0 {
                let events = &view.funding_by_asset[c];
                let cursor = &mut funding_cursors[c];
                while *cursor < events.len() && events[*cursor].funding_time_ms <= t_open {
                    *cursor += 1;
                }
                while *cursor < events.len() && events[*cursor].funding_time_ms <= t_next {
                    let ev = events[*cursor];
                    let mark = ev.mark_price.unwrap_or(view.mark_close[k]);
                    if mark.is_finite() && mark > 0.0 {
                        fund += w * ev.funding_rate * (mark / p0);
                    }
                    *cursor += 1;
                }
            }

            let leg_gross = w * r_asset - fund;
            let leg_net = leg_gross - fee;
            step_gross += leg_gross * inv_n;
            step_net += leg_net * inv_n;
            step_fee += fee * inv_n;
            step_fund += fund * inv_n;
            step_turn += turn * inv_n;
            if w > 0.0 {
                step_long += leg_net * inv_n;
            } else if w < 0.0 {
                step_short += leg_net * inv_n;
            }
            step_abs_w += w.abs() * inv_n;
            step_w += w * inv_n;
            step_bench += r_asset * inv_n;
            prev_w[c] = w;
        }

        eq = (eq * (1.0 + step_net)).max(0.0);
        bench_eq = (bench_eq * (1.0 + step_bench)).max(0.0);
        if eq <= 0.0 {
            bankrupted = true;
            bankruptcy_time_ms = Some(t_next);
        }

        net_rets.push(step_net);
        gross_rets.push(step_gross);
        fee_drags.push(step_fee);
        funding_drags.push(step_fund);
        turnovers.push(step_turn);
        long_rets.push(step_long);
        short_rets.push(step_short);
        abs_exposures.push(step_abs_w);
        port_positions.push(step_w);
        bench_rets.push(step_bench);

        let day = t_open.div_euclid(DAY_MS) * DAY_MS;
        let acc = daily_map.entry(day).or_insert(DayAcc {
            pos_sum: 0.0,
            bars: 0,
            net_eq: 1.0,
            gross_eq: 1.0,
            fee_sum: 0.0,
            fund_sum: 0.0,
            turn_sum: 0.0,
            end_eq: eq,
            end_bench_eq: bench_eq,
        });
        acc.pos_sum += step_w;
        acc.bars += 1;
        acc.net_eq *= 1.0 + step_net;
        acc.gross_eq *= 1.0 + step_gross;
        acc.fee_sum += step_fee;
        acc.fund_sum += step_fund;
        acc.turn_sum += step_turn;
        acc.end_eq = eq;
        acc.end_bench_eq = bench_eq;
    }

    let total_net_return = eq - 1.0;
    let total_gross_return = gross_rets
        .iter()
        .fold(1.0, |e, &r| (e * (1.0 + r)).max(0.0))
        - 1.0;
    let total_fee_drag: f64 = fee_drags.iter().sum();
    let total_funding_drag: f64 = funding_drags.iter().sum();
    let total_turnover: f64 = turnovers.iter().sum();
    let total_net_sum: f64 = net_rets.iter().sum();
    let days = (sim_steps as f64 * bar_days).max(bar_days);
    let years = days / DAYS_PER_YEAR;
    let ann_net_return = if bankrupted || eq <= 0.0 {
        -1.0
    } else if years > 0.0 {
        eq.powf(1.0 / years) - 1.0
    } else {
        0.0
    };

    let (mean_net, _) = mean_and_sample_std(&net_rets);
    let net_sharpe = sharpe_of(&net_rets, ann_bars);
    let gross_sharpe = sharpe_of(&gross_rets, ann_bars);
    let downside_var = net_rets
        .iter()
        .map(|&r| {
            let d = r.min(0.0);
            d * d
        })
        .sum::<f64>()
        / net_rets.len() as f64;
    let downside_std = downside_var.sqrt();
    let net_sortino =
        (downside_std > ZERO_STD_EPS).then(|| mean_net / downside_std * ann_bars.sqrt());
    let (max_drawdown, max_dd_duration_days) = max_dd_and_duration_days(&net_rets, bar_days);
    let net_calmar = (max_drawdown > ZERO_STD_EPS).then_some(ann_net_return / max_drawdown);

    let gain_sum: f64 = net_rets.iter().filter(|&&r| r > 0.0).sum();
    let loss_sum: f64 = net_rets
        .iter()
        .filter(|&&r| r < 0.0)
        .map(|&r| r.abs())
        .sum();
    let profit_factor = if loss_sum > ZERO_STD_EPS {
        Some(gain_sum / loss_sum)
    } else if gain_sum > ZERO_STD_EPS {
        Some(f64::INFINITY)
    } else {
        None
    };

    let net_bps_per_turnover =
        (total_turnover > ZERO_STD_EPS).then_some(total_net_sum / total_turnover * 10_000.0);
    let daily_turnover = total_turnover / days;
    let long_net_sharpe = sharpe_of(&long_rets, ann_bars);
    let short_net_sharpe = sharpe_of(&short_rets, ann_bars);
    let long_net_return = long_rets.iter().fold(1.0, |e, &r| (e * (1.0 + r)).max(0.0)) - 1.0;
    let short_net_return = short_rets
        .iter()
        .fold(1.0, |e, &r| (e * (1.0 + r)).max(0.0))
        - 1.0;
    let benchmark_net_return = bench_eq - 1.0;
    let excess_vs_hodl = total_net_return - benchmark_net_return;
    let active_exposure_ratio = abs_exposures.iter().sum::<f64>() / sim_steps as f64;
    let signal_half_life_bars = autocorr_lag1(&port_positions).and_then(|rho| {
        if rho > 0.0 && rho < 1.0 {
            Some(-std::f64::consts::LN_2 / rho.ln())
        } else {
            None
        }
    });

    // Coverage diagnostics over full evaluation segment (never shrinking denominator!).
    let (valid_coverage_ratio, first_valid_time_ms) = if let Some(vm) = valid_mask {
        let mut valid_count = 0_usize;
        let mut first_ms = None;
        for t in 0..eval_rows {
            let row_any = (0..cols).any(|c| vm.get(t * cols + c).copied().unwrap_or(false));
            if row_any {
                valid_count += 1;
                if first_ms.is_none() {
                    first_ms = Some(view.panel.bar_times[eval_start + t].as_millis());
                }
            }
        }
        (valid_count as f64 / eval_rows as f64, first_ms)
    } else {
        let first_ms = (0..eval_rows)
            .find(|&t| (0..cols).any(|c| pos_full[(eval_start + t) * cols + c].is_finite()))
            .map(|t| view.panel.bar_times[eval_start + t].as_millis());
        (1.0, first_ms)
    };

    // Subperiod robustness breakdown: min(8, max(4, floor(days / 90))) clamped to sim_steps.
    let target_k = ((days / 90.0).floor() as usize)
        .clamp(4, 8)
        .min(sim_steps)
        .max(1);
    let mut subperiods = Vec::with_capacity(target_k);
    for idx in 0..target_k {
        let s = idx * sim_steps / target_k;
        let e = (idx + 1) * sim_steps / target_k;
        if e <= s {
            continue;
        }
        let slice = &net_rets[s..e];
        let sub_ret = slice.iter().fold(1.0, |acc, &r| (acc * (1.0 + r)).max(0.0)) - 1.0;
        let sub_sharpe = sharpe_of(slice, ann_bars);
        let (sub_dd, _) = max_dd_and_duration_days(slice, bar_days);
        subperiods.push(TimeSeriesSubperiodMetric {
            index: idx,
            start_time_ms: step_times_ms[s],
            end_time_ms: view.panel.bar_times[eval_start + e].as_millis(),
            bars: e - s,
            net_return: sub_ret,
            net_sharpe: sub_sharpe,
            max_drawdown: sub_dd,
        });
    }
    let positive_subperiod_ratio = if subperiods.is_empty() {
        0.0
    } else {
        subperiods.iter().filter(|p| p.net_return > 0.0).count() as f64 / subperiods.len() as f64
    };
    let worst_subperiod_sharpe = subperiods
        .iter()
        .filter_map(|p| p.net_sharpe)
        .min_by(f64::total_cmp);

    let daily_curve: Vec<TimeSeriesDailyRow> = daily_map
        .into_iter()
        .map(|(day_utc_ms, acc)| TimeSeriesDailyRow {
            day_utc_ms,
            avg_position: acc.pos_sum / acc.bars.max(1) as f64,
            net_return: acc.net_eq - 1.0,
            gross_return: acc.gross_eq - 1.0,
            fee_drag: acc.fee_sum,
            funding_drag: acc.fund_sum,
            turnover: acc.turn_sum,
            equity: acc.end_eq,
            benchmark_equity: acc.end_bench_eq,
        })
        .collect();

    Ok(TimeSeriesEvalReport {
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: ts_config_hash(view, config, expr_hash)?,
        interval: config.interval.as_str().to_owned(),
        instruments: view
            .instrument_ids
            .iter()
            .map(ToString::to_string)
            .collect(),
        position_mode: config.position_mode,
        exec_price: Some(config.exec_price),
        fee_bps: config.fee_bps,
        start_time_ms: view.panel.bar_times[eval_start].as_millis(),
        end_time_ms: view.panel.bar_times[rows - 1].as_millis() + step,
        data_cutoff_time_ms: view.data_cutoff_time_ms,
        metrics: TimeSeriesEvalMetrics {
            bars: sim_steps,
            days,
            total_net_return,
            total_gross_return,
            total_funding_drag,
            total_fee_drag,
            ann_net_return,
            net_sharpe,
            gross_sharpe,
            net_sortino,
            net_calmar,
            max_drawdown,
            max_dd_duration_days,
            profit_factor,
            net_bps_per_turnover,
            daily_turnover,
            long_net_sharpe,
            long_net_return,
            short_net_sharpe,
            short_net_return,
            benchmark_net_return,
            excess_vs_hodl,
            positive_subperiod_ratio,
            worst_subperiod_sharpe,
            active_exposure_ratio,
            valid_coverage_ratio,
            first_valid_time_ms,
            signal_half_life_bars,
            bankrupted,
            bankruptcy_time_ms,
        },
        subperiods,
        daily_curve,
    })
}

/// Builds a compact Gate 2 deduplication fingerprint from daily UTC position and net return buckets.
pub fn build_time_series_fingerprint(
    report: &TimeSeriesEvalReport,
    max_buckets: usize,
) -> TimeSeriesFingerprint {
    let cap = max_buckets.max(1);
    let src = &report.daily_curve;
    if src.is_empty() {
        return TimeSeriesFingerprint {
            start_time_ms: report.start_time_ms,
            end_time_ms: report.end_time_ms,
            bucket_count: 0,
            position_q16: Vec::new(),
            net_return_f32: Vec::new(),
        };
    }
    let buckets = src.len().min(cap);
    let mut position_q16 = Vec::with_capacity(buckets);
    let mut net_return_f32 = Vec::with_capacity(buckets);
    for b in 0..buckets {
        let s = b * src.len() / buckets;
        let e = (b + 1) * src.len() / buckets;
        let slice = &src[s..e];
        let avg_pos = slice.iter().map(|d| d.avg_position).sum::<f64>() / slice.len() as f64;
        let q = (avg_pos.clamp(-1.0, 1.0) * 32_767.0).round() as i16;
        let ret = slice.iter().fold(1.0, |eq, d| eq * (1.0 + d.net_return)) - 1.0;
        position_q16.push(q);
        net_return_f32.push(ret as f32);
    }
    TimeSeriesFingerprint {
        start_time_ms: report.start_time_ms,
        end_time_ms: report.end_time_ms,
        bucket_count: buckets,
        position_q16,
        net_return_f32,
    }
}

/// Returns `(abs_position_corr, pnl_corr)` between two aligned time-series fingerprints.
pub fn time_series_fingerprint_similarity(
    a: &TimeSeriesFingerprint,
    b: &TimeSeriesFingerprint,
) -> Result<(f64, f64), EvalError> {
    if a.bucket_count != b.bucket_count
        || a.start_time_ms != b.start_time_ms
        || a.end_time_ms != b.end_time_ms
    {
        return Err(EvalError::DataError(
            "time-series fingerprint alignment mismatch".into(),
        ));
    }
    let pa: Vec<f64> = a
        .position_q16
        .iter()
        .map(|&x| f64::from(x) / 32_767.0)
        .collect();
    let pb: Vec<f64> = b
        .position_q16
        .iter()
        .map(|&x| f64::from(x) / 32_767.0)
        .collect();
    let ra: Vec<f64> = a.net_return_f32.iter().map(|&x| f64::from(x)).collect();
    let rb: Vec<f64> = b.net_return_f32.iter().map(|&x| f64::from(x)).collect();
    Ok((pearson_corr(&pa, &pb).abs(), pearson_corr(&ra, &rb)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        BarInterval, BarTime, CryptoExchange, CryptoInstrumentId, CryptoProductKind, TradeStatus,
    };
    use qsuite_data_engine::CryptoFundingEvent;
    use qsuite_factor::{ColumnBuffer, LoadedColumns, MISSING_GROUP, MarketPanel, UniverseMask};

    fn make_view(
        prices: Vec<f64>,
        halted: Vec<bool>,
        funding: Vec<CryptoFundingEvent>,
        product: CryptoProductKind,
    ) -> CryptoDataView {
        let rows = prices.len();
        let start_ms = 1_735_689_600_000_i64; // 2025-01-01T00:00:00Z
        let h1 = BarInterval::H1.millis();
        let inst = CryptoInstrumentId::new("BTCUSDT", product, CryptoExchange::Binance).unwrap();
        let bar_times: Vec<_> = (0..rows)
            .map(|i| BarTime::from_millis(start_ms + i as i64 * h1))
            .collect();
        let mask_vec: Vec<_> = halted.iter().map(|h| !h).collect();
        let ts_vec: Vec<_> = halted
            .iter()
            .map(|h| {
                Some(if *h {
                    TradeStatus::Suspended
                } else {
                    TradeStatus::Trading
                })
            })
            .collect();
        let panel = MarketPanel {
            market: MarketDomain::Crypto,
            interval: BarInterval::H1,
            asset_ids: vec![inst.to_string()],
            latest_bar_time: *bar_times.last().unwrap(),
            bar_times,
            calendar_offset: 0,
            loaded: LoadedColumns::default(),
            eval_start_idx: 0,
            securities: vec![],
            adj_factor: ColumnBuffer::contiguous(vec![1.0; rows], 1),
            trade_status: ColumnBuffer::contiguous(ts_vec, 1),
            risk_status: ColumnBuffer::contiguous(vec![None; rows], 1),
            sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; rows], 1),
            industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; rows], 1),
            subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; rows], 1),
        };
        CryptoDataView {
            panel,
            mask: UniverseMask::new(rows, 1, mask_vec).unwrap(),
            instrument_ids: vec![inst],
            interval: BarInterval::H1,
            eval_start_idx: 0,
            data_cutoff_time_ms: start_ms + rows as i64 * h1,
            exec_open: prices.clone(),
            exec_vwap: prices.clone(),
            halted,
            mark_close: prices,
            funding_by_asset: vec![funding],
        }
    }

    #[test]
    fn exact_fees_funding_halted_freeze_and_bankruptcy_lock() {
        let start_ms = 1_735_689_600_000_i64;
        let h1 = BarInterval::H1.millis();
        // 5 bars -> 4 simulation steps.
        // Bar 0: +1.0, p=100->110 (+10%), fee=10bps*1.0=0.001, funding at +1h (0.01 * mark=110/100=0.011)
        // Bar 1 (halted): requested 0.0 -> frozen at +1.0, p=110->110 (0%), fee=0
        // Bar 2: -1.0, p=110->220 (+100%) -> gross = -1.0, fee > 0 -> equity hits 0.0 (bankrupted!)
        // Bar 3: +1.0, p=220->440 -> equity locked at 0.0!
        let prices = vec![100.0, 110.0, 110.0, 220.0, 440.0];
        let halted = vec![false, true, false, false, false];
        let funding = vec![CryptoFundingEvent {
            funding_time_ms: start_ms + h1,
            funding_rate: 0.01,
            mark_price: Some(110.0),
        }];
        let view = make_view(prices, halted, funding, CryptoProductKind::UsdtPerp);
        let mut cfg = TimeSeriesEvalConfig::new(BarInterval::H1, start_ms);
        cfg.fee_bps = 10.0;
        let pos = vec![1.0, 0.0, -1.0, 1.0, 0.0];
        let report = evaluate_time_series_positions(&view, &pos, None, "test", &cfg).unwrap();
        assert!(report.metrics.bankrupted);
        assert_eq!(report.metrics.total_net_return, -1.0);
        assert_eq!(report.metrics.bankruptcy_time_ms, Some(start_ms + 3 * h1));
        assert!((report.metrics.total_funding_drag - 0.011).abs() < 1e-12);
    }

    #[test]
    fn late_start_nan_keeps_full_denominator_and_tracks_coverage() {
        let start_ms = 1_735_689_600_000_i64;
        let rows = 100;
        let prices: Vec<f64> = (0..rows).map(|i| 100.0 + i as f64 * 0.5).collect();
        let halted = vec![false; rows];
        let view = make_view(prices, halted, vec![], CryptoProductKind::Spot);
        let mut cfg = TimeSeriesEvalConfig::new(BarInterval::H1, start_ms);
        cfg.position_mode = TimeSeriesPositionMode::LongOnly;
        cfg.fee_bps = 0.0;
        let pos: Vec<f64> = (0..rows).map(|i| if i < 50 { 0.0 } else { 1.0 }).collect();
        let valid: Vec<bool> = (0..rows).map(|i| i >= 50).collect();
        let report =
            evaluate_time_series_positions(&view, &pos, Some(&valid), "late_oi", &cfg).unwrap();
        assert!((report.metrics.valid_coverage_ratio - 0.5).abs() < 1e-12);
        assert_eq!(
            report.metrics.first_valid_time_ms,
            Some(start_ms + 50 * BarInterval::H1.millis())
        );
        // Full 99-bar denominator retained (never shrunk to 49 bars).
        assert_eq!(report.metrics.bars, rows - 1);
        assert!((report.metrics.active_exposure_ratio - (49.0 / 99.0)).abs() < 1e-12);
        assert_eq!(report.metrics.short_net_return, 0.0);
    }

    #[test]
    fn gate2_time_series_fingerprint_detects_identical_flipped_and_orthogonal() {
        let start_ms = 1_735_689_600_000_i64;
        let rows = 240; // 10 UTC days
        let prices: Vec<f64> = (0..rows)
            .map(|i| 100.0 * (1.0 + 0.002 * (i as f64 * 0.1).sin()))
            .collect();
        let view = make_view(
            prices,
            vec![false; rows],
            vec![],
            CryptoProductKind::UsdtPerp,
        );
        let cfg = TimeSeriesEvalConfig::new(BarInterval::H1, start_ms);
        let p_a: Vec<f64> = (0..rows).map(|i| (i as f64 * 0.05).sin()).collect();
        let p_neg: Vec<f64> = p_a.iter().map(|v| -v).collect();
        let p_orth: Vec<f64> = (0..rows).map(|i| (i as f64 * 0.05).cos()).collect();

        let fp_a = build_time_series_fingerprint(
            &evaluate_time_series_positions(&view, &p_a, None, "a", &cfg).unwrap(),
            2048,
        );
        let fp_neg = build_time_series_fingerprint(
            &evaluate_time_series_positions(&view, &p_neg, None, "neg", &cfg).unwrap(),
            2048,
        );
        let fp_orth = build_time_series_fingerprint(
            &evaluate_time_series_positions(&view, &p_orth, None, "orth", &cfg).unwrap(),
            2048,
        );

        let (pos_same, pnl_same) = time_series_fingerprint_similarity(&fp_a, &fp_a).unwrap();
        assert!((pos_same - 1.0).abs() < 1e-6);
        assert!((pnl_same - 1.0).abs() < 1e-6);

        let (pos_flip, _) = time_series_fingerprint_similarity(&fp_a, &fp_neg).unwrap();
        assert!((pos_flip - 1.0).abs() < 1e-4);

        let (pos_orth, _) = time_series_fingerprint_similarity(&fp_a, &fp_orth).unwrap();
        assert!(pos_orth < 0.3, "expected orthogonal < 0.3, got {pos_orth}");
    }

    #[test]
    fn evaluate_on_view_uses_warmup_bars_for_causal_zscore_on_first_eval_bar() {
        let start_ms = 1_735_689_600_000_i64;
        let h1 = BarInterval::H1.millis();
        let rows = 30;
        let eval_start_idx = 20;
        let prices: Vec<f64> = (0..rows)
            .map(|i| 100.0 + (i as f64) * 1.0 + if i == 19 { 20.0 } else { 0.0 })
            .collect();
        let mut view = make_view(
            prices.clone(),
            vec![false; rows],
            vec![],
            CryptoProductKind::UsdtPerp,
        );
        view.eval_start_idx = eval_start_idx;
        view.panel.eval_start_idx = eval_start_idx;
        view.panel.loaded.numeric.insert(
            qsuite_factor::BuiltinField::AdjClose,
            ColumnBuffer::contiguous(prices, 1),
        );
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let checked = check_factor_for_market(&spec, MarketDomain::Crypto).unwrap();
        let mut cfg =
            TimeSeriesEvalConfig::new(BarInterval::H1, start_ms + eval_start_idx as i64 * h1);
        cfg.norm_window_bars = Some(15);
        cfg.fee_bps = 0.0;
        let report = evaluate_time_series_on_view(&checked, &view, &cfg).unwrap();
        assert_eq!(report.metrics.bars, rows - eval_start_idx - 1);
        assert!(
            report.metrics.active_exposure_ratio > 0.1,
            "expected non-zero exposure from warmed-up first eval bar, got {}",
            report.metrics.active_exposure_ratio
        );
        assert!(
            report.daily_curve[0].avg_position.abs() > 0.05,
            "expected non-zero position on first eval bar, got {}",
            report.daily_curve[0].avg_position
        );
    }
}
