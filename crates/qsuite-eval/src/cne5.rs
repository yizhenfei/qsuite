//! Signal diagnostics. Observation membership is fixed before examining future returns.
#![expect(
    clippy::float_arithmetic,
    reason = "standardized signal and return statistics"
)]
use crate::{
    EvalConfig, EvalContext, EvalError,
    metrics::{self, RankCorrelation},
    research::Head,
    sim::period_return,
};
use qsuite_core::{
    RiskStatus, TradeDate, TradeStatus, TradingCalendar,
    cne5::{Cne5ExposureRow, Cne5ReturnKind, SPEC_VERSION},
};
use qsuite_factor::BuiltinField::AdjClose;
use qsuite_factor_types::cne5::{Cne5Day, Cne5Extra, Cne5Metrics, Cne5SignalSummary};
use qsuite_risk_cne5::signal;
use qsuite_store::{DataStore, Manifest};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::atomic::{AtomicBool, Ordering},
};

/// Check the paired risk tables without requiring coverage of any dates
/// outside an individual PIT or rolling window.
pub fn check_signal_inputs(m: &Manifest) -> Result<(), String> {
    if !m.cne5_available() {
        return Err("CNE5 预计算表 cne5_exposure 或 cne5_factor_return 不可用，请运行 qdata build --only cne5".into());
    }
    if m.tables.cne5_input_source.as_ref() != Some(&m.cne5_input_source())
        || m.tables.cne5_input_digests.is_empty()
    {
        return Err("CNE5 信号输入已变化，请运行 qdata build --only cne5".into());
    }
    Ok(())
}

/// Calendar dates, not the available digests, define the required observations.
/// The curve date is the execution date. The observation precedes an open entry.
pub fn spec_hash(
    m: &Manifest,
    calendar: &TradingCalendar,
    start: TradeDate,
    end: TradeDate,
    kind: Cne5ReturnKind,
) -> Result<String, String> {
    if start > end {
        return Err("invalid CNE5 window".into());
    }
    check_signal_inputs(m)?;
    let open = kind == Cne5ReturnKind::O2o;
    // The calendar anchor can precede all stock observations.
    let first = if open {
        calendar
            .prev_trade_date(start)
            .filter(|date| {
                *date != qsuite_core::CALENDAR_START_DATE
                    || m.tables.cne5_digests.contains_key(date)
            })
            .unwrap_or(start)
    } else {
        start
    };
    let window = m.cne5_sessions(calendar, first, end)?;
    if window.len() < 2 + usize::from(open) {
        return Err("CNE5 可见交易日不足".into());
    }
    for date in window {
        if !m.tables.cne5_input_digests.contains_key(date) {
            return Err(format!(
                "CNE5 缺少 {date} 的行情输入摘要，请运行 qdata build --only cne5"
            ));
        }
    }
    let mut hash = Sha256::new();
    hash.update(format!("cne5_spec_v1:{SPEC_VERSION}:{kind}:{start}:{end}:"));
    // A frozen model can depend on pre-roll or PIT events before its first
    // execution day. No event or label beyond the unlocked end is included.
    for (date, digest) in m.tables.cne5_input_digests.range(..=end) {
        hash.update(date.days_since_epoch().to_le_bytes());
        hash.update(&digest[0]);
        hash.update(&digest[1]);
    }
    // The final day is a settlement day, and for open-to-open the
    // penultimate day is the last entry, never another observation.
    for date in &window[..window.len() - 1 - usize::from(open)] {
        let digest = &m.tables.cne5_digests[date];
        hash.update(date.days_since_epoch().to_le_bytes());
        hash.update(&digest[0]);
        hash.update(&digest[if kind == Cne5ReturnKind::C2c { 1 } else { 2 }]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[derive(Default)]
struct Series {
    days: Vec<Cne5Day>,
    coverage: Vec<f64>,
    r2: Vec<f64>,
    r2_style: Vec<f64>,
    exposure: [Vec<f64>; 10],
    industries: BTreeMap<u32, Vec<f64>>,
    raw: [Vec<f64>; 3],
    pure: [Vec<f64>; 3],
    fm: Vec<f64>,
    ridge_days: usize,
    head: Head,
    head_styles: [Vec<f64>; 10],
}

fn mean(x: &[f64]) -> Option<f64> {
    (!x.is_empty()).then(|| x.iter().sum::<f64>() / x.len() as f64)
}

impl Series {
    fn finish(self, config: &EvalConfig) -> (Cne5SignalSummary, Vec<Cne5Day>) {
        let ann = config.periods_per_year.unwrap_or(metrics::ANN);
        let exp = self
            .exposure
            .map(|s| metrics::ic_summary_with_ann(s, 1, ann));
        let mut top_industries: Vec<_> = self
            .industries
            .into_iter()
            .filter_map(|(code, s)| Some((code, mean(&s)?)))
            .collect();
        top_industries.sort_by(|a, b| b.1.abs().total_cmp(&a.1.abs()));
        top_industries.truncate(3);
        let [r1, r5, r10] = self.raw;
        let [p1, p5, p10] = self.pure;
        let [r1, r5, r10, p1, p5, p10] = [(r1, 1), (r5, 5), (r10, 10), (p1, 1), (p5, 5), (p10, 10)]
            .map(|(s, h)| metrics::ic_summary_with_ann(s, h, ann));
        let nw = signal::nw_tstat(&self.fm, config.ic_horizon.max(4));
        let fm = metrics::ic_summary_with_ann(self.fm, 1, ann);
        let (annual, ir, _) = self.head.finish(5, ann);
        let summary = Cne5SignalSummary {
            valid_days: self.days.len(),
            avg_coverage: mean(&self.coverage).unwrap_or_default(),
            r2_total_mean: mean(&self.r2),
            r2_style_mean: mean(&self.r2_style),
            exp_mean: exp.each_ref().map(|s| s.mean),
            exp_tstat: exp.each_ref().map(|s| s.t_stat),
            raw_rank_ic_1d: r1.mean,
            pure_rank_ic_1d: p1.mean,
            pure_rank_ic_ann_ir_1d: p1.annualized_ir,
            raw_rank_ic_5d: r5.mean,
            pure_rank_ic_5d: p5.mean,
            pure_rank_ic_ann_ir_5d: p5.annualized_ir,
            raw_rank_ic_10d: r10.mean,
            pure_rank_ic_10d: p10.mean,
            pure_rank_ic_ann_ir_10d: p10.annualized_ir,
            ic_retention_5d: r5
                .mean
                .filter(|x| x.abs() >= 1e-6)
                .zip(p5.mean)
                .map(|(r, p)| p / r),
            fm_ann_return: fm.mean.map(|m| m * ann),
            fm_ir: fm.annualized_ir,
            fm_nw_tstat: nw,
            pure_top5_ann_excess_5d: annual,
            pure_top5_ir_5d: ir,
            extra: Cne5Extra {
                top_industries,
                exp_std: exp.each_ref().map(|s| s.std),
                head_exposures: self.head_styles.map(|v| mean(&v)),
                raw_rank_ic_ann_ir: [r1.annualized_ir, r5.annualized_ir, r10.annualized_ir],
                ridge_days: self.ridge_days,
            },
        };
        (summary, self.days)
    }

    fn day(&mut self, panel: &Panel, t: usize, raw: &[f64], sample: &Sample, fit: signal::Fit) {
        let ctx = panel.ctx;
        let indices = &sample.indices;
        let alpha = fit.residual;
        let varying = alpha.iter().any(|v| v.abs() > 1e-12);
        self.r2.push(fit.r2_total);
        self.r2_style.push(fit.r2_style);
        let fm = if panel.screening {
            None
        } else {
            self.ridge_days += usize::from(fit.ridge);
            for (series, x) in self.exposure.iter_mut().zip(fit.gamma) {
                series.push(x);
            }
            for (sector, x) in fit.industry {
                if sector != 0 {
                    self.industries.entry(sector).or_default().push(x);
                }
            }
            let fm = signal::fm_return(&alpha, &sample.weights, &sample.specific);
            self.fm.extend(fm);
            fm
        };
        let mut day = Cne5Day {
            date: ctx.eval_dates[t],
            styles: fit.gamma.map(|x| x as f32),
            r2_total: fit.r2_total as f32,
            raw_ic_1d: None,
            pure_ic_1d: None,
            fm_ret: fm.map(|x| x as f32),
        };
        let mut rank = RankCorrelation::default();
        for (j, h) in [1, 5, 10].into_iter().enumerate() {
            if (panel.screening && h != 5) || !t.is_multiple_of(h) || t + h >= ctx.eval_dates.len()
            {
                continue;
            }
            let mut x = Vec::new();
            let mut a = Vec::new();
            let mut ret = Vec::new();
            let mut valid = Vec::new();
            for (k, &i) in indices.iter().enumerate() {
                if let Some(r) = panel.outcome(t, h, i) {
                    x.push(raw[k]);
                    a.push(alpha[k]);
                    ret.push(r);
                    valid.push(k);
                }
            }
            if ret.len() < 2 {
                continue;
            }
            let r = rank.correlation_strict(&x, &ret);
            let p = if varying {
                rank.correlation_strict(&a, &ret)
            } else {
                None
            };
            self.raw[j].extend(r);
            self.pure[j].extend(p);
            if j == 0 {
                day.raw_ic_1d = r.map(|v| v as f32);
                day.pure_ic_1d = p.map(|v| v as f32);
            }
            if !panel.screening && h == 5 && varying {
                let mut returns = vec![0.; ctx.security_count()];
                for (&k, &v) in valid.iter().zip(&ret) {
                    returns[indices[k]] = v;
                }
                valid.sort_unstable_by(|&a, &b| {
                    alpha[b]
                        .total_cmp(&alpha[a])
                        .then(indices[a].cmp(&indices[b]))
                });
                valid.truncate(valid.len().div_ceil(20));
                let selected: Vec<_> = valid.iter().map(|&k| indices[k]).collect();
                self.head
                    .rebalance(&selected, &returns, mean(&ret).unwrap(), true, 0.);
                for (col, series) in self.head_styles.iter_mut().enumerate() {
                    series.push(
                        valid.iter().map(|&k| sample.styles[k][col]).sum::<f64>()
                            / valid.len() as f64,
                    );
                }
            }
        }
        if !panel.screening {
            self.days.push(day);
        }
    }
}

#[derive(Default)]
struct Sample {
    indices: Vec<usize>,
    styles: Vec<[f64; 10]>,
    weights: Vec<f64>,
    specific: Vec<Option<f64>>,
}

struct Panel<'a> {
    ctx: &'a EvalContext<'a>,
    kind: Cne5ReturnKind,
    offset: usize,
    screening: bool,
    columns: HashMap<qsuite_core::SecurityId, usize>,
}
impl Panel<'_> {
    fn analyze_day(
        &self,
        t: usize,
        rows: &[Cne5ExposureRow],
        signals: &[&[f64]],
        series: &mut [Series],
    ) {
        let row = self.offset + t;
        let risk = self.ctx.panel.risk_status.row(row);
        let trade = self.ctx.panel.trade_status.row(row);
        let mask = self.ctx.sample_mask().row(row);
        let base_count = mask.iter().filter(|&&member| member).count();
        let eligible: Vec<_> = rows
            .iter()
            .filter_map(|r| {
                let &i = self.columns.get(&r.security_id)?;
                (mask[i]
                    && trade[i] == Some(TradeStatus::Trading)
                    && risk[i] == Some(RiskStatus::Normal))
                .then_some((i, r))
            })
            .collect();
        // Missing signals change both industry pooling and the projection.
        // Group by the complete ordered sample, never by its size alone.
        let mut groups = HashMap::<Vec<usize>, Vec<usize>>::new();
        let start = t * self.ctx.security_count();
        for (j, signal) in signals.iter().enumerate() {
            let keep: Vec<_> = eligible
                .iter()
                .enumerate()
                .filter_map(|(k, &(i, _))| signal[start + i].is_finite().then_some(k))
                .collect();
            if !self.screening && base_count > 0 {
                series[j]
                    .coverage
                    .push(keep.len() as f64 / base_count as f64);
            }
            groups.entry(keep).or_default().push(j);
        }
        for (keep, members) in groups {
            let mut sample = Sample::default();
            let mut industries = Vec::with_capacity(keep.len());
            for k in keep {
                let (i, r) = eligible[k];
                sample.indices.push(i);
                sample.styles.push(r.styles.map(f64::from));
                industries.push(r.sector_code);
                if !self.screening {
                    sample.weights.push(r.est_weight);
                    sample.specific.push(match self.kind {
                        Cne5ReturnKind::C2c => r.specific_ret_c2c,
                        Cne5ReturnKind::O2o => r.specific_ret_o2o,
                    });
                }
            }
            let Some(projection) = signal::Projection::new(&sample.styles, &industries) else {
                continue;
            };
            for j in members {
                let raw: Vec<_> = sample
                    .indices
                    .iter()
                    .map(|&i| signals[j][start + i])
                    .collect();
                if let Some(fit) = projection.fit(&raw) {
                    series[j].day(self, t, &raw, &sample, fit);
                }
            }
        }
    }

    fn outcome(&self, t: usize, h: usize, i: usize) -> Option<f64> {
        match self.kind {
            Cne5ReturnKind::O2o => {
                let flags = self.ctx.limits[t][i];
                if flags.delisted() || flags.suspended() || flags.up() {
                    return None;
                }
                period_return(self.ctx.prices[t][i], self.ctx.prices[t + h][i])
            }
            Cne5ReturnKind::C2c => {
                let closes = self.ctx.panel.loaded.numeric.get(&AdjClose)?;
                let start = self.offset + t;
                period_return(closes.row(start)[i], closes.row(start + h)[i])
            }
        }
    }
}

/// The signal matrix starts at the first observation (NOT the decay prefix).
/// Both return kinds have exactly n_execution_dates - 1 eligible entry days.
pub fn analyze(
    store: &DataStore,
    ctx: &EvalContext<'_>,
    config: &EvalConfig,
    kind: Cne5ReturnKind,
    signals: &[f64],
    stop: &AtomicBool,
) -> Result<(Cne5SignalSummary, Vec<Cne5Day>), EvalError> {
    let mut series = analyze_batch(store, ctx, config, kind, &[signals], false, stop)?;
    Ok(series.remove(0).finish(config))
}

/// Evaluate a window of raw signals sharing an execution grid. The annual
/// exposure partition is loaded once per batch, with no daily curves retained.
pub fn screen(
    store: &DataStore,
    ctx: &EvalContext<'_>,
    config: &EvalConfig,
    kind: Cne5ReturnKind,
    signals: &[&[f64]],
    stop: &AtomicBool,
) -> Result<Vec<Cne5Metrics>, EvalError> {
    Ok(
        analyze_batch(store, ctx, config, kind, signals, true, stop)?
            .into_iter()
            .map(|s| Cne5Metrics::from(&s.finish(config).0))
            .collect(),
    )
}

fn analyze_batch(
    store: &DataStore,
    ctx: &EvalContext<'_>,
    config: &EvalConfig,
    kind: Cne5ReturnKind,
    signals: &[&[f64]],
    screening: bool,
    stop: &AtomicBool,
) -> Result<Vec<Series>, EvalError> {
    let width = ctx.security_count();
    let n = ctx.eval_dates.len().saturating_sub(1);
    if n == 0
        || width == 0
        || signals.is_empty()
        || signals.iter().any(|s| s.len() != n * width)
        || config.universe == crate::UniverseSpec::AllEtf
    {
        return Err(EvalError::InvalidConfig(
            "invalid CNE5 stock signal matrix".into(),
        ));
    }
    let offset = ctx.panel.eval_start_idx + ctx.first + usize::from(kind == Cne5ReturnKind::C2c);
    let panel = Panel {
        ctx,
        kind,
        offset,
        screening,
        columns: ctx
            .securities()
            .iter()
            .enumerate()
            .map(|(i, s)| (s.security_id, i))
            .collect(),
    };
    let mut active_year = None;
    let mut rows = Vec::new();
    let mut series: Vec<_> = signals.iter().map(|_| Series::default()).collect();
    for t in 0..n {
        if stop.load(Ordering::Acquire) {
            return Err(EvalError::DataError("CNE5 cancelled".into()));
        }
        let date = ctx.dates[offset + t];
        if active_year != Some(date.year()) {
            drop(rows);
            rows = store.read_cne5_exposure_year(date.year())?;
            rows.retain(|r| {
                r.trade_date >= ctx.dates[offset]
                    && r.trade_date <= ctx.dates[offset + n - 1]
                    && panel.columns.contains_key(&r.security_id)
            });
            rows.sort_unstable_by_key(|r| (r.trade_date, r.security_id));
            active_year = Some(date.year());
        }
        let from = rows.partition_point(|r| r.trade_date < date);
        let to = rows.partition_point(|r| r.trade_date <= date);
        panel.analyze_day(t, &rows[from..to], signals, &mut series);
    }
    Ok(series)
}

impl EvalContext<'_> {
    pub fn cne5_config_hash(
        &self,
        config: &EvalConfig,
        params: &BTreeMap<String, serde_json::Value>,
    ) -> String {
        let summary = crate::summary_config(
            self,
            config,
            &self.eval_dates,
            self.obs_dates.len(),
            self.max_warmup_days,
        );
        crate::fingerprint(
            &summary,
            params,
            self.manifest_id.as_str(),
            Some((config.custom_head, config.periods_per_year)),
        )
    }
}
