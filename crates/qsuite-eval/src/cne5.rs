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
use qsuite_factor_types::cne5::{Cne5Day, Cne5Extra, Cne5SignalSummary};
use qsuite_risk_cne5::signal;
use qsuite_store::{DataStore, Manifest};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    sync::atomic::{AtomicBool, Ordering},
};

/// Calendar dates, not the available digests, define the required observations.
/// The curve date is the execution date. The observation precedes an open entry.
pub fn spec_hash(
    m: &Manifest,
    calendar: &TradingCalendar,
    start: TradeDate,
    end: TradeDate,
    kind: Cne5ReturnKind,
) -> Result<String, String> {
    if start > end || !m.cne5_available() {
        return Err("CNE5 预计算表 cne5_exposure 或 cne5_factor_return 不可用，请运行 qdata build --only cne5".into());
    }
    if m.tables.cne5_input_source.as_ref() != Some(&m.cne5_input_source())
        || m.tables.cne5_input_digests.is_empty()
    {
        return Err("CNE5 信号输入已变化，请运行 qdata build --only cne5".into());
    }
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

    fn day(&mut self, panel: &Panel, t: usize, values: &[f64], rows: &[Cne5ExposureRow]) {
        let ctx = panel.ctx;
        let row = panel.offset + t;
        let risk = ctx.panel.risk_status.row(row);
        let trade = ctx.panel.trade_status.row(row);
        let mask = ctx.sample_mask().row(row);
        let eligible = |i: usize| {
            mask[i] && trade[i] == Some(TradeStatus::Trading) && risk[i] == Some(RiskStatus::Normal)
        };
        let base_count = mask.iter().filter(|&&member| member).count();
        let mut indices = Vec::new();
        let mut raw = Vec::new();
        let mut styles = Vec::new();
        let mut industries = Vec::new();
        let mut weights = Vec::new();
        let mut specific = Vec::new();
        for r in rows {
            let Some(&i) = panel.columns.get(&r.security_id) else {
                continue;
            };
            if !eligible(i) || !values[i].is_finite() {
                continue;
            }
            indices.push(i);
            raw.push(values[i]);
            styles.push(r.styles.map(f64::from));
            industries.push(r.sector_code);
            weights.push(r.est_weight);
            specific.push(match panel.kind {
                Cne5ReturnKind::C2c => r.specific_ret_c2c,
                Cne5ReturnKind::O2o => r.specific_ret_o2o,
            });
        }
        if base_count > 0 {
            self.coverage.push(raw.len() as f64 / base_count as f64);
        }
        let Some(fit) = signal::fit(&raw, &styles, &industries) else {
            return;
        };
        let alpha = fit.residual;
        let varying = alpha.iter().any(|v| v.abs() > 1e-12);
        self.ridge_days += usize::from(fit.ridge);
        for (series, x) in self.exposure.iter_mut().zip(fit.gamma) {
            series.push(x);
        }
        for (sector, x) in fit.industry {
            if sector != 0 {
                self.industries.entry(sector).or_default().push(x);
            }
        }
        self.r2.push(fit.r2_total);
        self.r2_style.push(fit.r2_style);
        let fm = signal::fm_return(&alpha, &weights, &specific);
        self.fm.extend(fm);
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
            if !t.is_multiple_of(h) || t + h >= ctx.eval_dates.len() {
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
            if h == 5 && varying {
                let mut returns = vec![0.; values.len()];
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
                        valid.iter().map(|&k| styles[k][col]).sum::<f64>() / valid.len() as f64,
                    );
                }
            }
        }
        self.days.push(day);
    }
}

struct Panel<'a> {
    ctx: &'a EvalContext<'a>,
    kind: Cne5ReturnKind,
    offset: usize,
    columns: HashMap<qsuite_core::SecurityId, usize>,
}
impl Panel<'_> {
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
    let width = ctx.security_count();
    let n = ctx.eval_dates.len().saturating_sub(1);
    if n == 0
        || width == 0
        || signals.len() != n * width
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
        columns: ctx
            .securities()
            .iter()
            .enumerate()
            .map(|(i, s)| (s.security_id, i))
            .collect(),
    };
    let mut active_year = None;
    let mut rows = Vec::new();
    let mut series = Series::default();
    for (t, values) in signals.chunks_exact(width).enumerate() {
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
        series.day(&panel, t, values, &rows[from..to]);
    }
    Ok(series.finish(config))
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
