#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::*;
use qsuite_core::TradeDate;
use qsuite_eval::{NeutralizeMode, UniverseSpec};
use qsuite_factor::evaluate_on_panel;
type Result<T> = std::result::Result<T, ProtoError>;
fn date(value: &str) -> TradeDate {
    value.parse().expect("valid anchor date")
}
pub const CURATION_FP: FingerprintConfig = FingerprintConfig {
    sample_days: 64,
    coarse_margin: 0.0,
    low_coverage_fallback: 0.20,
};
fn calendar(data: &mut DataEngine) -> Result<Vec<TradeDate>> {
    let mut cfg = EvalConfig::new(date("1990-01-01"));
    cfg.universe = UniverseSpec::AllStock;
    let mut req = cfg.data_request(0, FieldSet::new())?;
    req.sim_context = None;
    Ok(data.prepare(&req)?.eval_dates.clone())
}

fn anchor(
    dates: &[TradeDate],
    etf: bool,
    start: Option<TradeDate>,
    end: Option<TradeDate>,
) -> Result<(EvalConfig, TradeDate, TradeDate)> {
    let first = dates[0];
    let latest = *dates.last().unwrap();
    let lo = first.max(date(if etf { "2018-01-02" } else { "2016-01-04" }));
    let hi = latest.min(date("2020-12-31"));
    let (lo, hi) = if dates.iter().filter(|&&d| d >= lo && d <= hi).count() >= 10 {
        (lo, hi)
    } else {
        (first, latest)
    };
    let start = start.unwrap_or(lo);
    let end = end.unwrap_or(hi);
    if start > end {
        return Err(ProtoError::Config("reversed anchor dates".into()));
    }
    let mut cfg = EvalConfig::new(start.max(dates[1]));
    cfg.end = Some(end);
    cfg.universe = if etf {
        UniverseSpec::AllEtf
    } else {
        UniverseSpec::AllStock
    };
    cfg.neutralize = Some(if etf {
        NeutralizeMode::None
    } else {
        NeutralizeMode::Sector
    });
    if dates.len() < 60 {
        cfg.min_list_days = 0;
    }

    Ok((cfg, start, end))
}
fn anchor_view(
    data: &mut DataEngine,
    cfg: &mut EvalConfig,
    warmup: usize,
    fields: FieldSet,
) -> Result<Arc<DataView>> {
    if cfg.neutralize == Some(NeutralizeMode::Sector) {
        match data.prepare_shared(&cfg.data_request(warmup, fields.clone())?) {
            Ok(view)
                if view
                    .obs_groups
                    .iter()
                    .flatten()
                    .any(|&g| g != qsuite_factor::MISSING_GROUP) =>
            {
                return Ok(view);
            }
            Err(e) if !e.to_string().contains("security_industry") => return Err(e.into()),
            _ => cfg.neutralize = Some(NeutralizeMode::None),
        }
    }
    Ok(data.prepare_shared(&cfg.data_request(warmup, fields)?)?)
}
fn compile(raw: &str) -> Result<CheckedFactor> {
    Ok(check_factor(&FactorSpec::parse_toml(raw)?)?)
}

impl KernelSession<'_> {
    pub(super) fn prepare_curation(
        &mut self,
        r: PrepareCurationRequest,
    ) -> Result<PrepareCurationOutput> {
        let dates = calendar(self.data)?;
        if dates.len() < 3 {
            return Err(ProtoError::Config(
                "curation requires three trading days".into(),
            ));
        }
        let (mut stock_cfg, stock_start, stock_end) =
            anchor(&dates, false, r.stock_anchor_start, r.stock_anchor_end)?;
        let (etf_cfg, etf_start, etf_end) =
            anchor(&dates, true, r.etf_anchor_start, r.etf_anchor_end)?;
        let view = anchor_view(self.data, &mut stock_cfg, 0, FieldSet::new())?;
        let ctx = EvalContext(&view);
        Ok(PrepareCurationOutput {
            stock_fp_hash: ctx.fingerprint_config_hash(&stock_cfg, &CURATION_FP),
            stock_panel_scope: ctx.panel_cache_scope(&stock_cfg),
            stock_cfg,
            stock_start,
            stock_end,
            etf_cfg,
            etf_start,
            etf_end,
        })
    }

    pub(super) fn curate_inspect(
        &mut self,
        r: CurateInspectBatch,
        stop: &AtomicBool,
    ) -> Result<CurateInspectOutput> {
        let CurateInspectBatch {
            mut eval,
            fp,
            warmup_days,
            items,
        } = r;
        let jobs = items
            .into_iter()
            .map(|item| Ok((compile(&item.expr_toml)?, item)))
            .collect::<Result<Vec<_>>>()?;
        let fields = FieldSet::from_batch(jobs.iter().map(|(checked, _)| checked));
        let view = anchor_view(self.data, &mut eval, warmup_days, fields)?;
        let meta = meta(&view, &eval, &fp);
        let resolved_eval = eval.clone();
        let (results, _) =
            self.pool
                .evaluate_cancellable(jobs, stop, move |(checked, item), stop| -> Result<_> {
                    use CurateHealthVerdict::*;
                    check_stop(stop)?;
                    let ctx = EvalContext(&view);
                    let signal = evaluate_on_panel(&checked, ctx.panel_view(), ctx.mask())?.values;
                    check_stop(stop)?;
                    let health =
                        ctx.inspect_signal_health(&signal, checked.warmup_days, &eval, None)?;
                    let verdict = if item.forced {
                        Keep
                    } else if health.coverage_ratio < 0.20
                        || health.valid_days < (ctx.obs_dates.len() / 2).clamp(1, 120)
                    {
                        LowCoverage
                    } else if health.max_tie_ratio > 0.85 {
                        DegenerateTies
                    } else if health.rank_autocorr_1d.is_some_and(|r| r < -0.25) {
                        UntradableFlicker
                    } else if !item.shortcut
                        && health.max_abs_rank_ic < 0.010
                        && health.max_abs_rank_ic_t_stat < 1.65
                    {
                        EmpiricalDeadwood
                    } else {
                        Keep
                    };

                    let fingerprint = if verdict == Keep {
                        Some(
                            ctx.dedup_panel_and_fingerprint(
                                &signal,
                                checked.warmup_days,
                                &eval,
                                &fp,
                            )?
                            .1,
                        )
                    } else {
                        None
                    };
                    Ok((
                        CurateInspectResult {
                            factor_id: item.factor_id,
                            verdict,
                            coverage_ratio: health.coverage_ratio,
                            max_tie_ratio: health.max_tie_ratio,
                            rank_autocorr_1d: health.rank_autocorr_1d,
                            anchor_max_abs_ic: health.max_abs_rank_ic,
                            fingerprint: None,
                        },
                        fingerprint,
                    ))
                });
        check_stop(stop)?;
        let mut blobs = Vec::new();
        let mut items = Vec::with_capacity(results.len());
        for result in results {
            let (mut item, fp) = result?;
            item.fingerprint = fp
                .map(|fp| WireFingerprint::attach(fp, &mut blobs))
                .transpose()?;
            items.push(item);
        }
        Ok(CurateInspectOutput {
            meta,
            resolved_eval,
            items,
            blobs,
        })
    }

    pub(super) fn prepare_seed_eval(
        &mut self,
        r: PrepareSeedEvalRequest,
    ) -> Result<PrepareSeedEvalOutput> {
        let dates = calendar(self.data)?;
        if dates.len() < 3 {
            return Err(ProtoError::Config(
                "seeding requires three trading days".into(),
            ));
        }
        let latest = *dates.last().unwrap();
        let resolved_end = r.segment_end.unwrap_or(latest).min(latest);
        let mut eval = EvalConfig::new(dates[1].max(r.segment_start));
        eval.end = Some(resolved_end);
        eval.universe = r.universe;
        eval.benchmark = Some(r.benchmark);
        eval.min_list_days = r
            .min_list_days
            .try_into()
            .map_err(|_| ProtoError::Config("invalid min_list_days".into()))?;
        eval.neutralize = Some(r.neutralize);
        eval.exec_price = r.exec_price;
        let view = self
            .data
            .prepare_shared(&eval.data_request(0, FieldSet::new())?)?;
        let ctx = EvalContext(&view);
        Ok(PrepareSeedEvalOutput {
            eval_config_hash: ctx.base_eval_config_hash(&eval),
            fp_config_hash: ctx.fingerprint_config_hash(&eval, &FingerprintConfig::default()),
            panel_scope: ctx.panel_cache_scope(&eval),
            eval,
            resolved_end,
        })
    }

    pub(super) fn eval_seeds(
        &mut self,
        r: EvalSeedBatch,
        stop: &AtomicBool,
    ) -> Result<EvalSeedOutput> {
        let EvalSeedBatch {
            eval,
            warmup_days,
            shared_exprs,
            min_rank_ic_mean,
            min_fitness,
            min_ir,
            max_two_sided_turnover,
            min_positive_year_ratio,
            auto_flip_sign,
            items,
        } = r;
        let gates = SeedScoreGates {
            min_ic: min_rank_ic_mean,
            min_fitness,
            min_ir,
            max_two_sided_turnover,
            min_positive_year_ratio,
        };
        let shared = shared_exprs
            .iter()
            .map(|s| compile(s))
            .collect::<Result<Vec<_>>>()?;
        let jobs = items
            .into_iter()
            .map(|item| Ok((compile(&item.expr_toml)?, item)))
            .collect::<Result<Vec<_>>>()?;
        let fields = FieldSet::from_batch(shared.iter().chain(jobs.iter().map(|(c, _)| c)));
        let view = self
            .data
            .prepare_shared(&eval.data_request(warmup_days, fields)?)?;
        let panel_scope = EvalContext(&view).panel_cache_scope(&eval);
        let batch = EvalBatch::new(self.pool, view, eval, shared.len().max(jobs.len()))
            .with_shared_expressions(&shared);
        let (results, _) =
            self.pool
                .evaluate_cancellable(jobs, stop, move |(checked, item), stop| -> Result<_> {
                    check_stop(stop)?;
                    let mut out = EvalSeedResult {
                        factor_id: item.factor_id,
                        signal_passed: false,
                        winner: None,
                    };
                    let mut expr_toml = item.expr_toml;
                    let mut report = None;
                    if !item.flip_only {
                        report = batch
                            .evaluate_screened(&checked.spec, None, |ic, _| {
                                ic.mean.is_some_and(|m| m.abs() >= min_rank_ic_mean)
                            })?
                            .report;
                    }
                    let flipped = item.flip_only
                        || seed_should_flip(
                            report.as_ref().and_then(|r| r.rank_ic.mean),
                            auto_flip_sign,
                            min_rank_ic_mean,
                        );
                    if flipped {
                        check_stop(stop)?;
                        expr_toml = negate_factor_toml(&expr_toml)?;
                        report = batch
                            .evaluate_screened(&compile(&expr_toml)?.spec, None, |ic, _| {
                                ic.mean.is_some_and(|m| m >= min_rank_ic_mean)
                            })?
                            .report;
                    }
                    if let Some(report) = report {
                        let (passed, score) = seed_score(
                            SeedScoreMetrics {
                                mean: report.rank_ic.mean,
                                fitness: report.portfolio.fitness,
                                ir: report.portfolio.ir,
                                two_sided_turnover: report.portfolio.two_sided_turnover,
                                positive_year_ratio: seed_positive_year_ratio(
                                    &report.yearly_breakdown,
                                ),
                            },
                            gates,
                        );
                        out.signal_passed = passed;
                        out.winner = score.map(|(fitness, ir)| EvalSeedWinner {
                            flipped,
                            expr_toml,
                            fitness,
                            ir,
                            report,
                        });
                    }
                    Ok(out)
                });
        check_stop(stop)?;
        Ok(EvalSeedOutput {
            panel_scope,
            items: results.into_iter().collect::<Result<_>>()?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct SeedScoreMetrics {
    pub mean: Option<f64>,
    pub fitness: Option<f64>,
    pub ir: Option<f64>,
    pub two_sided_turnover: Option<f64>,
    pub positive_year_ratio: Option<f64>,
}

#[derive(Clone, Copy)]
pub struct SeedScoreGates {
    pub min_ic: f64,
    pub min_fitness: f64,
    pub min_ir: Option<f64>,
    pub max_two_sided_turnover: Option<f64>,
    pub min_positive_year_ratio: Option<f64>,
}

pub fn seed_positive_year_ratio(yearly: &[qsuite_eval::YearlyMetrics]) -> Option<f64> {
    if yearly.is_empty() || yearly.iter().any(|y| !y.excess_pnl.is_finite()) {
        return None;
    }
    Some(yearly.iter().filter(|y| y.excess_pnl > 0.0).count() as f64 / yearly.len() as f64)
}

pub fn seed_should_flip(mean: Option<f64>, auto: bool, min_ic: f64) -> bool {
    auto && mean.is_some_and(|m| m <= -min_ic)
}
pub fn seed_score(metrics: SeedScoreMetrics, gates: SeedScoreGates) -> (bool, Option<(f64, f64)>) {
    let passed = metrics.mean.is_some_and(|m| m >= gates.min_ic);
    let score = metrics.fitness.zip(metrics.ir).filter(|&(f, i)| {
        passed
            && f >= gates.min_fitness
            && gates.min_ir.map_or(i > 0.0, |min| i >= min)
            && gates.max_two_sided_turnover.is_none_or(|max| {
                metrics
                    .two_sided_turnover
                    .is_some_and(|t| t.is_finite() && t <= max)
            })
            && gates
                .min_positive_year_ratio
                .is_none_or(|min| metrics.positive_year_ratio.is_some_and(|r| r >= min))
    });
    (passed, score)
}
