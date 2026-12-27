#![allow(clippy::float_arithmetic)]
use crate::{LlmError, QualityFailure, QualityGateConfig, QualityVerdict, WindowProbeConfig};
use qsuite_eval::FactorEvalReport;
use qsuite_factor::{ExprKind, FactorSpec, Op, ParamValue};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

#[derive(Debug, PartialEq, Eq)]
pub struct PrimaryWindowParam {
    pub name: String,
    pub default_value: i64,
}

pub fn find_primary_window_param(spec: &FactorSpec) -> Option<PrimaryWindowParam> {
    use Op::*;
    let mut windows = HashSet::new();
    let mut other = HashSet::new();
    let mut stack: Vec<_> = spec.steps.iter().map(|step| (&step.expr, false)).collect();
    while let Some((expr, window)) = stack.pop() {
        match &expr.kind {
            ExprKind::Ident(name) => {
                let uses = if window { &mut windows } else { &mut other };
                uses.insert(name);
            }
            ExprKind::Call { op, args } => {
                let index = match op {
                    TsSma => Some(1),
                    TsDelay | TsDelta | TsMean | TsStd | TsMax | TsMin | TsDecayLinear | TsWma
                    | TsSumacMax | TsSumacMin | TsRet | TsRank | TsArgMax | TsArgMin
                    | TsProduct | TsCorr | TsRegBetaIf => args.len().checked_sub(1),
                    _ => None,
                };
                stack.extend(
                    args.iter()
                        .enumerate()
                        .map(|(i, arg)| (arg, Some(i) == index)),
                );
            }
            _ => {}
        }
    }
    let mut candidates = spec
        .default_params
        .iter()
        .filter_map(|(name, value)| match value {
            ParamValue::Int(v) if windows.contains(name) && !other.contains(name) => {
                Some(PrimaryWindowParam {
                    name: name.clone(),
                    default_value: *v,
                })
            }
            _ => None,
        });
    let first = candidates.next()?;
    candidates.next().is_none().then_some(first)
}

pub fn replace_int_param_toml(
    raw_toml: &str,
    param_name: &str,
    new_value: i64,
) -> Result<String, LlmError> {
    #[derive(Deserialize)]
    struct Params {
        params: HashMap<String, toml::Spanned<toml::Value>>,
    }
    let parsed: Params = toml::from_str(raw_toml).map_err(|e| LlmError::Parse(e.to_string()))?;
    let param = parsed
        .params
        .get(param_name)
        .filter(|p| p.get_ref().is_integer())
        .ok_or_else(|| LlmError::Parse(format!("expected integer [params].{param_name}")))?;
    let mut updated = raw_toml.to_owned();
    updated.replace_range(param.span(), &new_value.to_string());
    Ok(updated)
}

pub fn should_trigger_window_probe(
    verdict: &QualityVerdict,
    report: &FactorEvalReport,
    quality_cfg: &QualityGateConfig,
    probe_cfg: &WindowProbeConfig,
) -> bool {
    probe_cfg.enabled
        && !verdict.passed
        && !verdict.failures.iter().any(|f| {
            matches!(
                f,
                QualityFailure::LowCoverage
                    | QualityFailure::InsufficientPeriods
                    | QualityFailure::HighExecutionFriction
            )
        })
        && report.rank_ic.mean.is_some_and(|ic| {
            let directional = if quality_cfg.auto_flip_sign {
                ic.abs()
            } else {
                ic
            };
            directional >= quality_cfg.min_rank_ic_mean * 0.5
        })
}

#[derive(Debug, Clone)]
pub struct ProbeSample {
    pub window: i64,
    pub raw_rank_ic_mean: f64,
    pub passed: bool,
    pub fitness: f64,
    pub two_sided_turnover: f64,
}

pub fn select_best_probe_window(
    samples: &[ProbeSample],
    default_window: i64,
    quality_cfg: &QualityGateConfig,
    probe_cfg: &WindowProbeConfig,
) -> Option<i64> {
    let mut sorted: Vec<_> = samples.iter().collect();
    sorted.sort_unstable_by_key(|s| s.window);
    sorted
        .iter()
        .enumerate()
        .filter(|(i, s)| {
            if !s.passed || s.window == default_window {
                return false;
            }
            if !probe_cfg.require_neighbor_support {
                return true;
            }
            let ic = s.raw_rank_ic_mean;
            ic != 0.0
                && ic.is_finite()
                && [
                    i.checked_sub(1).and_then(|j| sorted.get(j)),
                    sorted.get(i + 1),
                ]
                .into_iter()
                .flatten()
                .any(|n| n.raw_rank_ic_mean * ic.signum() >= quality_cfg.min_rank_ic_mean * 0.25)
        })
        .map(|(_, s)| s)
        .min_by(|a, b| {
            b.fitness
                .total_cmp(&a.fitness)
                .then_with(|| a.two_sided_turnover.total_cmp(&b.two_sided_turnover))
                .then_with(|| a.window.cmp(&b.window))
        })
        .map(|s| s.window)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowProbeAudit {
    pub param: String,
    pub from: i64,
    pub to: i64,
    pub tested: Vec<i64>,
    pub passed: Vec<i64>,
}
