//! Compact, window-local projections shared by ranking, publication and the worker.
use super::Cne5SignalSummary;
use qsuite_core::cne5::Cne5ReturnKind;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Cne5Filter {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_r2_total: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_r2_style: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_pure_rank_ic_ann_ir_5d: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_abs_pure_rank_ic_ann_ir_5d: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cne5_ret_kind: Option<Cne5ReturnKind>,
}

impl Cne5Filter {
    pub fn is_empty(&self) -> bool {
        self.max_r2_total.is_none()
            && self.max_r2_style.is_none()
            && self.min_pure_rank_ic_ann_ir_5d.is_none()
            && self.min_abs_pure_rank_ic_ann_ir_5d.is_none()
    }

    pub fn effective_ret_kind(&self) -> Cne5ReturnKind {
        self.cne5_ret_kind.unwrap_or_default()
    }

    pub fn validate(&self, sort: bool) -> Result<(), &'static str> {
        if self.cne5_ret_kind.is_some() && self.is_empty() && !sort {
            return Err("cne5_ret_kind requires a CNE5 filter or sort");
        }
        if self.max_r2_total.is_some_and(|v| !(0.0..=1.0).contains(&v)) {
            return Err("max_r2_total must be between 0 and 1");
        }
        if self.max_r2_style.is_some_and(|v| !(0.0..=1.0).contains(&v)) {
            return Err("max_r2_style must be between 0 and 1");
        }
        if self
            .min_pure_rank_ic_ann_ir_5d
            .is_some_and(|v| !v.is_finite())
        {
            return Err("min_pure_rank_ic_ann_ir_5d must be finite");
        }
        if self
            .min_abs_pure_rank_ic_ann_ir_5d
            .is_some_and(|v| !v.is_finite() || v < 0.)
        {
            return Err("min_abs_pure_rank_ic_ann_ir_5d must be finite and nonnegative");
        }
        Ok(())
    }

    pub fn available(&self, metrics: Option<&Cne5Metrics>, retain: bool) -> bool {
        let Some(m) = metrics else {
            return self.is_empty();
        };
        (self.max_r2_total.is_none() || m.r2_total_mean.is_some_and(f64::is_finite))
            && (self.max_r2_style.is_none() || m.r2_style_mean.is_some_and(f64::is_finite))
            && (retain
                || (self.min_pure_rank_ic_ann_ir_5d.is_none()
                    && self.min_abs_pure_rank_ic_ann_ir_5d.is_none())
                || m.pure_rank_ic_ann_ir_5d.is_some_and(f64::is_finite))
    }

    pub fn matches(&self, metrics: Option<&Cne5Metrics>, retain: bool) -> bool {
        let Some(m) = metrics else {
            return self.is_empty();
        };
        self.available(Some(m), retain)
            && self
                .max_r2_total
                .is_none_or(|max| m.r2_total_mean.is_some_and(|v| v <= max))
            && self
                .max_r2_style
                .is_none_or(|max| m.r2_style_mean.is_some_and(|v| v <= max))
            && (retain
                || (self
                    .min_pure_rank_ic_ann_ir_5d
                    .is_none_or(|min| m.pure_rank_ic_ann_ir_5d.is_some_and(|v| v >= min))
                    && self.min_abs_pure_rank_ic_ann_ir_5d.is_none_or(|min| {
                        m.pure_rank_ic_ann_ir_5d.is_some_and(|v| v.abs() >= min)
                    })))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Cne5Metrics {
    pub r2_total_mean: Option<f64>,
    pub r2_style_mean: Option<f64>,
    pub pure_rank_ic_ann_ir_5d: Option<f64>,
    pub ic_retention_5d: Option<f64>,
}

impl From<&Cne5SignalSummary> for Cne5Metrics {
    fn from(s: &Cne5SignalSummary) -> Self {
        Self {
            r2_total_mean: s.r2_total_mean,
            r2_style_mean: s.r2_style_mean,
            pure_rank_ic_ann_ir_5d: s.pure_rank_ic_ann_ir_5d,
            ic_retention_5d: s.ic_retention_5d,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cne5Coverage {
    pub ret_kind: Cne5ReturnKind,
    pub candidate_count: usize,
    pub evaluated_count: usize,
    pub missing_count: usize,
    pub invalid_count: usize,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Cne5Distribution {
    pub mean: f64,
    pub p25: f64,
    pub p50: f64,
    pub p75: f64,
}

impl Cne5Distribution {
    #[expect(
        clippy::float_arithmetic,
        reason = "interpolated empirical quantiles of dimensionless diagnostic statistics"
    )]
    fn of(values: impl Iterator<Item = f64>) -> Option<Self> {
        let mut values: Vec<_> = values.filter(|v| v.is_finite()).collect();
        if values.is_empty() {
            return None;
        }
        values.sort_unstable_by(f64::total_cmp);
        let quantile = |q: usize| {
            let pos = (values.len() - 1) * q;
            let w = (pos % 4) as f64 / 4.;
            values[pos / 4] * (1. - w) + values[pos.div_ceil(4)] * w
        };
        Some(Self {
            mean: values.iter().sum::<f64>() / values.len() as f64,
            p25: quantile(1),
            p50: quantile(2),
            p75: quantile(3),
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Cne5Summary {
    pub r2_total_mean: Option<Cne5Distribution>,
    pub r2_style_mean: Option<Cne5Distribution>,
    pub pure_rank_ic_ann_ir_5d: Option<Cne5Distribution>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cne5Selection {
    pub coverage: Cne5Coverage,
    pub members: BTreeMap<i64, Cne5Metrics>,
    pub summary: Cne5Summary,
}

impl Cne5Selection {
    pub fn new(
        ret_kind: Cne5ReturnKind,
        candidate_count: usize,
        invalid_count: usize,
        members: BTreeMap<i64, Cne5Metrics>,
    ) -> Self {
        let summary = Cne5Summary {
            r2_total_mean: Cne5Distribution::of(members.values().filter_map(|m| m.r2_total_mean)),
            r2_style_mean: Cne5Distribution::of(members.values().filter_map(|m| m.r2_style_mean)),
            pure_rank_ic_ann_ir_5d: Cne5Distribution::of(
                members.values().filter_map(|m| m.pure_rank_ic_ann_ir_5d),
            ),
        };
        Self {
            coverage: Cne5Coverage {
                ret_kind,
                candidate_count,
                evaluated_count: candidate_count,
                missing_count: 0,
                invalid_count,
            },
            members,
            summary,
        }
    }
}

#[cfg(test)]
mod tests;
