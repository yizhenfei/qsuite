use std::collections::{BTreeMap, HashSet};

use qsuite_core::MarketDomain;
use qsuite_factor::{BuiltinField, FactorSpec, FieldGroup, Op};
use qsuite_factor_service::{FactorRecord, FactorStatus};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{QualityFailure, QualityVerdict, StyleGateConfig};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StyleFailure {
    LowCorrVol,
    LowCorrSize,
}

pub fn evaluate_style_gate(
    report: &qsuite_eval::FactorEvalReport,
    cfg: &StyleGateConfig,
) -> Vec<StyleFailure> {
    let mut failures = Vec::new();
    let research = report.research.as_ref();
    if let Some(min_vol) = cfg.min_corr_vol {
        let ok = research
            .and_then(|r| r.corr_vol)
            .is_some_and(|v| v.is_finite() && v >= min_vol);
        if !ok {
            failures.push(StyleFailure::LowCorrVol);
        }
    }
    if let Some(min_size) = cfg.min_corr_size {
        let ok = research
            .and_then(|r| r.corr_size)
            .is_some_and(|v| v.is_finite() && v >= min_size);
        if !ok {
            failures.push(StyleFailure::LowCorrSize);
        }
    }
    failures
}

pub(crate) fn parse_excluded_field_groups(groups: &[String]) -> HashSet<FieldGroup> {
    groups
        .iter()
        .filter_map(|g| g.trim().parse::<FieldGroup>().ok())
        .collect()
}

pub fn is_etf_universe(universe: &str) -> bool {
    universe.trim().eq_ignore_ascii_case("all-etf")
}

pub(crate) fn allowed_fields_for_market_filtered(
    market: MarketDomain,
    exclude_market_specific_fields: bool,
    include_etf_fields: bool,
    excluded_groups: HashSet<FieldGroup>,
) -> impl Iterator<Item = BuiltinField> {
    BuiltinField::ALL.iter().copied().filter(move |field| {
        if !field.supported_markets().supports(market) {
            return false;
        }
        if excluded_groups.contains(&FieldGroup::from_builtin_field(*field)) {
            return false;
        }
        if market == MarketDomain::CnA && !include_etf_fields && *field == BuiltinField::EtfShare {
            return false;
        }
        market != MarketDomain::CnA
            || !exclude_market_specific_fields
            || !matches!(
                field,
                BuiltinField::LimitUp
                    | BuiltinField::LimitDown
                    | BuiltinField::HasPriceLimit
                    | BuiltinField::IsSt
            )
    })
}

pub(crate) fn allowed_ops_for_market_filtered(
    market: MarketDomain,
    excluded_groups: HashSet<FieldGroup>,
) -> impl Iterator<Item = Op> {
    let exclude_industry = excluded_groups.contains(&FieldGroup::Industry);
    Op::ALL.iter().copied().filter(move |&op| {
        if op == Op::Pos || !op.supported_markets().supports(market) {
            return false;
        }
        !(exclude_industry
            && matches!(
                op,
                Op::CsIndNeutralizeSector
                    | Op::CsIndNeutralizeIndustry
                    | Op::CsIndNeutralizeSubindustry
            ))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LibraryCoverageStats {
    pub accepted_count: usize,
    pub field_usage: BTreeMap<String, usize>,
    pub operator_usage: BTreeMap<String, usize>,
}

impl LibraryCoverageStats {
    pub fn build(records: &[FactorRecord], exclude_market_specific_fields: bool) -> Self {
        Self::build_for_universe(records, exclude_market_specific_fields, "all-stock")
    }

    pub fn empty_for_universe(exclude_market_specific_fields: bool, universe: &str) -> Self {
        Self::empty_for_market(MarketDomain::CnA, exclude_market_specific_fields, universe)
    }

    pub fn empty_for_market(
        market: MarketDomain,
        exclude_market_specific_fields: bool,
        universe: &str,
    ) -> Self {
        Self::empty_for_market_with_exclusions(
            market,
            exclude_market_specific_fields,
            universe,
            &[],
        )
    }

    pub fn empty_for_market_with_exclusions(
        market: MarketDomain,
        exclude_market_specific_fields: bool,
        universe: &str,
        excluded_field_groups: &[String],
    ) -> Self {
        let excluded = parse_excluded_field_groups(excluded_field_groups);
        Self {
            accepted_count: 0,
            field_usage: allowed_fields_for_market_filtered(
                market,
                exclude_market_specific_fields,
                is_etf_universe(universe),
                excluded.clone(),
            )
            .map(|field| (field.as_str().to_owned(), 0))
            .collect(),
            operator_usage: allowed_ops_for_market_filtered(market, excluded)
                .map(|op| (op.func_name().to_owned(), 0))
                .collect(),
        }
    }

    pub fn build_for_universe(
        records: &[FactorRecord],
        exclude_market_specific_fields: bool,
        universe: &str,
    ) -> Self {
        Self::build_for_market(
            records,
            MarketDomain::CnA,
            exclude_market_specific_fields,
            universe,
        )
    }

    pub fn build_for_market(
        records: &[FactorRecord],
        market: MarketDomain,
        exclude_market_specific_fields: bool,
        universe: &str,
    ) -> Self {
        let mut stats = Self::empty_for_market(market, exclude_market_specific_fields, universe);
        let mut seen_ids = HashSet::new();
        for record in records {
            if record.status != FactorStatus::Accepted || !seen_ids.insert(record.id) {
                continue;
            }
            if let Some(expr_toml) = record.expr_toml.as_deref() {
                stats.record_expr_toml(expr_toml);
            }
        }
        stats
    }

    pub fn record_expr_toml(&mut self, expr_toml: &str) {
        self.accepted_count += 1;
        if let Ok(spec) = FactorSpec::parse_toml(expr_toml) {
            self.count_spec(&spec);
        }
    }

    fn count_spec(&mut self, spec: &FactorSpec) {
        let mut operators = HashSet::new();
        let mut pending: Vec<_> = spec.steps.iter().map(|step| &step.expr).collect();
        while let Some(expr) = pending.pop() {
            if let qsuite_factor::ExprKind::Call { op, args } = &expr.kind {
                operators.insert(op.func_name());
                pending.extend(args);
            }
        }
        for field in spec.referenced_builtins().iter() {
            if let Some(count) = self.field_usage.get_mut(field.as_str()) {
                *count += 1;
            }
        }
        for op in operators {
            if let Some(count) = self.operator_usage.get_mut(op) {
                *count += 1;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SanitizedCrowdedEntry {
    #[serde(
        serialize_with = "serialize_preview",
        deserialize_with = "deserialize_preview"
    )]
    pub expr_preview: String,
    pub blocked_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SanitizedAvoidEntry {
    #[serde(
        serialize_with = "serialize_preview",
        deserialize_with = "deserialize_preview"
    )]
    pub expr_preview: String,
    pub reason: String,
    pub repeat_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RoundFeedbackItem {
    pub candidate_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub outcome: SanitizedOutcome,
}

type BucketLabel = &'static str;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "details",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum SanitizedOutcome {
    Accepted,
    QualityFailed {
        #[serde(deserialize_with = "deserialize_bucket")]
        coverage: BucketLabel,
        #[serde(deserialize_with = "deserialize_bucket")]
        stability: BucketLabel,
        failed_checks: Vec<QualityFailure>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        style_failures: Vec<StyleFailure>,
    },
    TooCorrelated {
        #[serde(
            serialize_with = "serialize_preview",
            deserialize_with = "deserialize_preview"
        )]
        conflict_expr_preview: String,
        #[serde(deserialize_with = "deserialize_bucket")]
        correlation: BucketLabel,
    },
    ExactDuplicate {
        previous_status: String,
    },
    TooComplex {
        reasons: Vec<String>,
    },
    SyntaxOrTypeError {
        error: String,
    },
}

impl SanitizedOutcome {
    #[cfg(test)]
    pub(crate) fn from_quality_verdict(verdict: &QualityVerdict) -> Self {
        Self::from_quality_and_style_verdict(verdict, &[])
    }

    pub(crate) fn from_quality_and_style_verdict(
        verdict: &QualityVerdict,
        style_failures: &[StyleFailure],
    ) -> Self {
        Self::QualityFailed {
            coverage: bucket(verdict.coverage_ratio, 0.6, 0.9),
            stability: bucket(verdict.positive_period_ratio, 0.5, 0.85),
            failed_checks: verdict.failures.clone(),
            style_failures: style_failures.to_vec(),
        }
    }

    pub(crate) fn from_time_series_quality_verdict(
        report: &qsuite_eval::TimeSeriesEvalReport,
        verdict: &qsuite_worker_proto::TimeSeriesQualityVerdict,
    ) -> Self {
        let mut failed_checks = Vec::with_capacity(verdict.failures.len());
        for failure in &verdict.failures {
            let mapped = match failure {
                qsuite_worker_proto::TimeSeriesQualityFailure::LowValidCoverage
                | qsuite_worker_proto::TimeSeriesQualityFailure::LowActiveExposure => {
                    QualityFailure::LowCoverage
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::LowNetSharpe => {
                    QualityFailure::LowPortfolioIr
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::LowProfitFactor
                | qsuite_worker_proto::TimeSeriesQualityFailure::Bankrupted => {
                    QualityFailure::LowFitness
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::LowNetBpsPerTurnover => {
                    QualityFailure::LowTurnoverMargin
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::UnstableSubperiods => {
                    QualityFailure::UnstablePeriods
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::ExcessiveDrawdown => {
                    QualityFailure::HighExecutionFriction
                }
                qsuite_worker_proto::TimeSeriesQualityFailure::HighTurnover => {
                    QualityFailure::HighTurnover
                }
            };
            if !failed_checks.contains(&mapped) {
                failed_checks.push(mapped);
            }
        }
        Self::QualityFailed {
            coverage: bucket(report.metrics.valid_coverage_ratio, 0.25, 0.8),
            stability: bucket(report.metrics.positive_subperiod_ratio, 0.5, 0.85),
            failed_checks,
            style_failures: Vec::new(),
        }
    }

    pub(crate) fn from_correlated_conflict(
        mut conflict_expr_preview: String,
        abs_corr: f64,
    ) -> Self {
        conflict_expr_preview.truncate(preview(&conflict_expr_preview).len());
        Self::TooCorrelated {
            conflict_expr_preview,
            correlation: correlation_bucket(abs_corr),
        }
    }
}

fn preview(expr: &str) -> &str {
    let end = expr.char_indices().nth(180).map_or(expr.len(), |(i, _)| i);
    &expr[..end]
}

fn serialize_preview<S: Serializer>(expr: &str, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(preview(expr))
}

fn deserialize_preview<'de, D: Deserializer<'de>>(deserializer: D) -> Result<String, D::Error> {
    let mut expr = String::deserialize(deserializer)?;
    expr.truncate(preview(&expr).len());
    Ok(expr)
}

fn correlation_bucket(abs_corr: f64) -> &'static str {
    if !abs_corr.is_finite() || abs_corr < 0.72 {
        "moderate"
    } else if abs_corr < 0.85 {
        "high"
    } else {
        "very_high"
    }
}

fn bucket(value: f64, medium: f64, high: f64) -> &'static str {
    if !value.is_finite() || value < medium {
        "low"
    } else if value < high {
        "medium"
    } else {
        "high"
    }
}

fn deserialize_bucket<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<&'static str, D::Error> {
    match String::deserialize(deserializer)?.as_str() {
        "low" => Ok("low"),
        "medium" => Ok("medium"),
        "moderate" => Ok("moderate"),
        "very_high" => Ok("very_high"),
        "high" => Ok("high"),
        value => Err(serde::de::Error::unknown_variant(
            value,
            &["low", "moderate", "medium", "high", "very_high"],
        )),
    }
}
