use crate::eval::FactorEvalReport;
use qsuite_core::MarketDomain;
use serde::{Deserialize, Serialize};

/// Optional closed intervals on the *oriented* signal's mean daily rank correlations.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StyleGateConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_corr_size: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr_size: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StyleFailure {
    LowCorrVol,
    LowCorrSize,
    HighCorrVol,
    HighAbsCorrVol,
    HighCorrSize,
    HighAbsCorrSize,
}

impl StyleGateConfig {
    pub const FIELDS: [&'static str; 6] = [
        "min_corr_vol",
        "min_corr_size",
        "max_corr_vol",
        "max_abs_corr_vol",
        "max_corr_size",
        "max_abs_corr_size",
    ];

    pub fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    #[expect(
        clippy::float_arithmetic,
        reason = "negate a bounded correlation cap to intersect its symmetric interval"
    )]
    pub fn validate(&self) -> Result<(), &'static str> {
        for (value, lower, key) in [
            (self.min_corr_vol, -1.0, "style_gate.min_corr_vol"),
            (self.min_corr_size, -1.0, "style_gate.min_corr_size"),
            (self.max_corr_vol, -1.0, "style_gate.max_corr_vol"),
            (self.max_abs_corr_vol, 0.0, "style_gate.max_abs_corr_vol"),
            (self.max_corr_size, -1.0, "style_gate.max_corr_size"),
            (self.max_abs_corr_size, 0.0, "style_gate.max_abs_corr_size"),
        ] {
            if value.is_some_and(|v| !(lower..=1.0).contains(&v)) {
                return Err(key);
            }
        }
        for (min, max, abs, key) in [
            (
                self.min_corr_vol,
                self.max_corr_vol,
                self.max_abs_corr_vol,
                "style_gate.min_corr_vol/max_corr_vol/max_abs_corr_vol: empty intersection",
            ),
            (
                self.min_corr_size,
                self.max_corr_size,
                self.max_abs_corr_size,
                "style_gate.min_corr_size/max_corr_size/max_abs_corr_size: empty intersection",
            ),
        ] {
            let cap = abs.unwrap_or(1.0);
            if min.unwrap_or(-1.0).max(-cap) > max.unwrap_or(1.0).min(cap) {
                return Err(key);
            }
        }
        Ok(())
    }

    pub fn validate_for_market(&self, market: MarketDomain, universe: &str) -> Result<(), String> {
        let crypto = market == MarketDomain::Crypto;
        if crypto || universe.trim().eq_ignore_ascii_case("all-etf") {
            let values = [
                self.min_corr_vol,
                self.min_corr_size,
                self.max_corr_vol,
                self.max_abs_corr_vol,
                self.max_corr_size,
                self.max_abs_corr_size,
            ];
            let unsupported: Vec<_> = Self::FIELDS
                .into_iter()
                .zip(values)
                .filter_map(|(key, value)| {
                    (value.is_some() && (crypto || key.ends_with("_size"))).then_some(key)
                })
                .collect();
            if !unsupported.is_empty() {
                let target = if crypto { "crypto" } else { "all-etf" };
                return Err(format!(
                    "style_gate.{} is not supported for {target}",
                    unsupported.join(", style_gate.")
                ));
            }
        }
        self.validate().map_err(str::to_owned)
    }

    /// Intersect two gates without losing which constraint was set. Validate the
    /// result before use: individually valid gates can have an empty intersection.
    pub fn tighten(&mut self, other: Self) {
        fn merge(a: Option<f64>, b: Option<f64>, combine: fn(f64, f64) -> f64) -> Option<f64> {
            match (a, b) {
                (Some(x), Some(y)) if x.is_finite() && y.is_finite() => Some(combine(x, y)),
                (Some(x), _) if !x.is_finite() => Some(x),
                _ => b.or(a),
            }
        }
        self.min_corr_vol = merge(self.min_corr_vol, other.min_corr_vol, f64::max);
        self.min_corr_size = merge(self.min_corr_size, other.min_corr_size, f64::max);
        self.max_corr_vol = merge(self.max_corr_vol, other.max_corr_vol, f64::min);
        self.max_abs_corr_vol = merge(self.max_abs_corr_vol, other.max_abs_corr_vol, f64::min);
        self.max_corr_size = merge(self.max_corr_size, other.max_corr_size, f64::min);
        self.max_abs_corr_size = merge(self.max_abs_corr_size, other.max_abs_corr_size, f64::min);
    }

    pub fn evaluate(&self, report: &FactorEvalReport) -> Vec<StyleFailure> {
        let research = report.research.as_ref();
        self.failures(
            research.and_then(|m| m.corr_vol),
            research.and_then(|m| m.corr_size),
        )
    }

    pub fn failures(&self, corr_vol: Option<f64>, corr_size: Option<f64>) -> Vec<StyleFailure> {
        use StyleFailure::*;
        let mut failures = Vec::new();
        for (value, min, max, abs, low, high, high_abs) in [
            (
                corr_vol,
                self.min_corr_vol,
                self.max_corr_vol,
                self.max_abs_corr_vol,
                LowCorrVol,
                HighCorrVol,
                HighAbsCorrVol,
            ),
            (
                corr_size,
                self.min_corr_size,
                self.max_corr_size,
                self.max_abs_corr_size,
                LowCorrSize,
                HighCorrSize,
                HighAbsCorrSize,
            ),
        ] {
            let value = value.filter(|v| v.is_finite());
            if min.is_some_and(|floor| value.is_none_or(|v| v < floor)) {
                failures.push(low);
            }
            if max.is_some_and(|cap| value.is_none_or(|v| v > cap)) {
                failures.push(high);
            }
            if abs.is_some_and(|cap| value.is_none_or(|v| v.abs() > cap)) {
                failures.push(high_abs);
            }
        }
        failures
    }
}
