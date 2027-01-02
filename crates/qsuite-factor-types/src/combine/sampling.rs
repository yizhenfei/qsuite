use super::{CombineTypeError, FeatureNeutralizeConfig, FeaturePreprocess, PostNeutralizeConfig};
use qsuite_core::{Decimal, OwnershipType, parse_decimal_flexible};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Threshold(pub Decimal);

impl<'de> Deserialize<'de> for Threshold {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let n = serde_json::Number::deserialize(d)?;
        parse_decimal_flexible(&n.to_string())
            .map(|x| Self(x.normalize()))
            .map_err(serde::de::Error::custom)
    }
}
impl Serialize for Threshold {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0
            .normalize()
            .to_string()
            .parse::<serde_json::Number>()
            .map_err(serde::ser::Error::custom)?
            .serialize(s)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredictScope {
    #[default]
    Filtered,
    All,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SampleFilter {
    pub min_circ_cap_yi: Option<Threshold>,
    pub min_circ_cap_pct: Option<Threshold>,
    pub min_avg_amount_20d_wan: Option<Threshold>,
    pub min_avg_amount_pct: Option<Threshold>,
    pub min_price: Option<Threshold>,
    pub min_list_days: Option<u32>,
    pub exclude_st: bool,
    pub exclude_star: bool,
    pub exclude_bj: bool,
    pub exclude_suspended: bool,
    pub exclude_entry_limit_up: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ownership_types: Option<Vec<OwnershipType>>,
}
impl Default for SampleFilter {
    fn default() -> Self {
        Self {
            min_circ_cap_yi: None,
            min_circ_cap_pct: None,
            min_avg_amount_20d_wan: None,
            min_avg_amount_pct: None,
            min_price: None,
            min_list_days: None,
            exclude_st: false,
            exclude_star: false,
            exclude_bj: false,
            exclude_suspended: true,
            exclude_entry_limit_up: false,
            ownership_types: None,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Sampling {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
    pub filter: Box<SampleFilter>,
    pub rank_within_filtered: bool,
    pub predict_scope: PredictScope,
}
/// Scoped models use the original all-stock coordinates even for filtered output.
/// Unscoped native index models retain their historical security axis.
pub fn projection_universe(
    train: &super::UniverseSpec,
    scope: Option<&str>,
) -> super::UniverseSpec {
    if scope.is_some() {
        super::UniverseSpec::AllStock
    } else {
        train.clone()
    }
}

/// Study selection, training and archived projections share the same index registry.
pub fn parse_scope_universe(scope: &str) -> Result<qsuite_core::SecurityId, String> {
    use qsuite_core::index_registry::{IndexConstituentSource, broad_index_spec};
    let id: qsuite_core::SecurityId = scope
        .parse()
        .map_err(|_| format!("invalid scope_universe {scope:?}, expected an index code"))?;
    if id.to_string() != scope
        || broad_index_spec(id)
            .is_none_or(|spec| spec.constituent_source == IndexConstituentSource::None)
    {
        return Err(format!(
            "scope_universe {scope} is not a stock universe index"
        ));
    }
    Ok(id)
}

impl Sampling {
    pub fn validate(&self) -> Result<(), CombineTypeError> {
        if let Some(scope) = &self.scope_universe {
            parse_scope_universe(scope).map_err(CombineTypeError::InvalidConfig)?;
        }
        let f = &self.filter;
        for (key, value, unit) in [
            ("min_circ_cap_yi", f.min_circ_cap_yi, 1_000_000_000_000_i64),
            (
                "min_avg_amount_20d_wan",
                f.min_avg_amount_20d_wan,
                100_000_000,
            ),
            ("min_price", f.min_price, 10_000),
            ("min_circ_cap_pct", f.min_circ_cap_pct, 0),
            ("min_avg_amount_pct", f.min_avg_amount_pct, 0),
        ] {
            if let Some(Threshold(v)) = value
                && (v < Decimal::ZERO
                    || if unit == 0 {
                        v >= Decimal::ONE
                    } else {
                        v.checked_mul(Decimal::from(unit))
                            .is_none_or(|x| !x.fract().is_zero() || x > Decimal::from(i64::MAX))
                    })
            {
                return Err(CombineTypeError::InvalidConfig(format!(
                    "invalid sample_filter.{key}: expected nonnegative fixed-point threshold or percentile in [0,1)"
                )));
            }
        }
        if f.ownership_types.as_ref().is_some_and(Vec::is_empty) {
            return Err(CombineTypeError::InvalidConfig(
                "invalid sample_filter.ownership_types: must be non-empty when specified".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct Projection {
    pub preprocess: FeaturePreprocess,
    pub feature_neutralize: Option<FeatureNeutralizeConfig>,
    pub sampling: Option<Sampling>,
    pub signal_ema_halflife: Option<f64>,
    pub post_neutralize: Option<PostNeutralizeConfig>,
    pub winsor_clip_sigma: Option<f64>,
    pub ts_zscore_col_indices: Vec<usize>,
    pub ts_norm_window: Option<usize>,
}
impl From<FeaturePreprocess> for Projection {
    fn from(preprocess: FeaturePreprocess) -> Self {
        Self {
            preprocess,
            feature_neutralize: None,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            winsor_clip_sigma: None,
            ts_zscore_col_indices: Vec::new(),
            ts_norm_window: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolSummary {
    pub days: usize,
    pub before: usize,
    pub after: usize,
    pub skipped_days: usize,
}
impl PoolSummary {
    pub fn log(&self) -> String {
        let days = self.days.max(1);
        format!(
            "日均样本 {} → {}，标签不足 50 跳过 {} 日",
            self.before / days,
            self.after / days,
            self.skipped_days
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{combine::CombineConfig, gru::GruTrainConfig};
    #[test]
    fn optional_filter_preserves_legacy_and_validates_units() {
        let empty = serde_json::to_string(&CombineConfig::default()).unwrap();
        let null: CombineConfig = serde_json::from_str(
            r#"{"sample_filter":null,"rank_within_filtered":null,"predict_scope":null}"#,
        )
        .unwrap();
        assert_eq!(empty, serde_json::to_string(&null).unwrap());
        assert!(!empty.contains("sample_filter"));
        for json in [
            r#"{"sample_filter":{"min_circ_cap_yi":-1}}"#,
            r#"{"sample_filter":{"min_price":0.00001}}"#,
            r#"{"sample_filter":{"min_avg_amount_pct":1.0}}"#,
            r#"{"sample_filter":{"min_circ_cap_pct":-0.01}}"#,
            r#"{"sample_filter":{"min_avg_amount_20d_wan":9999999999999999}}"#,
            r#"{"sample_filter":{"ownership_types":[]}}"#,
            r#"{"predict_scope":"all"}"#,
            r#"{"rank_within_filtered":false}"#,
        ] {
            assert!(
                serde_json::from_str::<CombineConfig>(json)
                    .unwrap()
                    .validate()
                    .is_err()
            );
            assert!(
                serde_json::from_str::<GruTrainConfig>(json)
                    .unwrap()
                    .walk_forward()
                    .validate()
                    .is_err()
            );
        }
        assert!(
            serde_json::from_str::<CombineConfig>(r#"{"sample_filter":{"bad_key":1}}"#).is_err()
        );
        assert!(
            serde_json::from_str::<CombineConfig>(
                r#"{"sample_filter":{"ownership_types":["soe"]}}"#
            )
            .is_err()
        );
        let with_own: CombineConfig = serde_json::from_str(
            r#"{"sample_filter":{"ownership_types":["central_soe","local_soe"]}}"#,
        )
        .unwrap();
        with_own.sampling().unwrap().validate().unwrap();
        assert_eq!(
            with_own
                .sampling()
                .unwrap()
                .filter
                .ownership_types
                .as_deref(),
            Some(&[OwnershipType::CentralSoe, OwnershipType::LocalSoe][..])
        );
        let own_json = serde_json::to_string(&with_own).unwrap();
        assert!(own_json.contains("\"ownership_types\":[\"central_soe\",\"local_soe\"]"));
        let null_own: CombineConfig =
            serde_json::from_str(r#"{"sample_filter":{"ownership_types":null}}"#).unwrap();
        assert_eq!(null_own.sampling().unwrap().filter.ownership_types, None);
        assert!(
            !serde_json::to_string(&null_own)
                .unwrap()
                .contains("ownership_types")
        );
        let good: CombineConfig = serde_json::from_str(
            r#"{"sample_filter":{"min_price":2.0001,"min_circ_cap_pct":0.3}}"#,
        )
        .unwrap();
        let p = good.sampling().unwrap();
        p.validate().unwrap();
        assert!(
            p.rank_within_filtered
                && p.filter.exclude_suspended
                && !p.filter.exclude_entry_limit_up
        );
        assert_eq!(p.predict_scope, PredictScope::Filtered);
        assert_eq!(
            serde_json::from_slice::<Sampling>(&serde_json::to_vec(&p).unwrap()).unwrap(),
            p
        );
    }
}
