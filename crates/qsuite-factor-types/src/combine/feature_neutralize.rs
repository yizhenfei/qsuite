use super::{CombineTypeError, UniverseSpec};
pub use qsuite_core::cne5::MIN_FEATURE_NEUTRALIZE_SAMPLES;
use qsuite_core::cne5::STYLE_NAMES;
use serde::{Deserialize, Serialize, de};
use std::fmt;

pub const FEATURE_NEUTRALIZE_VERSION: &str = "feature_neutralize_v1";

/// Keep semantic errors representable until request validation (HTTP 400).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureNeutralizeConfig {
    pub mode: String,
    pub controls: Option<String>,
    pub cne5_styles: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "FeatureNeutralizeConfig", deny_unknown_fields)]
struct Wire {
    mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    controls: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cne5_styles: Option<Vec<String>>,
}

impl<'de> Deserialize<'de> for FeatureNeutralizeConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Require an object even when a positional array would match the struct fields.
        struct Object;
        impl<'de> de::Visitor<'de> for Object {
            type Value = FeatureNeutralizeConfig;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a feature_neutralize object")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                Wire::deserialize(de::value::MapAccessDeserializer::new(map))
            }
        }
        Ok(deserializer.deserialize_map(Object)?.canonical())
    }
}

impl Serialize for FeatureNeutralizeConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Rust callers can construct the public fields directly, bypassing Deserialize.
        Wire::serialize(&self.clone().canonical(), serializer)
    }
}

impl FeatureNeutralizeConfig {
    pub fn is_cne5(&self) -> bool {
        self.mode == "cne5"
    }

    pub fn controls_sector(&self) -> bool {
        !self.is_cne5() || self.controls.as_deref() != Some("none")
    }

    /// In STYLE_NAMES order, independent of the order supplied by the caller.
    pub fn style_indices(&self) -> Vec<usize> {
        if !self.is_cne5() {
            return Vec::new();
        }
        STYLE_NAMES
            .iter()
            .enumerate()
            .filter_map(|(i, name)| {
                self.cne5_styles
                    .as_ref()
                    .is_none_or(|styles| styles.iter().any(|s| s == name))
                    .then_some(i)
            })
            .collect()
    }

    fn canonical(mut self) -> Self {
        // Never drop an invalid or duplicate name before the semantic check.
        if self.is_cne5() && self.validate().is_ok() {
            self.controls.get_or_insert_with(|| "sector".into());
            self.cne5_styles = Some(
                self.style_indices()
                    .into_iter()
                    .map(|i| STYLE_NAMES[i].into())
                    .collect(),
            );
        }
        self
    }

    pub fn validate(&self) -> Result<(), CombineTypeError> {
        use CombineTypeError::InvalidConfig;
        match self.mode.as_str() {
            "sector_size" => {
                if self.controls.is_some() {
                    return Err(InvalidConfig(
                        "feature_neutralize.controls must be omitted for sector_size".into(),
                    ));
                }
                if self.cne5_styles.is_some() {
                    return Err(InvalidConfig(
                        "feature_neutralize.cne5_styles must be omitted for sector_size".into(),
                    ));
                }
            }
            "cne5" => {
                if let Some(controls) = &self.controls
                    && !matches!(controls.as_str(), "sector" | "none")
                {
                    return Err(InvalidConfig(format!(
                        "feature_neutralize.controls {controls:?} must be sector or none"
                    )));
                }
                if let Some(styles) = &self.cne5_styles {
                    if !(1..=STYLE_NAMES.len()).contains(&styles.len()) {
                        return Err(InvalidConfig(format!(
                            "feature_neutralize.cne5_styles must contain 1..={} distinct names",
                            STYLE_NAMES.len()
                        )));
                    }
                    for (i, style) in styles.iter().enumerate() {
                        if !STYLE_NAMES.contains(&style.as_str()) {
                            return Err(InvalidConfig(format!(
                                "feature_neutralize.cne5_styles[{i}] {style:?} must be one of {}",
                                STYLE_NAMES.join(", ")
                            )));
                        }
                        if styles[..i].contains(style) {
                            return Err(InvalidConfig(format!(
                                "feature_neutralize.cne5_styles[{i}] duplicates {style:?}, names must be distinct"
                            )));
                        }
                    }
                }
            }
            mode => {
                return Err(InvalidConfig(format!(
                    "feature_neutralize.mode {mode:?} must be sector_size or cne5"
                )));
            }
        }
        Ok(())
    }

    pub fn validate_universe(&self, universe: &str) -> Result<(), CombineTypeError> {
        self.validate()?;
        let parsed = universe.parse().map_err(|_| {
            CombineTypeError::InvalidConfig(format!(
                "feature_neutralize requires all-stock or a stock index, got {universe:?}"
            ))
        })?;
        self.check_universe(&parsed)
    }

    pub(crate) fn check_universe(&self, universe: &UniverseSpec) -> Result<(), CombineTypeError> {
        if *universe == UniverseSpec::AllEtf {
            return Err(CombineTypeError::InvalidConfig(
                "feature_neutralize is not supported for all-etf".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Display for FeatureNeutralizeConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.mode)?;
        if self.is_cne5() {
            let styles: Vec<_> = self
                .style_indices()
                .into_iter()
                .map(|i| STYLE_NAMES[i])
                .collect();
            write!(
                f,
                " controls={} styles={}",
                self.controls.as_deref().unwrap_or("sector"),
                styles.join(",")
            )?;
        }
        Ok(())
    }
}
