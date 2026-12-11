use std::collections::{HashMap, HashSet};

use qsuite_factor::BuiltinField;
use qsuite_factor_store::{FactorRecord, FactorStatus};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{Gate1Failure, Gate1Verdict};

pub(crate) fn allowed_fields(
    exclude_market_specific_fields: bool,
) -> impl Iterator<Item = BuiltinField> {
    BuiltinField::ALL.iter().copied().filter(move |field| {
        !exclude_market_specific_fields
            || !matches!(
                field,
                BuiltinField::LimitUp
                    | BuiltinField::LimitDown
                    | BuiltinField::HasPriceLimit
                    | BuiltinField::IsSt
            )
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AnonymizedFactor {
    pub alias: String,
    pub expr_toml: String,
}

#[derive(Default)]
pub struct AnonymizedLibrary {
    alias_to_id: HashMap<String, i64>,
    id_to_alias: HashMap<i64, String>,
    entries: Vec<AnonymizedFactor>,
}

impl AnonymizedLibrary {
    pub fn build(records: &[FactorRecord], limit: usize) -> Self {
        Self::from_selected(Self::unique_accepted(records).take(limit))
    }

    pub fn build_sampled(
        records: &[FactorRecord],
        limit: usize,
        pinned_ids: &[i64],
        seed: Option<u64>,
    ) -> Self {
        if limit == 0 {
            return Self::default();
        }
        let mut accepted: Vec<_> = Self::unique_accepted(records).collect();
        if accepted.len() <= limit {
            return Self::from_selected(accepted);
        }

        let by_id: HashMap<_, _> = accepted.iter().map(|&record| (record.id, record)).collect();
        let mut selected_ids = HashSet::new();
        let mut selected: Vec<_> = pinned_ids
            .iter()
            .filter_map(|id| by_id.get(id).copied())
            .filter(|record| selected_ids.insert(record.id))
            .take(limit)
            .collect();

        if selected.len() == limit {
            selected.sort_unstable_by_key(|record| record.id);
            return Self::from_selected(selected);
        }

        let mut recent: Vec<_> = accepted
            .iter()
            .copied()
            .filter(|record| !selected_ids.contains(&record.id))
            .collect();
        recent.sort_unstable_by_key(|record| std::cmp::Reverse(record.id));
        let recent_quota = (limit / 4).max(1).min(limit - selected.len());
        for record in recent.into_iter().take(recent_quota) {
            selected_ids.insert(record.id);
            selected.push(record);
        }

        accepted.retain(|record| !selected_ids.contains(&record.id));
        if selected.len() < limit
            && let Some(mut state) = seed
        {
            for index in (1..accepted.len()).rev() {
                state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut value = state;
                value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                value ^= value >> 31;
                accepted.swap(index, (value % (index as u64 + 1)) as usize);
            }
        }
        selected.extend(accepted.into_iter().take(limit - selected.len()));
        selected.sort_unstable_by_key(|record| record.id);
        Self::from_selected(selected)
    }

    fn unique_accepted(records: &[FactorRecord]) -> impl Iterator<Item = &FactorRecord> {
        let mut seen = HashSet::new();
        records
            .iter()
            .filter(move |record| record.status == FactorStatus::Accepted && seen.insert(record.id))
    }

    fn from_selected<'a>(records: impl IntoIterator<Item = &'a FactorRecord>) -> Self {
        let mut library = Self::default();
        for record in records {
            let alias = format!("F{:03}", library.entries.len() + 1);
            library.id_to_alias.insert(record.id, alias.clone());
            library.alias_to_id.insert(alias.clone(), record.id);
            library.entries.push(AnonymizedFactor {
                alias,
                expr_toml: record.expr_toml.clone(),
            });
        }
        library
    }

    pub fn resolve_alias(&self, alias: &str) -> Option<i64> {
        self.alias_to_id.get(alias).copied()
    }

    pub fn alias_for_id(&self, id: i64) -> Option<&str> {
        self.id_to_alias.get(&id).map(String::as_str)
    }

    pub fn entries(&self) -> &[AnonymizedFactor] {
        &self.entries
    }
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
pub struct SanitizedFeedback {
    pub round: usize,
    pub items: Vec<SanitizedAttemptFeedback>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SanitizedAttemptFeedback {
    #[serde(
        serialize_with = "serialize_preview",
        deserialize_with = "deserialize_preview"
    )]
    pub expr_preview: String,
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
    Accepted {
        alias: String,
    },
    SyntaxOrTypeError {
        message: String,
    },
    ComplexityExceeded {
        reasons: Vec<String>,
    },
    DuplicateHash,
    QualityFailed {
        #[serde(deserialize_with = "deserialize_bucket")]
        coverage_bucket: BucketLabel,
        #[serde(deserialize_with = "deserialize_bucket")]
        stability_bucket: BucketLabel,
        failures: Vec<Gate1Failure>,
    },
    CorrelatedDuplicate {
        conflict_alias: Option<String>,
        #[serde(deserialize_with = "deserialize_bucket")]
        corr_bucket: BucketLabel,
    },
}

impl SanitizedAttemptFeedback {
    pub fn from_gate1(mut expr_preview: String, verdict: &Gate1Verdict) -> Self {
        expr_preview.truncate(preview(&expr_preview).len());
        Self {
            expr_preview,
            outcome: SanitizedOutcome::QualityFailed {
                coverage_bucket: bucket(verdict.coverage_ratio, 0.6, 0.9),
                stability_bucket: bucket(verdict.positive_period_ratio, 0.5, 0.85),
                failures: verdict.failures.clone(),
            },
        }
    }

    pub fn from_gate2_dup(
        mut expr_preview: String,
        conflict_alias: Option<String>,
        abs_corr: f64,
    ) -> Self {
        expr_preview.truncate(preview(&expr_preview).len());
        Self {
            expr_preview,
            outcome: SanitizedOutcome::CorrelatedDuplicate {
                conflict_alias,
                corr_bucket: bucket(abs_corr, 0.7, 0.85),
            },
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
        "high" => Ok("high"),
        value => Err(serde::de::Error::unknown_variant(
            value,
            &["low", "medium", "high"],
        )),
    }
}
