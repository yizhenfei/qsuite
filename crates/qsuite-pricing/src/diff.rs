use crate::ModelPriceSchedule;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PricingDiffItem {
    pub model: String,
    pub change_kind: String,
    pub field: String,
    pub old_value: String,
    pub new_value: String,
}

pub fn diff_schedules(
    current: &[ModelPriceSchedule],
    candidate: &[ModelPriceSchedule],
) -> Vec<PricingDiffItem> {
    fn keyed(schedules: &[ModelPriceSchedule]) -> BTreeMap<&str, Value> {
        schedules
            .iter()
            .map(|schedule| {
                (
                    schedule.model.as_str(),
                    serde_json::to_value(schedule.canonicalize())
                        .expect("serializable pricing schedule"),
                )
            })
            .collect()
    }
    let current = keyed(current);
    let candidate = keyed(candidate);
    let models: BTreeSet<_> = current.keys().chain(candidate.keys()).copied().collect();
    let mut result = Vec::new();
    for model in models {
        match (current.get(model), candidate.get(model)) {
            (Some(old), Some(new)) => compare(model, "", old, new, &mut result),
            (old, new) => result.push(PricingDiffItem {
                model: model.into(),
                change_kind: if old.is_some() { "removed" } else { "added" }.into(),
                field: "model".into(),
                old_value: old.map(display).unwrap_or_default(),
                new_value: new.map(display).unwrap_or_default(),
            }),
        }
    }
    result
}

fn display(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

fn compare(model: &str, path: &str, old: &Value, new: &Value, result: &mut Vec<PricingDiffItem>) {
    if old == new {
        return;
    }
    match (old, new) {
        (Value::Object(old), Value::Object(new)) => {
            for (key, old_value) in old {
                let path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                compare(model, &path, old_value, &new[key], result);
            }
        }
        (Value::Array(old), Value::Array(new)) if old.len() == new.len() => {
            for (index, (old, new)) in old.iter().zip(new).enumerate() {
                compare(model, &format!("{path}[{index}]"), old, new, result);
            }
        }
        _ => result.push(PricingDiffItem {
            model: model.into(),
            change_kind: "changed".into(),
            field: path.into(),
            old_value: display(old),
            new_value: display(new),
        }),
    }
}
