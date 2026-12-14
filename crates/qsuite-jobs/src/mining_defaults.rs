use crate::{JobsError, Result};
use qsuite_factor_types::mining::{MineConfig, MineEvalConfig};
use qsuite_llm_client::LlmConfig;
use serde::{Deserialize, Serialize};
use toml::{Table, Value};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MiningDefaults {
    pub config_toml: String,
    pub window_secs: u64,
}

const LLM_FIELDS: &[&str] = &[
    "temperature",
    "max_tokens",
    "timeout_secs",
    "max_retries",
    "batch_size",
    "max_repairs",
    "exclude_market_specific_fields",
    "library_sample_limit",
    "rejected_avoid_limit",
    "crowded_library_limit",
    "feedback_window_rounds",
];

impl MiningDefaults {
    pub fn factory() -> Result<Self> {
        let config = MineConfig {
            llm: LlmConfig::default(),
            eval: MineEvalConfig {
                start_date: "2020-01-01".into(),
                end_date: Some("2024-12-31".into()),
                ..Default::default()
            },
            complexity_gate: Default::default(),
            quality_gate: Default::default(),
            window_probe: Default::default(),
            dedup_gate: Default::default(),
            budget: Default::default(),
        };
        Self::from_config(config, crate::store::default_window_secs())
    }

    fn from_config(config: MineConfig, window_secs: u64) -> Result<Self> {
        let mut table = Table::try_from(config).map_err(|e| JobsError::Invalid(e.to_string()))?;
        table
            .get_mut("llm")
            .and_then(Value::as_table_mut)
            .expect("serialized llm")
            .retain(|key, _| LLM_FIELDS.contains(&key));
        let config_toml = toml::to_string(&table).map_err(|e| JobsError::Invalid(e.to_string()))?;
        Ok(Self {
            config_toml,
            window_secs,
        })
    }

    pub(crate) fn normalized(self) -> Result<Self> {
        if self.window_secs == 0
            || self.window_secs > i64::MAX as u64
            || !self.window_secs.is_multiple_of(60)
        {
            return Err(JobsError::Invalid(
                "window_secs must be a positive whole number of minutes".into(),
            ));
        }
        let table: Table = toml::from_str(&self.config_toml)
            .map_err(|e| JobsError::Invalid(e.message().into()))?;
        let llm = table
            .get("llm")
            .and_then(Value::as_table)
            .ok_or_else(|| JobsError::Invalid("missing [llm]".into()))?;
        if llm.keys().any(|key| !LLM_FIELDS.contains(&key.as_str())) {
            return Err(JobsError::Invalid(
                "unsupported field in mining defaults [llm]".into(),
            ));
        }
        let mut config: MineConfig = table
            .try_into()
            .map_err(|e: toml::de::Error| JobsError::Invalid(e.message().into()))?;
        config.llm.temperature = config.llm.temperature.or(LlmConfig::default().temperature);
        if config.llm.batch_size > 128 {
            return Err(JobsError::Invalid("llm.batch_size must be 1..=128".into()));
        }
        config
            .validate_parameters()
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        Self::from_config(config, self.window_secs)
    }

    pub(crate) fn fill_missing(&self, task: &mut Table) -> Result<()> {
        for (legacy, current) in [
            ("gate0_complexity", "complexity_gate"),
            ("gate1_quality", "quality_gate"),
            ("gate2_dedup", "dedup_gate"),
        ] {
            if let Some(value) = task.remove(legacy)
                && task.insert(current.into(), value).is_some()
            {
                return Err(JobsError::Invalid(format!("duplicate section {current}")));
            }
        }
        let defaults: Table = toml::from_str(&self.config_toml)
            .map_err(|_| JobsError::Invalid("invalid stored mining defaults".into()))?;
        for (name, values) in defaults {
            let section = task
                .entry(&name)
                .or_insert_with(|| Value::Table(Table::new()))
                .as_table_mut()
                .ok_or_else(|| JobsError::Invalid(format!("expected [{name}]")))?;
            let Value::Table(fields) = values else {
                return Err(JobsError::Invalid("invalid stored mining section".into()));
            };
            for (key, value) in fields {
                section.entry(key).or_insert(value);
            }
            if name == "eval" && section.get("end_date").and_then(Value::as_str) == Some("") {
                section.remove("end_date");
            }
            if name == "budget"
                && section.get("max_total_tokens").and_then(Value::as_integer) == Some(0)
            {
                section.remove("max_total_tokens");
            }
        }
        Ok(())
    }
}
