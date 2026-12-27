use qsuite_core::{CryptoInstrumentId, MarketDomain, TradeDate};
use qsuite_factor_types::eval::{
    EvalConfig, EvalTypeError, ExecPriceMode, NeutralizeMode, UniverseSpec,
};
pub use qsuite_factor_types::gate::*;
use qsuite_llm_client::{LlmConfig, LlmError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MineConfig {
    pub llm: LlmConfig,
    pub eval: MineEvalConfig,
    #[serde(default)]
    pub complexity_gate: ComplexityGateConfig,
    #[serde(default)]
    pub quality_gate: QualityGateConfig,
    #[serde(default, skip_serializing_if = "StyleGateConfig::is_empty")]
    pub style_gate: StyleGateConfig,
    #[serde(default)]
    pub window_probe: WindowProbeConfig,
    #[serde(default)]
    pub dedup_gate: DedupGateConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
}

macro_rules! section {
    ($name:ident, $section:literal, $($(#[$attr:meta])* $field:ident: $ty:ty = $value:expr $(=> |$input:ident| $valid:expr)?,)+) => {
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name { $( $(#[$attr])* pub $field: $ty,)* }
        impl $name {
            fn validate(&self) -> Result<(), LlmError> {
                $($(
                    let $input = &self.$field;
                    if !($valid) {
                        return Err(LlmError::Config(concat!($section, ".", stringify!($field)).into()));
                    }
                )?)*
                Ok(())
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self { $($field: $value,)* }
            }
        }
    };
}

section! { MineEvalConfig, "eval",
    start_date: String = String::new(),
    end_date: Option<String> = None,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    benchmark: Option<String> = None => |v| v.as_deref().is_none_or(|s| !s.trim().is_empty()),
    universe: String = "all-stock".into(),
    min_list_days: i32 = 60 => |v| *v >= 0,
    neutralize: Option<String> = Some("sector".into()),
    exec_price: String = "open".into(),
    #[serde(default)]
    fee_bps: f64 = 0.0 => |v| v.is_finite() && (0.0..=500.0).contains(v),
    truncation: f64 = 0.08 => |v| (0.0..=0.5).contains(v),
    decay: usize = 0 => |v| *v <= 60,
    booksize: f64 = 10_000_000.0 => |v| v.is_finite() && *v > 0.0,
    ic_horizon: usize = 1 => |v| (1..=60).contains(v),
}

section! { BudgetConfig, "budget",
    max_rounds: usize = 100 => |v| *v > 0,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_total_tokens: Option<u64> = None => |v| v.is_none_or(|n| n > 0),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_candidates: Option<usize> = None => |v| v.is_none_or(|n| n > 0),
}

/// Control-plane post-evaluation style exposure guardrails (never serialized over worker protocol).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StyleGateConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_vol: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_corr_size: Option<f64>,
}

impl StyleGateConfig {
    pub fn is_empty(&self) -> bool {
        self.min_corr_vol.is_none() && self.min_corr_size.is_none()
    }

    pub fn validate(&self) -> Result<(), LlmError> {
        if let Some(v) = self.min_corr_vol
            && (!v.is_finite() || !(-1.0..=1.0).contains(&v))
        {
            return Err(LlmError::Config("style_gate.min_corr_vol".into()));
        }
        if let Some(v) = self.min_corr_size
            && (!v.is_finite() || !(-1.0..=1.0).contains(&v))
        {
            return Err(LlmError::Config("style_gate.min_corr_size".into()));
        }
        Ok(())
    }
}

fn eval_err(err: EvalTypeError) -> LlmError {
    LlmError::ConfigValue(err.to_string())
}

impl MineEvalConfig {
    pub fn to_eval_config(&self) -> Result<EvalConfig, LlmError> {
        self.validate()?;
        let date = |value: &str, field: &str| {
            value
                .parse::<TradeDate>()
                .map_err(|_| LlmError::Config(field.into()))
        };
        let start = date(&self.start_date, "eval.start_date")?;
        let end = self.end_date.as_deref().map(|v| date(v, "eval.end_date"));
        let eval = EvalConfig {
            end: end.transpose()?,
            benchmark: self
                .benchmark
                .as_deref()
                .map(|s| {
                    s.parse::<qsuite_core::SecurityId>()
                        .map_err(|e| LlmError::Config(format!("eval.benchmark: {e}")))
                })
                .transpose()?,
            universe: self.universe.parse().map_err(eval_err)?,
            neutralize: self
                .neutralize
                .as_deref()
                .map(str::parse)
                .transpose()
                .map_err(eval_err)?,
            exec_price: self.exec_price.parse().map_err(eval_err)?,
            fee_bps: qsuite_factor_types::eval::validate_fee_bps(self.fee_bps).map_err(eval_err)?,
            min_list_days: self.min_list_days,
            truncation: self.truncation,
            decay: self.decay,
            booksize: self.booksize,
            ic_horizon: self.ic_horizon,
            ..EvalConfig::new(start)
        };
        if eval.end.is_some_and(|end| end < eval.start) {
            return Err(LlmError::Config("eval.end_date precedes start_date".into()));
        }
        if eval.universe == UniverseSpec::AllEtf
            && eval
                .neutralize
                .is_some_and(NeutralizeMode::requires_stock_universe)
        {
            return Err(LlmError::Config("eval.neutralize for all-etf".into()));
        }
        Ok(eval)
    }

    pub fn validate_for_market(&self, market: MarketDomain) -> Result<(), LlmError> {
        match market {
            MarketDomain::CnA => self.to_eval_config().map(|_| ()),
            MarketDomain::Crypto => {
                self.validate()?;
                let date = |value: &str, field: &str| {
                    value
                        .parse::<TradeDate>()
                        .map_err(|_| LlmError::Config(field.into()))
                };
                let start = date(&self.start_date, "eval.start_date")?;
                let end = self
                    .end_date
                    .as_deref()
                    .map(|v| date(v, "eval.end_date"))
                    .transpose()?;
                if end.is_some_and(|e| e < start) {
                    return Err(LlmError::Config("eval.end_date precedes start_date".into()));
                }
                self.universe
                    .trim()
                    .parse::<CryptoInstrumentId>()
                    .map_err(|e| LlmError::Config(format!("eval.universe: {e}")))?;
                if let Some(benchmark) = self.benchmark.as_deref() {
                    benchmark
                        .trim()
                        .parse::<CryptoInstrumentId>()
                        .map_err(|e| LlmError::Config(format!("eval.benchmark: {e}")))?;
                }
                if self.min_list_days != 0 {
                    return Err(LlmError::Config(
                        "eval.min_list_days must be 0 for crypto".into(),
                    ));
                }
                if let Some(neutralize) = self.neutralize.as_deref() {
                    let mode = neutralize.parse::<NeutralizeMode>().map_err(eval_err)?;
                    if mode != NeutralizeMode::None {
                        return Err(LlmError::Config(
                            "eval.neutralize must be 'none' for crypto".into(),
                        ));
                    }
                }
                self.exec_price.parse::<ExecPriceMode>().map_err(eval_err)?;
                Ok(())
            }
        }
    }
}

impl MineConfig {
    pub fn parse_toml(raw: &str) -> Result<Self, LlmError> {
        let config: Self = Self::deserialize_toml(raw)?;
        config.validate()?;
        Ok(config)
    }
    pub fn deserialize_toml(raw: &str) -> Result<Self, LlmError> {
        toml::from_str(raw).map_err(|e| LlmError::Config(e.message().to_owned()))
    }

    pub fn validate(&self) -> Result<(), LlmError> {
        self.validate_for_market(MarketDomain::CnA)
    }

    pub fn validate_for_market(&self, market: MarketDomain) -> Result<(), LlmError> {
        if self.llm.endpoint.trim().is_empty() {
            return Err(LlmError::Config("llm.endpoint".into()));
        }
        if self.llm.model.trim().is_empty() {
            return Err(LlmError::Config("llm.model".into()));
        }
        self.validate_parameters_for_market(market)
    }

    pub fn validate_parameters(&self) -> Result<(), LlmError> {
        self.validate_parameters_for_market(MarketDomain::CnA)
    }

    pub fn validate_parameters_for_market(&self, market: MarketDomain) -> Result<(), LlmError> {
        self.llm.validate()?;
        if !self.llm.exclude_field_groups.is_empty() {
            crate::normalize_field_groups(
                "llm.exclude_field_groups",
                &self.llm.exclude_field_groups,
            )
            .map_err(LlmError::Config)?;
        }
        self.eval.validate_for_market(market)?;
        self.complexity_gate
            .validate()
            .map_err(|field| LlmError::Config(field.into()))?;
        self.quality_gate
            .validate()
            .map_err(|field| LlmError::Config(field.into()))?;
        self.style_gate.validate()?;
        if market == MarketDomain::Crypto && !self.style_gate.is_empty() {
            return Err(LlmError::Config(
                "style_gate (min_corr_vol/min_corr_size) is not supported for crypto".into(),
            ));
        }
        if market == MarketDomain::CnA
            && crate::is_etf_universe(&self.eval.universe)
            && self.style_gate.min_corr_size.is_some()
        {
            return Err(LlmError::Config(
                "style_gate.min_corr_size is not supported for all-etf".into(),
            ));
        }
        self.window_probe
            .validate()
            .map_err(|field| LlmError::Config(field.into()))?;
        if self.window_probe.enabled && self.window_probe.grid.is_empty() {
            return Err(LlmError::Config("window_probe.grid".into()));
        }
        self.dedup_gate
            .validate()
            .map_err(|field| LlmError::Config(field.into()))?;
        if self.dedup_gate.coarse_margin > self.dedup_gate.max_abs_rank_corr {
            return Err(LlmError::Config("dedup_gate.coarse_margin".into()));
        }
        self.budget.validate()
    }

    pub fn config_hash(&self) -> String {
        let mut json = match serde_json::to_value(self) {
            Ok(val) => val,
            Err(_) => return format!("{:x}", Sha256::digest(b"unserializable-mining-config")),
        };
        if let Some(root) = json.as_object_mut() {
            if let Some(llm) = root
                .get_mut("llm")
                .and_then(serde_json::Value::as_object_mut)
            {
                llm.remove("api_key");
                let defaults = LlmConfig::default();
                if self.llm.crowded_library_limit == defaults.crowded_library_limit {
                    llm.remove("crowded_library_limit");
                }
                if self.llm.rejected_avoid_limit == defaults.rejected_avoid_limit {
                    llm.remove("rejected_avoid_limit");
                }
            }
            if self.window_probe == WindowProbeConfig::default() {
                root.remove("window_probe");
            }
        }
        json.sort_all_objects();
        format!("{:x}", Sha256::digest(json.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpgradeTomlOutcome {
    pub toml: String,
    pub changed: bool,
    pub renamed_sections: Vec<(String, String)>,
    pub removed_keys: Vec<String>,
}

fn rename_toml_section_strict(
    table: &mut toml::Table,
    old: &str,
    new: &str,
) -> Result<bool, String> {
    let Some(old_val) = table.remove(old) else {
        return Ok(false);
    };
    let Some(existing) = table.get_mut(new) else {
        table.insert(new.to_owned(), old_val);
        return Ok(true);
    };
    let (Some(old_tbl), Some(new_tbl)) = (old_val.as_table(), existing.as_table_mut()) else {
        if *existing != old_val {
            return Err(format!("conflicting synonym sections [{old}] and [{new}]"));
        }
        return Ok(true);
    };
    for (k, v) in old_tbl {
        match new_tbl.get(k) {
            Some(cur) if cur != v => {
                return Err(format!(
                    "conflicting synonym field [{old}].{k} vs [{new}].{k}"
                ));
            }
            Some(_) => {}
            None => {
                new_tbl.insert(k.clone(), v.clone());
            }
        }
    }
    Ok(true)
}

pub fn check_legacy_mining_toml_keys(table: &toml::Table) -> Result<(), String> {
    for (old, new) in [
        ("gate0_complexity", "complexity_gate"),
        ("gate1_quality", "quality_gate"),
        ("gate2_dedup", "dedup_gate"),
    ] {
        if table.contains_key(old) {
            return Err(format!(
                "legacy section [{old}] has been replaced by [{new}]"
            ));
        }
    }
    for (section, keys) in [
        ("budget", &["max_accepted", "patience_rounds"][..]),
        ("llm", &["max_repairs", "library_sample_limit"][..]),
    ] {
        if let Some(tbl) = table.get(section).and_then(toml::Value::as_table) {
            for key in keys {
                if tbl.contains_key(*key) {
                    return Err(format!("field [{section}].{key} has been removed"));
                }
            }
        }
    }
    Ok(())
}

pub fn upgrade_mining_toml(raw: &str) -> Result<UpgradeTomlOutcome, String> {
    let mut table: toml::Table =
        toml::from_str(raw).map_err(|e| format!("invalid mining TOML: {}", e.message()))?;
    let mut renamed_sections = Vec::new();
    let mut removed_keys = Vec::new();
    for (old, new) in [
        ("gate0_complexity", "complexity_gate"),
        ("gate1_quality", "quality_gate"),
        ("gate2_dedup", "dedup_gate"),
    ] {
        if rename_toml_section_strict(&mut table, old, new)? {
            renamed_sections.push((old.to_owned(), new.to_owned()));
        }
    }
    for (section, keys) in [
        ("budget", &["max_accepted", "patience_rounds"][..]),
        ("llm", &["max_repairs", "library_sample_limit"][..]),
    ] {
        if let Some(tbl) = table.get_mut(section).and_then(toml::Value::as_table_mut) {
            for key in keys {
                if tbl.remove(*key).is_some() {
                    removed_keys.push(format!("{section}.{key}"));
                }
            }
        }
    }
    let changed = !renamed_sections.is_empty() || !removed_keys.is_empty();
    let upgraded_toml = if changed {
        toml::to_string(&table).map_err(|e| format!("failed to serialize upgraded TOML: {e}"))?
    } else {
        raw.to_owned()
    };
    Ok(UpgradeTomlOutcome {
        toml: upgraded_toml,
        changed,
        renamed_sections,
        removed_keys,
    })
}

pub fn redact_mining_toml(raw: &str) -> String {
    let Ok(mut table) = toml::from_str::<toml::Table>(raw) else {
        return "[unparseable-toml]".into();
    };
    if let Some(llm) = table.get_mut("llm").and_then(toml::Value::as_table_mut) {
        llm.remove("api_key");
    }
    toml::to_string(&table).unwrap_or_else(|_| "[unserializable-toml]".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_mining_toml_merge_conflict_and_redaction() {
        let merged = upgrade_mining_toml(
            "[gate0_complexity]\nmax_ast_nodes = 40\nmax_ast_depth = 8\n\
             [complexity_gate]\nmax_ast_nodes = 40\nmax_params = 4\n\
             [budget]\nmax_rounds = 10\nmax_accepted = 2\n\
             [llm]\napi_key = \"k\"\nmax_repairs = 1\n",
        )
        .unwrap();
        assert!(merged.changed);
        assert!(merged.toml.contains("max_ast_depth = 8"));
        assert!(merged.toml.contains("max_params = 4"));
        assert_eq!(merged.removed_keys.len(), 2);

        let unchanged = upgrade_mining_toml("[quality_gate]\nmin_ir = 0.8\n").unwrap();
        assert!(!unchanged.changed);
        assert!(
            upgrade_mining_toml("[gate1_quality]\nmin_ir = 0.8\n[quality_gate]\nmin_ir = 0.9\n")
                .is_err()
        );
        assert!(upgrade_mining_toml("gate1_quality = 1\n[quality_gate]\nmin_ir = 0.9\n").is_err());

        let bad_key: toml::Table = toml::from_str("[budget]\nmax_accepted = 1\n").unwrap();
        assert!(check_legacy_mining_toml_keys(&bad_key).is_err());
        let bad_sec: toml::Table = toml::from_str("[gate1_quality]\nmin_ir = 0.8\n").unwrap();
        assert!(check_legacy_mining_toml_keys(&bad_sec).is_err());

        assert_eq!(redact_mining_toml("bad = [toml"), "[unparseable-toml]");
        let redacted = redact_mining_toml("[llm]\napi_key = \"secret\"\nmodel = \"m\"\n");
        assert!(!redacted.contains("secret"));
        assert!(redacted.contains("model = \"m\""));
    }
}
