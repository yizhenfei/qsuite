use crate::LlmError;
use qsuite_core::TradeDate;
use qsuite_eval::{EvalConfig, NeutralizeMode, UniverseSpec};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MineConfig {
    pub llm: LlmConfig,
    pub eval: MineEvalConfig,
    #[serde(default, alias = "gate0_complexity")]
    pub complexity_gate: ComplexityGateConfig,
    #[serde(default, alias = "gate1_quality")]
    pub quality_gate: QualityGateConfig,
    #[serde(default)]
    pub window_probe: WindowProbeConfig,
    #[serde(default, alias = "gate2_dedup")]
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

fn default_protocol() -> String {
    "openai_compat".into()
}
fn is_default_protocol(v: &str) -> bool {
    v == "openai_compat"
}

section! { LlmConfig, "llm",
    #[serde(default = "default_protocol", skip_serializing_if = "is_default_protocol")]
    protocol: String = default_protocol() => |v| matches!(v.as_str(), "openai_compat" | "codex_cli"),
    endpoint: String = String::new(),
    model: String = String::new(),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    api_key: Option<String> = None,
    api_key_env: String = "QSUITE_DEEPSEEK_APIKEY".into(),
    #[serde(default, skip_serializing_if = "Option::is_none")]
    temperature: Option<f64> = Some(0.7) => |v| v.is_none_or(|t| (0.0..=2.0).contains(&t)),
    supports_json_object: bool = true,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reasoning_effort: Option<String> = None => |v| v.as_deref().is_none_or(|s| !s.trim().is_empty()),
    max_tokens: Option<u32> = Some(24_576) => |v| v.is_none_or(|n| n > 0),
    timeout_secs: u64 = 300 => |v| *v > 0,
    max_retries: usize = 3,
    batch_size: usize = 8 => |v| *v > 0,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    extra_prompt: Option<String> = None,
    max_repairs: usize = 2,
    exclude_market_specific_fields: bool = true,
    library_sample_limit: usize = 40,
    rejected_avoid_limit: usize = 36,
    crowded_library_limit: usize = 12,
    feedback_window_rounds: usize = 3,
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
    truncation: f64 = 0.08 => |v| (0.0..=0.5).contains(v),
    decay: usize = 0 => |v| *v <= 60,
    booksize: f64 = 10_000_000.0 => |v| v.is_finite() && *v > 0.0,
    ic_horizon: usize = 1 => |v| (1..=60).contains(v),
}

section! { ComplexityGateConfig, "complexity_gate",
    max_ast_nodes: usize = 64 => |v| *v > 0,
    max_ast_depth: usize = 10 => |v| *v > 0,
    max_params: usize = 6,
}

section! { QualityGateConfig, "quality_gate",
    auto_flip_sign: bool = true,
    min_coverage_ratio: f64 = 0.70 => |v| (0.0..=1.0).contains(v),
    min_ic_periods: usize = 200,
    max_limit_up_blocked_ratio: f64 = 0.05 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_mean: f64 = 0.015 => |v| (0.0..=1.0).contains(v),
    min_rank_ic_ann_ir: f64 = 1.00 => |v| v.is_finite(),
    min_rank_ic_t_stat: f64 = 2.00 => |v| v.is_finite(),
    min_monotonicity_corr: f64 = 0.70 => |v| (-1.0..=1.0).contains(v),
    min_ir: f64 = 0.80 => |v| v.is_finite(),
    min_fitness: f64 = 0.25 => |v| v.is_finite(),
    min_margin_bps: f64 = 2.0 => |v| v.is_finite(),
    max_two_sided_turnover: Option<f64> = Some(1.20) => |v| v.is_none_or(nonnegative),
    min_positive_year_ratio: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    max_single_year_pnl_share: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
}

section! { WindowProbeConfig, "window_probe",
    enabled: bool = true,
    grid: Vec<i64> = vec![5, 20, 60, 120, 250] => |grid| grid.iter().all(|w| (1..=252).contains(w)),
    require_neighbor_support: bool = true,
}

impl WindowProbeConfig {
    pub fn normalized_grid(&self) -> Vec<i64> {
        let mut grid = self.grid.clone();
        grid.sort_unstable();
        grid.dedup();
        grid
    }
}

section! { DedupGateConfig, "dedup_gate",
    max_abs_rank_corr: f64 = 0.60 => |v| (0.0..=1.0).contains(v),
    coarse_margin: f64 = 0.10 => |v| (0.0..=1.0).contains(v),
    sample_days: usize = 60 => |v| *v > 0,
    low_coverage_fallback: f64 = 0.50 => |v| (0.0..=1.0).contains(v),
    allow_replace: bool = false,
    replace_min_fitness_gain: f64 = 0.20 => |v| nonnegative(*v),
    replace_max_turnover_ratio: f64 = 1.10 => |v| nonnegative(*v),
}

section! { BudgetConfig, "budget",
    max_rounds: usize = 100 => |v| *v > 0,
    max_accepted: usize = 20,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_total_tokens: Option<u64> = None => |v| v.is_none_or(|n| n > 0),
    patience_rounds: usize = 5,
}

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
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
            universe: self.universe.parse()?,
            neutralize: self.neutralize.as_deref().map(str::parse).transpose()?,
            exec_price: self.exec_price.parse()?,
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
            && matches!(
                eval.neutralize,
                Some(NeutralizeMode::Sector | NeutralizeMode::Industry)
            )
        {
            return Err(LlmError::Config("eval.neutralize for all-etf".into()));
        }
        Ok(eval)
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
        if self.llm.endpoint.trim().is_empty() {
            return Err(LlmError::Config("llm.endpoint".into()));
        }
        if self.llm.model.trim().is_empty() {
            return Err(LlmError::Config("llm.model".into()));
        }
        if self.llm.protocol == "openai_compat"
            && self.llm.api_key_env.trim().is_empty()
            && self
                .llm
                .api_key
                .as_ref()
                .is_none_or(|key| key.trim().is_empty())
        {
            return Err(LlmError::Config("llm.api_key_env".into()));
        }
        self.validate_parameters()
    }

    pub fn validate_parameters(&self) -> Result<(), LlmError> {
        self.llm.validate()?;
        self.eval.to_eval_config()?;
        self.complexity_gate.validate()?;
        self.quality_gate.validate()?;
        self.window_probe.validate()?;
        if self.window_probe.enabled && self.window_probe.grid.is_empty() {
            return Err(LlmError::Config("window_probe.grid".into()));
        }
        self.dedup_gate.validate()?;
        if self.dedup_gate.coarse_margin > self.dedup_gate.max_abs_rank_corr {
            return Err(LlmError::Config("dedup_gate.coarse_margin".into()));
        }
        self.budget.validate()
    }
    pub fn config_hash(&self) -> String {
        let mut json = serde_json::to_value(self).expect("serializable mining config");
        if let Some(llm) = json["llm"].as_object_mut() {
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
            json.as_object_mut().unwrap().remove("window_probe");
        }
        json.sort_all_objects();
        format!("{:x}", Sha256::digest(json.to_string()))
    }
}
