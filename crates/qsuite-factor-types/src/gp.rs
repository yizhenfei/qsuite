use crate::gate::{DedupGateConfig, QualityGateConfig, StyleGateConfig, WindowProbeConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::str::FromStr;

macro_rules! gp_enum {
    ($name:ident, $($variant:ident => $label:literal),+ $(,)?) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            pub const ALL: &[Self] = &[$(Self::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $label),+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = String;

            fn from_str(raw: &str) -> Result<Self, Self::Err> {
                match raw {
                    $($label => Ok(Self::$variant),)+
                    _ => Err(format!("invalid {}: {raw}", stringify!($name))),
                }
            }
        }
    };
}

gp_enum!(
    GpSeedMode,
    Random => "random",
    Hybrid => "hybrid",
    SeedOnly => "seed_only",
);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GpSeedSource {
    #[serde(alias = "range_accepted")]
    ArenaAccepted,
    Explicit,
}

impl GpSeedSource {
    pub const ALL: &[Self] = &[Self::ArenaAccepted, Self::Explicit];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ArenaAccepted => "arena_accepted",
            Self::Explicit => "explicit",
        }
    }
}

impl fmt::Display for GpSeedSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GpSeedSource {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "arena_accepted" | "range_accepted" => Ok(Self::ArenaAccepted),
            "explicit" => Ok(Self::Explicit),
            _ => Err(format!("invalid GpSeedSource: {raw}")),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GpFieldGroup {
    #[serde(alias = "ohlcv")]
    PriceVolume,
    #[serde(alias = "cap_valuation")]
    DailyBasic,
    MoneyFlow,
    MarginTrading,
    #[serde(alias = "fundamental")]
    FinancialReport,
    #[serde(alias = "event")]
    Events,
    Intraday,
    Ownership,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct GpFieldGroupContract {
    pub canonical: &'static str,
    pub aliases: &'static [&'static str],
    pub resolved_groups: &'static [&'static str],
}

pub const GP_SUPPORTED_CANONICAL_FIELD_GROUPS: &[&str] = &[
    "ohlcv",
    "cap_valuation",
    "flow_margin",
    "fundamental",
    "event",
    "intraday",
    "ownership",
];

pub const GP_LEGACY_FIELD_GROUP_ALIASES: &[&str] = &[
    "price_volume",
    "daily_basic",
    "money_flow",
    "margin_trading",
    "financial_report",
    "events",
    "intraday",
    "ownership",
];

pub const GP_FIELD_GROUP_CONTRACTS: &[GpFieldGroupContract] = &[
    GpFieldGroupContract {
        canonical: "ohlcv",
        aliases: &["price_volume"],
        resolved_groups: &["price_volume"],
    },
    GpFieldGroupContract {
        canonical: "cap_valuation",
        aliases: &["daily_basic"],
        resolved_groups: &["daily_basic"],
    },
    GpFieldGroupContract {
        canonical: "flow_margin",
        aliases: &["money_flow", "margin_trading"],
        resolved_groups: &["money_flow", "margin_trading"],
    },
    GpFieldGroupContract {
        canonical: "fundamental",
        aliases: &["financial_report"],
        resolved_groups: &["financial_report"],
    },
    GpFieldGroupContract {
        canonical: "event",
        aliases: &["events"],
        resolved_groups: &["events"],
    },
    GpFieldGroupContract {
        canonical: "intraday",
        aliases: &[],
        resolved_groups: &["intraday"],
    },
    GpFieldGroupContract {
        canonical: "ownership",
        aliases: &[],
        resolved_groups: &["ownership"],
    },
];

impl GpFieldGroup {
    pub const ALL: &[Self] = &[
        Self::PriceVolume,
        Self::DailyBasic,
        Self::MoneyFlow,
        Self::MarginTrading,
        Self::FinancialReport,
        Self::Events,
        Self::Intraday,
        Self::Ownership,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PriceVolume => "price_volume",
            Self::DailyBasic => "daily_basic",
            Self::MoneyFlow => "money_flow",
            Self::MarginTrading => "margin_trading",
            Self::FinancialReport => "financial_report",
            Self::Events => "events",
            Self::Intraday => "intraday",
            Self::Ownership => "ownership",
        }
    }

    /// Resolves either a canonical `capabilities.factor_dsl` `FieldGroup` name or a legacy
    /// `GpFieldGroup` alias into one or more concrete GP field groups.
    pub fn resolve_input(raw: &str) -> Option<&'static [Self]> {
        match raw.trim() {
            "ohlcv" | "price_volume" => Some(&[Self::PriceVolume]),
            "cap_valuation" | "daily_basic" => Some(&[Self::DailyBasic]),
            "flow_margin" => Some(&[Self::MoneyFlow, Self::MarginTrading]),
            "money_flow" => Some(&[Self::MoneyFlow]),
            "margin_trading" => Some(&[Self::MarginTrading]),
            "fundamental" | "financial_report" => Some(&[Self::FinancialReport]),
            "event" | "events" => Some(&[Self::Events]),
            "intraday" => Some(&[Self::Intraday]),
            "ownership" => Some(&[Self::Ownership]),
            _ => None,
        }
    }
}

impl fmt::Display for GpFieldGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GpFieldGroup {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "price_volume" | "ohlcv" => Ok(Self::PriceVolume),
            "daily_basic" | "cap_valuation" => Ok(Self::DailyBasic),
            "money_flow" => Ok(Self::MoneyFlow),
            "margin_trading" => Ok(Self::MarginTrading),
            "financial_report" | "fundamental" => Ok(Self::FinancialReport),
            "events" | "event" => Ok(Self::Events),
            "intraday" => Ok(Self::Intraday),
            "ownership" => Ok(Self::Ownership),
            _ => Err(format!("invalid GpFieldGroup: {raw}")),
        }
    }
}

gp_enum!(
    GpEliteOutcome,
    ValFailed => "val_failed",
    HashDup => "hash_dup",
    WindowProbeFailed => "window_probe_failed",
    Gate1Failed => "gate1_failed",
    Gate2Dup => "gate2_dup",
    QuotaExceeded => "quota_exceeded",
    Accepted => "accepted",
    EvalFailed => "eval_failed",
);

gp_enum!(
    GpStage,
    GpSeeding => "gp_seeding",
    GpEvolving => "gp_evolving",
    GpScreening => "gp_screening",
    GpFinalizing => "gp_finalizing",
);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GpSeedConfig {
    pub mode: GpSeedMode,
    pub source: GpSeedSource,
    pub seed_factor_ids: Vec<i64>,
    pub seed_ratio: f64,
    pub building_block_prob: f64,
}

impl Default for GpSeedConfig {
    fn default() -> Self {
        Self {
            mode: GpSeedMode::Hybrid,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.30,
            building_block_prob: 0.40,
        }
    }
}

impl GpSeedConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.seed_ratio.is_finite() || !(0.0..=1.0).contains(&self.seed_ratio) {
            return Err("seed.seed_ratio must be finite in [0.0, 1.0]".into());
        }
        if !self.building_block_prob.is_finite() || !(0.0..=1.0).contains(&self.building_block_prob)
        {
            return Err("seed.building_block_prob must be finite in [0.0, 1.0]".into());
        }
        if self.mode != GpSeedMode::Random
            && self.source == GpSeedSource::Explicit
            && self.seed_factor_ids.is_empty()
        {
            return Err("seed.seed_factor_ids must be non-empty when source = explicit".into());
        }
        if self.seed_factor_ids.iter().any(|&id| id <= 0) {
            return Err("seed.seed_factor_ids entries must be positive".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct GpSpaceConfig {
    pub field_groups: Vec<GpFieldGroup>,
    pub window_grid: Vec<i64>,
    pub constants: Vec<f64>,
    pub max_ast_depth: usize,
    pub max_ast_nodes: usize,
    pub min_ast_nodes: usize,
    #[serde(skip)]
    rejected_field_groups: Vec<String>,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawGpSpaceConfig {
    field_groups: Vec<String>,
    window_grid: Vec<i64>,
    constants: Vec<f64>,
    max_ast_depth: usize,
    max_ast_nodes: usize,
    min_ast_nodes: usize,
}

impl Default for RawGpSpaceConfig {
    fn default() -> Self {
        let def = GpSpaceConfig::default();
        Self {
            field_groups: def
                .field_groups
                .into_iter()
                .map(|g| g.as_str().to_owned())
                .collect(),
            window_grid: def.window_grid,
            constants: def.constants,
            max_ast_depth: def.max_ast_depth,
            max_ast_nodes: def.max_ast_nodes,
            min_ast_nodes: def.min_ast_nodes,
        }
    }
}

impl<'de> Deserialize<'de> for GpSpaceConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = RawGpSpaceConfig::deserialize(deserializer)?;
        let mut field_groups = Vec::new();
        let mut rejected_field_groups = Vec::new();
        for token in raw.field_groups {
            let trimmed = token.trim();
            if let Some(resolved) = GpFieldGroup::resolve_input(trimmed) {
                for &g in resolved {
                    if !field_groups.contains(&g) {
                        field_groups.push(g);
                    }
                }
            } else {
                let bad = if trimmed.is_empty() {
                    token
                } else {
                    trimmed.to_owned()
                };
                if !rejected_field_groups.contains(&bad) {
                    rejected_field_groups.push(bad);
                }
            }
        }
        Ok(Self {
            field_groups,
            window_grid: raw.window_grid,
            constants: raw.constants,
            max_ast_depth: raw.max_ast_depth,
            max_ast_nodes: raw.max_ast_nodes,
            min_ast_nodes: raw.min_ast_nodes,
            rejected_field_groups,
        })
    }
}

impl Default for GpSpaceConfig {
    fn default() -> Self {
        Self {
            field_groups: vec![GpFieldGroup::PriceVolume],
            window_grid: vec![5, 10, 20, 60, 120],
            constants: vec![-1.0, 0.0, 0.5, 1.0, 2.0],
            max_ast_depth: 5,
            max_ast_nodes: 20,
            min_ast_nodes: 3,
            rejected_field_groups: Vec::new(),
        }
    }
}

impl GpSpaceConfig {
    pub fn normalized_windows(&self) -> Vec<i64> {
        let mut windows = self.window_grid.clone();
        windows.sort_unstable();
        windows.dedup();
        windows
    }

    pub fn validate(&self) -> Result<(), String> {
        if !self.rejected_field_groups.is_empty() {
            return Err(format!(
                "unsupported GP space.field_groups: {:?}; supported canonical field_groups: [{}]; legacy aliases: [{}]",
                self.rejected_field_groups,
                GP_SUPPORTED_CANONICAL_FIELD_GROUPS.join(", "),
                GP_LEGACY_FIELD_GROUP_ALIASES.join(", "),
            ));
        }
        if self.field_groups.is_empty() {
            return Err("space.field_groups must not be empty".into());
        }
        if self.window_grid.is_empty() || self.window_grid.iter().any(|&w| !(1..=252).contains(&w))
        {
            return Err("space.window_grid must be non-empty with values in 1..=252".into());
        }
        if self.constants.iter().any(|c| !c.is_finite()) {
            return Err("space.constants must contain only finite numbers".into());
        }
        if !(2..=7).contains(&self.max_ast_depth) {
            return Err("space.max_ast_depth must be in 2..=7".into());
        }
        if !(5..=40).contains(&self.max_ast_nodes) {
            return Err("space.max_ast_nodes must be in 5..=40".into());
        }
        if self.min_ast_nodes < 1 || self.min_ast_nodes > self.max_ast_nodes {
            return Err("space.min_ast_nodes must be in 1..=max_ast_nodes".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GpEvolutionConfig {
    pub population_size: usize,
    pub generations: usize,
    pub rng_seed: u64,
    pub elitism_count: usize,
    pub tournament_size: usize,
    pub parsimony_prob: f64,
    pub crossover_prob: f64,
    pub subtree_mut_prob: f64,
    pub point_mut_prob: f64,
    pub hoist_mut_prob: f64,
    pub max_per_skeleton: usize,
    pub max_accepted: usize,
}

impl Default for GpEvolutionConfig {
    fn default() -> Self {
        Self {
            population_size: 200,
            generations: 30,
            rng_seed: 42,
            elitism_count: 10,
            tournament_size: 5,
            parsimony_prob: 0.70,
            crossover_prob: 0.65,
            subtree_mut_prob: 0.15,
            point_mut_prob: 0.12,
            hoist_mut_prob: 0.08,
            max_per_skeleton: 2,
            max_accepted: 15,
        }
    }
}

impl GpEvolutionConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.population_size < 10 {
            return Err("evolution.population_size must be >= 10".into());
        }
        if self.generations < 1 {
            return Err("evolution.generations must be >= 1".into());
        }
        if self.elitism_count >= self.population_size {
            return Err("evolution.elitism_count must be < population_size".into());
        }
        if self.tournament_size < 2 {
            return Err("evolution.tournament_size must be >= 2".into());
        }
        if !self.parsimony_prob.is_finite() || !(0.0..=1.0).contains(&self.parsimony_prob) {
            return Err("evolution.parsimony_prob must be finite in [0.0, 1.0]".into());
        }
        let probs = [
            self.crossover_prob,
            self.subtree_mut_prob,
            self.point_mut_prob,
            self.hoist_mut_prob,
        ];
        if probs.iter().any(|p| !p.is_finite() || *p < 0.0) {
            return Err("evolution operator probabilities must be finite and >= 0.0".into());
        }
        if probs.iter().sum::<f64>() <= 0.0 {
            return Err("evolution operator probabilities sum must be > 0.0".into());
        }
        if self.max_per_skeleton < 1 {
            return Err("evolution.max_per_skeleton must be >= 1".into());
        }
        if self.max_accepted < 1 {
            return Err("evolution.max_accepted must be >= 1".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GpSplitConfig {
    pub evo_train_ratio: f64,
    pub min_val_icir_ratio: f64,
    pub min_val_icir: f64,
}

impl Default for GpSplitConfig {
    fn default() -> Self {
        Self {
            evo_train_ratio: 0.70,
            min_val_icir_ratio: 0.40,
            min_val_icir: 0.50,
        }
    }
}

impl GpSplitConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.evo_train_ratio.is_finite() || !(0.50..=0.85).contains(&self.evo_train_ratio) {
            return Err("split.evo_train_ratio must be finite in [0.50, 0.85]".into());
        }
        if !self.min_val_icir_ratio.is_finite() || self.min_val_icir_ratio < 0.0 {
            return Err("split.min_val_icir_ratio must be finite and >= 0.0".into());
        }
        if !self.min_val_icir.is_finite() || self.min_val_icir < 0.0 {
            return Err("split.min_val_icir must be finite and >= 0.0".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GpFitnessConfig {
    pub min_coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub min_ic_periods: usize,
    pub min_rank_autocorr: f64,
    pub turnover_target: f64,
    pub turnover_penalty: f64,
    pub corr_threshold: f64,
    pub corr_penalty: f64,
    pub size_free_nodes: usize,
    pub size_penalty: f64,
}

impl Default for GpFitnessConfig {
    fn default() -> Self {
        Self {
            min_coverage_ratio: 0.70,
            max_tie_ratio: 0.30,
            min_ic_periods: 120,
            min_rank_autocorr: 0.35,
            turnover_target: 0.75,
            turnover_penalty: 0.50,
            corr_threshold: 0.50,
            corr_penalty: 0.85,
            size_free_nodes: 10,
            size_penalty: 0.03,
        }
    }
}

impl GpFitnessConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.min_coverage_ratio.is_finite() || !(0.0..=1.0).contains(&self.min_coverage_ratio) {
            return Err("fitness.min_coverage_ratio must be finite in [0.0, 1.0]".into());
        }
        if !self.max_tie_ratio.is_finite() || !(0.0..=1.0).contains(&self.max_tie_ratio) {
            return Err("fitness.max_tie_ratio must be finite in [0.0, 1.0]".into());
        }
        if !self.min_rank_autocorr.is_finite() || !(-1.0..=1.0).contains(&self.min_rank_autocorr) {
            return Err("fitness.min_rank_autocorr must be finite in [-1.0, 1.0]".into());
        }
        if !self.turnover_target.is_finite() || !(-1.0..=1.0).contains(&self.turnover_target) {
            return Err("fitness.turnover_target must be finite in [-1.0, 1.0]".into());
        }
        if !self.turnover_penalty.is_finite() || !(0.0..=1.0).contains(&self.turnover_penalty) {
            return Err("fitness.turnover_penalty must be finite in [0.0, 1.0]".into());
        }
        if !self.corr_threshold.is_finite() || !(0.0..1.0).contains(&self.corr_threshold) {
            return Err("fitness.corr_threshold must be finite in [0.0, 1.0)".into());
        }
        if !self.corr_penalty.is_finite() || !(0.0..=1.0).contains(&self.corr_penalty) {
            return Err("fitness.corr_penalty must be finite in [0.0, 1.0]".into());
        }
        if !self.size_penalty.is_finite() || self.size_penalty < 0.0 {
            return Err("fitness.size_penalty must be finite and >= 0.0".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct GpMineConfig {
    pub name: String,
    pub seed: GpSeedConfig,
    pub space: GpSpaceConfig,
    pub evolution: GpEvolutionConfig,
    pub split: GpSplitConfig,
    pub fitness: GpFitnessConfig,
    #[serde(default = "WindowProbeConfig::default_gp")]
    pub window_probe: WindowProbeConfig,
    pub quality_gate: QualityGateConfig,
    #[serde(default, skip_serializing_if = "StyleGateConfig::is_empty")]
    pub style_gate: StyleGateConfig,
    pub dedup_gate: DedupGateConfig,
}

impl Default for GpMineConfig {
    fn default() -> Self {
        Self {
            name: String::new(),
            seed: GpSeedConfig::default(),
            space: GpSpaceConfig::default(),
            evolution: GpEvolutionConfig::default(),
            split: GpSplitConfig::default(),
            fitness: GpFitnessConfig::default(),
            window_probe: WindowProbeConfig::default_gp(),
            quality_gate: QualityGateConfig::default(),
            style_gate: StyleGateConfig::default(),
            dedup_gate: DedupGateConfig::default(),
        }
    }
}

impl GpMineConfig {
    pub fn validate(&self) -> Result<(), String> {
        self.seed.validate()?;
        self.space.validate()?;
        self.evolution.validate()?;
        self.split.validate()?;
        self.fitness.validate()?;
        self.window_probe.validate_nonempty()?;
        self.quality_gate
            .validate()
            .map_err(|field| format!("invalid {field}"))?;
        self.style_gate.validate()?;
        self.dedup_gate
            .validate()
            .map_err(|field| format!("invalid {field}"))?;
        if self.dedup_gate.coarse_margin > self.dedup_gate.max_abs_rank_corr {
            return Err("dedup_gate.coarse_margin must be <= max_abs_rank_corr".into());
        }
        Ok(())
    }

    pub fn config_hash(&self) -> String {
        let mut value = serde_json::to_value(self).expect("serializable GpMineConfig");
        value.sort_all_objects();
        format!("{:x}", Sha256::digest(value.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpFastMetrics {
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub ic_periods: usize,
    pub rank_ic_mean: Option<f64>,
    pub rank_ic_std: Option<f64>,
    pub rank_ic_ann_ir: Option<f64>,
    pub pos_subperiod_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub viable: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpGenerationSummary {
    pub generation: usize,
    pub evaluated_count: usize,
    pub dedup_skipped_count: usize,
    pub viable_count: usize,
    pub best_fitness: Option<f64>,
    pub best_train_icir: Option<f64>,
    pub median_train_icir: Option<f64>,
    pub mean_ast_nodes: f64,
    pub mean_ast_depth: f64,
    pub unique_skeletons: usize,
    pub hall_of_fame_count: usize,
    pub elapsed_ms: u64,
}

/// Task-level correlation diagnostics, stored alongside scheduler counters.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpCorrelationStats {
    pub evolution: GpEvolutionCorrelationStats,
    pub final_review: GpFinalReviewStats,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpEvolutionCorrelationStats {
    pub total: usize,
    pub cache_hits: usize,
    pub missing: usize,
    pub unreadable: usize,
    pub dimension_mismatch: usize,
    pub query_failures: usize,
    pub backfilled: usize,
    pub available: usize,
    pub failed: usize,
    /// Candidates fully screened across all shards, summed over committed generations.
    pub compared: usize,
    /// Candidates with a valid fitness and a correlation multiplier below one.
    pub penalized: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GpFinalReviewStats {
    pub total: usize,
    pub screened: usize,
    pub exact: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GpLiveProgress {
    pub generation: usize,
    pub generations_total: usize,
    pub stage: GpStage,
    pub evaluated: usize,
    pub dedup_skipped: usize,
    pub best_train_icir: Option<f64>,
    pub updated_at: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_validates_and_hashes_deterministically() {
        let cfg = GpMineConfig::default();
        cfg.validate().unwrap();
        let h1 = cfg.config_hash();
        let h2 = GpMineConfig::default().config_hash();
        assert_eq!(h1.len(), 64);
        assert_eq!(h1, h2);
    }

    #[test]
    fn toml_matches_design_example() {
        let raw = r#"
name = "hs300-pv-basic-v1"

[seed]
mode = "hybrid"
source = "range_accepted"
seed_factor_ids = []
seed_ratio = 0.30
building_block_prob = 0.40

[space]
field_groups = ["price_volume", "daily_basic"]
window_grid = [5, 10, 20, 60, 120]
constants = [-1.0, 0.0, 0.5, 1.0, 2.0]
max_ast_depth = 5
max_ast_nodes = 20
min_ast_nodes = 3

[evolution]
population_size = 200
generations = 30
rng_seed = 42
elitism_count = 10
tournament_size = 5
parsimony_prob = 0.70
crossover_prob = 0.65
subtree_mut_prob = 0.15
point_mut_prob = 0.12
hoist_mut_prob = 0.08
max_per_skeleton = 2
max_accepted = 15

[split]
evo_train_ratio = 0.70
min_val_icir_ratio = 0.40
min_val_icir = 0.50

[fitness]
min_coverage_ratio = 0.70
max_tie_ratio = 0.30
min_ic_periods = 120
min_rank_autocorr = 0.35
turnover_target = 0.75
turnover_penalty = 0.50
corr_threshold = 0.50
corr_penalty = 0.85
size_free_nodes = 10
size_penalty = 0.03

[window_probe]
enabled = true
grid = [5, 20, 60, 120]
require_neighbor_support = true
"#;
        let cfg: GpMineConfig = toml::from_str(raw).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.name, "hs300-pv-basic-v1");
        assert_eq!(cfg.seed.mode, GpSeedMode::Hybrid);
        assert_eq!(
            cfg.space.field_groups,
            vec![GpFieldGroup::PriceVolume, GpFieldGroup::DailyBasic]
        );
        assert_eq!(cfg.evolution.population_size, 200);
    }

    #[test]
    fn invalid_boundaries_are_rejected() {
        let mut cfg = GpMineConfig::default();
        cfg.space.field_groups.clear();
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.space.window_grid = vec![253];
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.space.max_ast_depth = 8;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.space.max_ast_nodes = 41;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.space.min_ast_nodes = 21;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.evolution.population_size = 9;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.evolution.elitism_count = cfg.evolution.population_size;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.evolution.crossover_prob = 0.0;
        cfg.evolution.subtree_mut_prob = 0.0;
        cfg.evolution.point_mut_prob = 0.0;
        cfg.evolution.hoist_mut_prob = 0.0;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.split.evo_train_ratio = 0.90;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.fitness.corr_threshold = 1.0;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.seed.source = GpSeedSource::Explicit;
        assert!(cfg.validate().is_err());

        let mut cfg = GpMineConfig::default();
        cfg.window_probe.grid.clear();
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn enum_round_trips() {
        for &m in GpSeedMode::ALL {
            assert_eq!(m.as_str().parse::<GpSeedMode>().unwrap(), m);
        }
        for &s in GpSeedSource::ALL {
            assert_eq!(s.as_str().parse::<GpSeedSource>().unwrap(), s);
        }
        assert_eq!(
            "range_accepted".parse::<GpSeedSource>().unwrap(),
            GpSeedSource::ArenaAccepted
        );
        assert_eq!(
            serde_json::to_string(&GpSeedSource::ArenaAccepted).unwrap(),
            "\"arena_accepted\""
        );
        assert_eq!(
            serde_json::from_str::<GpSeedSource>("\"range_accepted\"").unwrap(),
            GpSeedSource::ArenaAccepted
        );
        assert_eq!(
            serde_json::from_str::<GpSeedSource>("\"arena_accepted\"").unwrap(),
            GpSeedSource::ArenaAccepted
        );
        for &g in GpFieldGroup::ALL {
            assert_eq!(g.as_str().parse::<GpFieldGroup>().unwrap(), g);
        }
        for &o in GpEliteOutcome::ALL {
            assert_eq!(o.as_str().parse::<GpEliteOutcome>().unwrap(), o);
        }
        for &st in GpStage::ALL {
            assert_eq!(st.as_str().parse::<GpStage>().unwrap(), st);
        }
        assert_eq!(GpSeedSource::ArenaAccepted.to_string(), "arena_accepted");
        assert!("bogus_source".parse::<GpSeedSource>().is_err());
        assert_eq!(GpSeedMode::Hybrid.to_string(), "hybrid");
        assert!("bogus_mode".parse::<GpSeedMode>().is_err());

        let mut bad = GpMineConfig::default();
        bad.seed.seed_ratio = 1.5;
        assert!(bad.validate().is_err());
        bad.seed.seed_ratio = 0.3;
        bad.seed.building_block_prob = -0.1;
        assert!(bad.validate().is_err());
        bad.seed.building_block_prob = 0.4;
        bad.seed.seed_factor_ids = vec![0];
        assert!(bad.validate().is_err());
        bad.seed.seed_factor_ids.clear();
        bad.evolution.generations = 0;
        assert!(bad.validate().is_err());
        bad.evolution.generations = 1;
        bad.evolution.tournament_size = 1;
        assert!(bad.validate().is_err());
        bad.evolution.tournament_size = 5;
        bad.evolution.parsimony_prob = 2.0;
        assert!(bad.validate().is_err());
        bad.evolution.parsimony_prob = 0.7;
        bad.evolution.crossover_prob = -0.1;
        assert!(bad.validate().is_err());
        bad.evolution.crossover_prob = 0.5;
        bad.evolution.max_per_skeleton = 0;
        assert!(bad.validate().is_err());
        bad.evolution.max_per_skeleton = 2;
        bad.evolution.max_accepted = 0;
        assert!(bad.validate().is_err());
    }
}
