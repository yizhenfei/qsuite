use std::collections::BTreeSet;

use qsuite_core::TradeDate;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::combine::{CombineConfig, display_serde};
pub use crate::combine::{FeaturePreprocess, LabelMode, WindowMode};
use crate::eval::{EvalConfig, ExecPriceMode, NeutralizeMode, UniverseSpec};
pub use crate::gate::{DedupGateConfig as GruGate2Config, QualityGateConfig as GruGate1Config};

#[derive(Debug, thiserror::Error)]
pub enum GruTypeError {
    #[error("invalid GRU model bundle: {0}")]
    InvalidBlob(&'static str),
    #[error("invalid GRU configuration: {0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Combine(#[from] crate::combine::CombineTypeError),
    #[error(transparent)]
    Eval(#[from] crate::eval::EvalTypeError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GruBackendCapability {
    #[default]
    Cpu,
    Metal,
    Cuda,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinFeatureSet {
    OhlcvBasic,
    #[default]
    PriceVolumeStd,
    None,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GruLoss {
    #[default]
    IcLoss,
    Mse,
    Huber,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DevicePreference {
    #[default]
    Auto,
    Cpu,
    Metal,
    Cuda,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GruHyperParams {
    pub hidden_size: usize,
    pub num_layers: usize,
    pub layer_norm: bool,
    pub dropout: f64,
    pub loss: GruLoss,
    pub epochs: usize,
    pub early_stopping_patience: usize,
    pub learning_rate: f64,
    pub weight_decay: f64,
    pub grad_clip: f64,
    pub days_per_batch: usize,
    pub seeds: Vec<u64>,
    pub device: DevicePreference,
}

impl Default for GruHyperParams {
    fn default() -> Self {
        Self {
            hidden_size: 32,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 30,
            early_stopping_patience: 5,
            learning_rate: 0.001,
            weight_decay: 0.0001,
            grad_clip: 1.0,
            days_per_batch: 4,
            seeds: vec![42],
            device: DevicePreference::Auto,
        }
    }
}

impl GruHyperParams {
    pub fn validate(&self) -> Result<(), GruTypeError> {
        for (value, name) in [
            (self.hidden_size, "hidden_size"),
            (self.epochs, "epochs"),
            (self.days_per_batch, "days_per_batch"),
        ] {
            if value == 0 {
                return Err(GruTypeError::InvalidConfig(format!(
                    "{name} must be positive"
                )));
            }
        }
        if !(1..=3).contains(&self.num_layers) || self.hidden_size.checked_mul(3).is_none() {
            return Err(GruTypeError::InvalidConfig("invalid GRU dimensions".into()));
        }
        if !(0.0..1.0).contains(&self.dropout)
            || !self.learning_rate.is_finite()
            || self.learning_rate <= 0.0
            || !self.weight_decay.is_finite()
            || self.weight_decay < 0.0
            || !self.grad_clip.is_finite()
        {
            return Err(GruTypeError::InvalidConfig(
                "invalid dropout, learning rate, weight decay or gradient clip".into(),
            ));
        }
        if self.seeds.is_empty()
            || self.seeds.iter().copied().collect::<BTreeSet<_>>().len() != self.seeds.len()
        {
            return Err(GruTypeError::InvalidConfig(
                "seeds must contain at least one value and have no duplicates".into(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GruTrainConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_horizon: usize,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sample_filter: Option<Box<crate::combine::SampleFilter>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rank_within_filtered: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predict_scope: Option<crate::combine::PredictScope>,
    pub feature_set: BuiltinFeatureSet,
    pub seq_len: usize,
    pub min_valid_steps_ratio: f64,
    pub gru: GruHyperParams,
}

impl Default for GruTrainConfig {
    fn default() -> Self {
        let common = CombineConfig::default();
        Self {
            window_mode: common.window_mode,
            train_window: common.train_window,
            valid_window: common.valid_window,
            retrain_every: common.retrain_every,
            embargo_days: common.embargo_days,
            label_horizon: common.label_horizon,
            label_mode: common.label_mode,
            preprocess: common.preprocess,
            sample_filter: None,
            rank_within_filtered: None,
            predict_scope: None,
            feature_set: BuiltinFeatureSet::default(),
            seq_len: 20,
            min_valid_steps_ratio: 0.5,
            gru: GruHyperParams::default(),
        }
    }
}

impl GruTrainConfig {
    pub fn walk_forward(&self) -> CombineConfig {
        CombineConfig {
            window_mode: self.window_mode,
            train_window: self.train_window,
            valid_window: self.valid_window,
            retrain_every: self.retrain_every,
            embargo_days: self.embargo_days,
            label_horizon: self.label_horizon,
            label_mode: self.label_mode,
            preprocess: self.preprocess,
            sample_filter: self.sample_filter.clone(),
            rank_within_filtered: self.rank_within_filtered,
            predict_scope: self.predict_scope,
            ..CombineConfig::default()
        }
    }

    pub fn resolved_embargo(&self) -> usize {
        self.walk_forward().resolved_embargo()
    }

    pub fn required_history_days(&self) -> usize {
        self.walk_forward().required_history_days()
    }

    pub fn validate(&self, extra_factor_count: usize) -> Result<(), GruTypeError> {
        self.walk_forward().validate()?;
        self.gru.validate()?;
        if self.valid_window > 0 && self.gru.early_stopping_patience == 0 {
            return Err(GruTypeError::InvalidConfig(
                "early stopping patience must be positive with a validation window".into(),
            ));
        }
        if self.seq_len == 0 || !(0.0..=1.0).contains(&self.min_valid_steps_ratio) {
            return Err(GruTypeError::InvalidConfig(
                "seq_len must be positive and min_valid_steps_ratio must be in [0, 1]".into(),
            ));
        }
        if self.feature_set == BuiltinFeatureSet::None && extra_factor_count == 0 {
            return Err(GruTypeError::InvalidConfig(
                "at least one feature channel is required".into(),
            ));
        }
        Ok(())
    }

    pub fn spec_hash(
        &self,
        extra_hashes: &[&str],
        eval: &EvalConfig,
        resolved_end: TradeDate,
        data_latest_date: TradeDate,
        manifest_id: &str,
    ) -> Result<String, GruTypeError> {
        self.validate(extra_hashes.len())?;
        let manifest_id = manifest_id.trim();
        if manifest_id.is_empty() {
            return Err(GruTypeError::InvalidConfig(
                "manifest_id must not be empty".into(),
            ));
        }
        let manifest_id = manifest_id.to_ascii_lowercase();
        let mut canonical = self.clone();
        canonical.embargo_days = Some(self.resolved_embargo());
        canonical.min_valid_steps_ratio = canonical.min_valid_steps_ratio.abs();
        canonical.gru.dropout = canonical.gru.dropout.abs();
        canonical.gru.weight_decay = canonical.gru.weight_decay.abs();
        canonical.gru.grad_clip = canonical.gru.grad_clip.max(0.0).abs();
        let mut config = serde_json::to_value(canonical)?;
        config["gru"]
            .as_object_mut()
            .expect("serialized GRU hyperparameters")
            .remove("device");
        let bytes = serde_json::to_vec(&(
            "gru_v2",
            manifest_id,
            config,
            extra_hashes,
            &eval.universe,
            eval.resolved_benchmark().to_string(),
            eval.min_list_days,
            eval.exec_price,
            eval.decay,
            eval.start.to_string(),
            resolved_end.to_string(),
            data_latest_date.to_string(),
        ))?;
        Ok(sha256(&bytes))
    }
}

pub(crate) fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GruSeedSummary {
    pub seed: u64,
    pub epochs_run: usize,
    pub best_epoch: usize,
    pub best_valid_loss: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GruFoldSummary {
    pub fold_index: usize,
    #[serde(with = "display_serde")]
    pub train_start: TradeDate,
    #[serde(with = "display_serde")]
    pub train_end: TradeDate,
    #[serde(with = "display_serde::optional")]
    pub valid_start: Option<TradeDate>,
    #[serde(with = "display_serde::optional")]
    pub valid_end: Option<TradeDate>,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<crate::combine::PoolSummary>,
    pub seeds: Vec<GruSeedSummary>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GruModelEntry {
    pub fold_index: usize,
    pub seed: u64,
    #[serde(with = "display_serde")]
    pub pred_start: TradeDate,
    #[serde(with = "display_serde")]
    pub pred_end: TradeDate,
    pub best_epoch: usize,
    pub safetensors_bytes: Vec<u8>,
}

const GRU_MODEL_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GruModelBlob<T = Vec<GruModelEntry>> {
    pub version: u32,
    pub models: T,
}

pub fn encode_gru_models_blob(models: &[GruModelEntry]) -> Result<Vec<u8>, GruTypeError> {
    if models.is_empty() {
        return Err(GruTypeError::InvalidBlob("empty model list"));
    }
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    serde_json::to_writer(
        &mut encoder,
        &GruModelBlob {
            version: GRU_MODEL_VERSION,
            models,
        },
    )?;
    Ok(encoder.finish()?)
}

pub fn decode_gru_models_blob(bytes: &[u8]) -> Result<Vec<GruModelEntry>, GruTypeError> {
    let blob: GruModelBlob = serde_json::from_reader(flate2::read::MultiGzDecoder::new(bytes))?;
    if blob.version != GRU_MODEL_VERSION {
        return Err(GruTypeError::InvalidBlob("unsupported version"));
    }
    if blob.models.is_empty() {
        return Err(GruTypeError::InvalidBlob("empty model list"));
    }
    Ok(blob.models)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruMineConfig {
    pub eval: GruMineEvalConfig,
    pub walk_forward: GruWalkForwardConfig,
    pub search: GruSearchConfig,
    #[serde(default, alias = "quality_gate")]
    pub gate1: GruGate1Config,
    #[serde(default, alias = "dedup_gate")]
    pub gate2: GruGate2Config,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruMineEvalConfig {
    pub start_date: String,
    pub end_date: String,
    pub universe: String,
    pub benchmark: Option<String>,
    pub min_list_days: i32,
    pub neutralize: Option<NeutralizeMode>,
    pub exec_price: ExecPriceMode,
    pub truncation: f64,
    pub decay: usize,
    pub booksize: f64,
    pub ic_horizon: usize,
    pub quantiles: Option<bool>,
}

impl GruMineEvalConfig {
    pub fn to_eval_config(&self) -> Result<EvalConfig, GruTypeError> {
        let start = self
            .start_date
            .parse()
            .map_err(|_| invalid("eval.start_date"))?;
        let end = self
            .end_date
            .parse()
            .map_err(|_| invalid("eval.end_date"))?;
        let universe = self.universe.parse()?;
        let benchmark = self
            .benchmark
            .as_ref()
            .map(|id| id.parse())
            .transpose()
            .map_err(|_| invalid("eval.benchmark"))?;
        let neutralize = self
            .neutralize
            .unwrap_or_else(|| NeutralizeMode::default_for(&universe));
        validate_fields(&[
            (
                start <= end,
                "eval.start_date must precede or equal end_date",
            ),
            (self.min_list_days >= 0, "eval.min_list_days"),
            ((0.0..=0.5).contains(&self.truncation), "eval.truncation"),
            (self.decay <= 60, "eval.decay"),
            (
                self.booksize.is_finite() && self.booksize > 0.0,
                "eval.booksize",
            ),
            ((1..=60).contains(&self.ic_horizon), "eval.ic_horizon"),
            (
                !matches!(universe, UniverseSpec::AllEtf)
                    || !matches!(
                        neutralize,
                        NeutralizeMode::Sector | NeutralizeMode::Industry
                    ),
                "eval.neutralize for all-etf",
            ),
        ])?;
        Ok(EvalConfig {
            start,
            end: Some(end),
            universe,
            benchmark,
            min_list_days: self.min_list_days,
            neutralize: self.neutralize,
            exec_price: self.exec_price,
            truncation: self.truncation,
            decay: self.decay,
            booksize: self.booksize,
            ic_horizon: self.ic_horizon,
            quantiles: self.quantiles.unwrap_or(true),
            param_overrides: Vec::new(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruWalkForwardConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GruSearchStrategy {
    Grid,
    Random,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruSearchConfig {
    pub strategy: GruSearchStrategy,
    pub max_trials: usize,
    pub max_accepted: usize,
    pub search_seed: u64,
    pub device: DevicePreference,
    pub feature_sets: Vec<BuiltinFeatureSet>,
    pub seq_lens: Vec<usize>,
    #[serde(default = "default_valid_ratio")]
    pub min_valid_steps_ratio: f64,
    pub hidden_sizes: Vec<usize>,
    pub num_layers: Vec<usize>,
    pub dropouts: Vec<f64>,
    pub losses: Vec<GruLoss>,
    pub label_horizons: Vec<usize>,
    pub learning_rates: Vec<f64>,
    #[serde(default = "default_weight_decay")]
    pub weight_decay: f64,
    #[serde(default = "default_grad_clip")]
    pub grad_clip: f64,
    pub epochs: usize,
    pub early_stopping_patience: usize,
    pub days_per_batch: usize,
    pub seeds_groups: Vec<Vec<u64>>,
    #[serde(default)]
    pub extra_factors: Vec<String>,
}

fn default_valid_ratio() -> f64 {
    GruTrainConfig::default().min_valid_steps_ratio
}

fn default_weight_decay() -> f64 {
    GruHyperParams::default().weight_decay
}

fn default_grad_clip() -> f64 {
    GruHyperParams::default().grad_clip
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GruMineCandidate {
    pub trial_index: usize,
    pub train_config: GruTrainConfig,
}

impl GruMineConfig {
    pub fn deserialize_toml(raw: &str) -> Result<Self, GruTypeError> {
        toml::from_str(raw).map_err(|err| invalid(err.to_string()))
    }

    pub fn validate(&self) -> Result<(), GruTypeError> {
        self.eval.to_eval_config()?;
        let search = &self.search;
        let lengths = search.lengths();
        validate_fields(&[
            (search.max_trials > 0, "search.max_trials must be positive"),
            (
                search.max_accepted > 0,
                "search.max_accepted must be positive",
            ),
            (
                lengths.iter().all(|&n| n > 0),
                "search dimensions must be nonempty",
            ),
            (
                search
                    .extra_factors
                    .iter()
                    .all(|target| !target.trim().is_empty()),
                "search.extra_factors must be nonempty names or IDs",
            ),
        ])?;
        self.gate1.validate().map_err(invalid)?;
        self.gate2.validate().map_err(invalid)?;
        self.space_size()?;
        for (dimension, length) in lengths.into_iter().enumerate() {
            for choice in 0..length {
                let mut indices = [0; 9];
                indices[dimension] = choice;
                self.train_config(indices)
                    .validate(search.extra_factors.len())?;
            }
        }
        Ok(())
    }

    pub fn config_hash(&self) -> Result<String, GruTypeError> {
        self.validate()?;
        let mut canonical = self.clone();
        canonical.search.device = DevicePreference::Auto;
        canonical.search.max_trials = 1;
        canonical.search.max_accepted = 1;
        canonical.eval.quantiles = Some(self.eval.quantiles.unwrap_or(true));
        Ok(sha256(&serde_json::to_vec(&canonical)?))
    }

    pub fn trial_count(&self) -> Result<usize, GruTypeError> {
        self.validate()?;
        Ok(self.search.max_trials.min(self.space_size()?))
    }

    pub fn expand_candidates(&self) -> Result<Vec<GruMineCandidate>, GruTypeError> {
        let trials = self.trial_count()?;
        let total = self.space_size()?;
        // Keep a stable prefix when the trial limit changes during resume.
        let mut sampled = std::collections::HashMap::new();
        let mut rng = ChaCha8Rng::seed_from_u64(self.search.search_seed);
        let lengths = self.search.lengths();
        Ok((0..trials)
            .map(|trial_index| {
                let mut position = match self.search.strategy {
                    GruSearchStrategy::Grid => trial_index,
                    GruSearchStrategy::Random => {
                        let chosen = rng.random_range(trial_index..total);
                        let position = sampled.remove(&chosen).unwrap_or(chosen);
                        let first = sampled.remove(&trial_index).unwrap_or(trial_index);
                        if chosen != trial_index {
                            sampled.insert(chosen, first);
                        }
                        position
                    }
                };
                let mut indices = [0; 9];
                for (index, length) in indices.iter_mut().zip(lengths).rev() {
                    *index = position % length;
                    position /= length;
                }
                GruMineCandidate {
                    trial_index,
                    train_config: self.train_config(indices),
                }
            })
            .collect())
    }

    fn space_size(&self) -> Result<usize, GruTypeError> {
        self.search
            .lengths()
            .into_iter()
            .try_fold(1_usize, |size, len| size.checked_mul(len))
            .ok_or_else(|| invalid("search space exceeds the supported size"))
    }

    fn train_config(
        &self,
        [
            feature,
            seq,
            hidden,
            layers,
            dropout,
            loss,
            horizon,
            rate,
            seeds,
        ]: [usize; 9],
    ) -> GruTrainConfig {
        let w = &self.walk_forward;
        let s = &self.search;
        GruTrainConfig {
            window_mode: w.window_mode,
            train_window: w.train_window,
            valid_window: w.valid_window,
            retrain_every: w.retrain_every,
            embargo_days: w.embargo_days,
            label_horizon: s.label_horizons[horizon],
            label_mode: w.label_mode,
            preprocess: w.preprocess,
            sample_filter: None,
            rank_within_filtered: None,
            predict_scope: None,
            feature_set: s.feature_sets[feature],
            seq_len: s.seq_lens[seq],
            min_valid_steps_ratio: s.min_valid_steps_ratio,
            gru: GruHyperParams {
                hidden_size: s.hidden_sizes[hidden],
                num_layers: s.num_layers[layers],
                dropout: s.dropouts[dropout],
                loss: s.losses[loss],
                epochs: s.epochs,
                early_stopping_patience: s.early_stopping_patience,
                learning_rate: s.learning_rates[rate],
                weight_decay: s.weight_decay,
                grad_clip: s.grad_clip,
                days_per_batch: s.days_per_batch,
                seeds: s.seeds_groups[seeds].clone(),
                device: s.device,
                ..GruHyperParams::default()
            },
        }
    }
}

impl GruSearchConfig {
    fn lengths(&self) -> [usize; 9] {
        [
            self.feature_sets.len(),
            self.seq_lens.len(),
            self.hidden_sizes.len(),
            self.num_layers.len(),
            self.dropouts.len(),
            self.losses.len(),
            self.label_horizons.len(),
            self.learning_rates.len(),
            self.seeds_groups.len(),
        ]
    }
}

fn invalid(message: impl Into<String>) -> GruTypeError {
    GruTypeError::InvalidConfig(message.into())
}

fn validate_fields(fields: &[(bool, &str)]) -> Result<(), GruTypeError> {
    match fields.iter().find(|(valid, _)| !valid) {
        Some((_, field)) => Err(invalid(*field)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"
[eval]
start_date = "2024-01-02"
end_date = "2024-12-31"
universe = "000300.SH"
benchmark = "000852.SH"
min_list_days = 60
neutralize = "market"
exec_price = "open"
truncation = 0.05
decay = 1
booksize = 10000000.0
ic_horizon = 5

[walk_forward]
window_mode = "rolling"
train_window = 240
valid_window = 40
retrain_every = 20
embargo_days = 11
label_mode = "cs_rank"
preprocess = "cs_zscore"

[search]
strategy = "grid"
max_trials = 3
max_accepted = 2
search_seed = 2026
device = "cpu"
feature_sets = ["ohlcv_basic", "price_volume_std"]
seq_lens = [10, 20]
hidden_sizes = [32]
num_layers = [1]
dropouts = [0.1]
losses = ["ic_loss"]
label_horizons = [5, 10]
learning_rates = [0.001]
epochs = 30
early_stopping_patience = 5
days_per_batch = 4
seeds_groups = [[42, 43], [44]]
extra_factors = ["mom"]

[gate1]
min_ic_periods = 60
max_two_sided_turnover = 1.5

[gate2]
max_abs_rank_corr = 0.70
sample_days = 60
"#;

    #[test]
    fn parses_schema_and_validates_all_search_choices() {
        let cfg = GruMineConfig::deserialize_toml(CONFIG).unwrap();
        cfg.validate().unwrap();
        let eval = cfg.eval.to_eval_config().unwrap();
        assert!(eval.quantiles);
        assert_eq!(eval.resolved_benchmark().to_string(), "000852.SH");
        assert_eq!(cfg.search.extra_factors, ["mom"]);
        assert_eq!(cfg.gate1.min_ic_periods, 60);
        assert_eq!(cfg.gate2.coarse_margin.to_bits(), 0.1_f64.to_bits());
        for (before, after) in [
            ("sample_days = 60", "sample_days = 0"),
            ("min_list_days = 60", "min_list_days = -1"),
            ("embargo_days = 11", "embargo_days = 6"),
            ("seq_lens = [10, 20]", "seq_lens = []"),
            (
                "seeds_groups = [[42, 43], [44]]",
                "seeds_groups = [[42, 42]]",
            ),
        ] {
            assert!(
                GruMineConfig::deserialize_toml(&CONFIG.replace(before, after))
                    .unwrap()
                    .validate()
                    .is_err(),
                "{after}"
            );
        }
        assert!(GruMineConfig::deserialize_toml(&format!("{CONFIG}\nunknown = 1")).is_err());
    }

    #[test]
    fn grid_is_ordered_and_bounded() {
        let cfg = GruMineConfig::deserialize_toml(CONFIG).unwrap();
        let candidates = cfg.expand_candidates().unwrap();
        assert_eq!(candidates.len(), 3);
        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.trial_index)
                .collect::<Vec<_>>(),
            [0, 1, 2]
        );
        assert_eq!(candidates[0].train_config.gru.seeds, [42, 43]);
        assert_eq!(candidates[1].train_config.gru.seeds, [44]);
        assert_eq!(candidates[2].train_config.label_horizon, 10);
        assert_eq!(
            serde_json::to_vec(&candidates).unwrap(),
            serde_json::to_vec(&cfg.expand_candidates().unwrap()).unwrap()
        );
    }

    #[test]
    fn random_is_reproducible_unique_and_keeps_prefix_on_resume() {
        let mut cfg = GruMineConfig::deserialize_toml(CONFIG).unwrap();
        cfg.search.strategy = GruSearchStrategy::Random;
        let hash = cfg.config_hash().unwrap();
        let prefix = cfg.expand_candidates().unwrap();
        cfg.search.max_trials = 100;
        cfg.search.max_accepted = 100;
        cfg.search.device = DevicePreference::Auto;
        assert_eq!(cfg.config_hash().unwrap(), hash);
        let candidates = cfg.expand_candidates().unwrap();
        assert_eq!(candidates.len(), 16);
        for (first, expanded) in prefix.iter().zip(&candidates) {
            assert_eq!(first.train_config.seq_len, expanded.train_config.seq_len);
            assert_eq!(
                first.train_config.feature_set,
                expanded.train_config.feature_set
            );
            assert_eq!(
                first.train_config.label_horizon,
                expanded.train_config.label_horizon
            );
            assert_eq!(
                first.train_config.gru.seeds,
                expanded.train_config.gru.seeds
            );
        }
        let distinct: std::collections::HashSet<_> = candidates
            .iter()
            .map(|candidate| serde_json::to_string(&candidate.train_config).unwrap())
            .collect();
        assert_eq!(distinct.len(), 16);
        cfg.search.search_seed += 1;
        assert_ne!(cfg.config_hash().unwrap(), hash);
        assert_ne!(
            serde_json::to_vec(&candidates).unwrap(),
            serde_json::to_vec(&cfg.expand_candidates().unwrap()).unwrap()
        );
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    #[test]
    fn archive_preserves_metadata_and_binary_weights() {
        let entry = GruModelEntry {
            fold_index: 1,
            seed: 42,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-02-03".parse().unwrap(),
            best_epoch: 4,
            safetensors_bytes: (0..=255).collect(),
        };
        let models = [entry.clone(), GruModelEntry { seed: 43, ..entry }];
        assert!(encode_gru_models_blob(&[]).is_err());
        let blob = encode_gru_models_blob(&models).unwrap();
        assert_eq!(blob, encode_gru_models_blob(&models).unwrap());
        assert_eq!(decode_gru_models_blob(&blob).unwrap(), models);
        assert!(decode_gru_models_blob(&blob[..blob.len() - 1]).is_err());
    }
    #[test]
    fn validate_and_hash_training_specs() {
        let date = "2025-01-02".parse().unwrap();
        let eval = EvalConfig::new(date);
        let mut cfg = GruTrainConfig::default();
        let manifest_v1 = "a".repeat(64);
        let manifest_v2 = "b".repeat(64);
        let hash = |c: &GruTrainConfig| c.spec_hash(&[], &eval, date, date, &manifest_v1).unwrap();
        let original = hash(&cfg);
        assert_eq!(
            cfg.spec_hash(&[], &eval, date, date, &manifest_v1.to_ascii_uppercase())
                .unwrap(),
            original
        );
        assert_ne!(
            cfg.spec_hash(&[], &eval, date, date, &manifest_v2).unwrap(),
            original
        );
        assert!(cfg.spec_hash(&[], &eval, date, date, " ").is_err());
        cfg.gru.device = DevicePreference::Cpu;
        cfg.embargo_days = Some(cfg.resolved_embargo());
        assert_eq!(hash(&cfg), original);
        cfg.seq_len += 1;
        assert_ne!(hash(&cfg), original);
        cfg.embargo_days = Some(0);
        assert!(cfg.validate(0).is_err());
        cfg.embargo_days = None;
        cfg.feature_set = BuiltinFeatureSet::None;
        assert!(cfg.validate(0).is_err());
        cfg.validate(1).unwrap();
    }
}
