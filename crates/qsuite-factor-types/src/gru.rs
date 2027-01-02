use std::collections::BTreeSet;

use qsuite_core::TradeDate;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::combine::{CombineConfig, FEATURE_NEUTRALIZE_VERSION, FeatureNeutralizeConfig};
pub use crate::combine::{FeaturePreprocess, LabelMode, WindowMode};
use crate::eval::{EvalConfig, ExecPriceMode, NeutralizeMode, UniverseSpec};
pub use crate::gate::{DedupGateConfig, QualityGateConfig};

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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GruBackendCapability {
    #[default]
    Cpu,
    Metal,
    Cuda,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BuiltinFeatureSet {
    OhlcvBasic,
    #[default]
    PriceVolumeStd,
    None,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GruLoss {
    #[default]
    IcLoss,
    Mse,
    Huber,
    NetSharpe,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DevicePreference {
    #[default]
    Auto,
    Cpu,
    Metal,
    Cuda,
}

fn is_zero_f64(value: &f64) -> bool {
    *value == 0.0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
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
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub turnover_penalty: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trajectory_len: Option<usize>,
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
            turnover_penalty: 0.0,
            trajectory_len: None,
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
        if !self.turnover_penalty.is_finite() || self.turnover_penalty < 0.0 {
            return Err(GruTypeError::InvalidConfig(
                "turnover_penalty must be finite and nonnegative".into(),
            ));
        }
        if self.trajectory_len.is_some_and(|len| len < 2) {
            return Err(GruTypeError::InvalidConfig(
                "trajectory_len must be >= 2".into(),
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
#[serde(default, deny_unknown_fields)]
pub struct GruTrainConfig {
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_horizon: usize,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<FeatureNeutralizeConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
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
            feature_neutralize: common.feature_neutralize,
            scope_universe: None,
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
            feature_neutralize: self.feature_neutralize.clone(),
            scope_universe: self.scope_universe.clone(),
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

    pub fn spec_hash_with_slices(
        &self,
        extra_hashes: &[&str],
        slices: &[GruSlice],
        eval: &EvalConfig,
        resolved_end: TradeDate,
        data_latest_date: TradeDate,
        manifest_id: &str,
    ) -> Result<String, GruTypeError> {
        let base_hash = self.spec_hash(
            extra_hashes,
            eval,
            resolved_end,
            data_latest_date,
            manifest_id,
        )?;
        if slices.is_empty() {
            return Ok(base_hash);
        }
        let bytes = serde_json::to_vec(&("gru_v3_sliced", base_hash, slices))?;
        Ok(sha256(&bytes))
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
        if let Some(feature) = &self.feature_neutralize {
            feature.check_universe(&eval.universe)?;
        }
        let manifest_id = manifest_id.trim();
        if manifest_id.is_empty() {
            return Err(GruTypeError::InvalidConfig(
                "manifest_id must not be empty".into(),
            ));
        }
        let manifest_id = manifest_id.to_ascii_lowercase();
        let mut canonical = self.clone();
        canonical.embargo_days = Some(self.resolved_embargo());
        if canonical.scope_universe.is_some() {
            canonical.predict_scope = Some(canonical.predict_scope.unwrap_or_default());
            canonical.rank_within_filtered = Some(canonical.rank_within_filtered.unwrap_or(true));
        }
        canonical.min_valid_steps_ratio = canonical.min_valid_steps_ratio.abs();
        canonical.gru.dropout = canonical.gru.dropout.abs();
        canonical.gru.weight_decay = canonical.gru.weight_decay.abs();
        canonical.gru.grad_clip = canonical.gru.grad_clip.max(0.0).abs();
        let mut config = serde_json::to_value(canonical)?;
        if self.feature_neutralize.is_some() {
            config["feature_neutralize_version"] = FEATURE_NEUTRALIZE_VERSION.into();
        }
        config["gru"]
            .as_object_mut()
            .expect("serialized GRU hyperparameters")
            .remove("device");
        let bytes = serde_json::to_vec(&(
            "gru_v3",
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GruSlice {
    pub slice_seq: usize,
    pub effective_date: TradeDate,
    pub extra_indices: Vec<u16>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GruFoldSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<crate::combine::FeatureNeutralizeSummary>,
    pub fold_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slice_seq: Option<usize>,
    pub train_start: TradeDate,
    pub train_end: TradeDate,
    pub valid_start: Option<TradeDate>,
    pub valid_end: Option<TradeDate>,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<crate::combine::PoolSummary>,
    pub seeds: Vec<GruSeedSummary>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GruModelEntry {
    pub fold_index: usize,
    pub seed: u64,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub best_epoch: usize,
    pub active_extra_indices: Option<Vec<u16>>,
    pub safetensors_bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruModelHeaderEntry {
    pub fold_index: usize,
    pub seed: u64,
    pub pred_start: TradeDate,
    pub pred_end: TradeDate,
    pub best_epoch: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_extra_indices: Option<Vec<u16>>,
    pub offset: u64,
    pub len: u64,
    pub sha256: String,
}

pub const GRU_BLOB_MAGIC: &[u8; 4] = b"QGRU";
pub const GRU_BLOB_VERSION_V2: u32 = 2;
#[cfg(feature = "codec")]
const GRU_BLOB_VERSION_V1: u64 = 1;
#[cfg(feature = "codec")]
const GRU_HEADER_PREFIX_LEN: usize = 12;
pub const MAX_GRU_HEADER_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_GRU_MODELS: usize = 4096;
pub const MAX_GRU_ENTRY_BYTES: usize = 128 * 1024 * 1024;
pub const MAX_GRU_TOTAL_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TsGruFoldSummary {
    pub fold_index: usize,
    pub train_start_ms: i64,
    pub train_end_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_start_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_end_ms: Option<i64>,
    pub pred_start_ms: i64,
    pub pred_end_ms: i64,
    pub train_samples: usize,
    pub valid_samples: usize,
    pub pred_samples: usize,
    pub seeds: Vec<GruSeedSummary>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct TsGruModelEntry {
    pub fold_index: usize,
    pub seed: u64,
    pub pred_start_ms: i64,
    pub pred_end_ms: i64,
    pub best_epoch: usize,
    pub safetensors_bytes: Vec<u8>,
}

#[cfg(feature = "codec")]
fn is_hex_sha256(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

#[cfg(feature = "codec")]
fn parse_v2_header(bytes: &[u8]) -> Result<(Vec<GruModelHeaderEntry>, usize, usize), GruTypeError> {
    if bytes.len() <= GRU_HEADER_PREFIX_LEN {
        return Err(GruTypeError::InvalidBlob("truncated v2 header prefix"));
    }
    let version = u32::from_le_bytes(bytes[4..8].try_into().unwrap());
    if version != GRU_BLOB_VERSION_V2 {
        return Err(GruTypeError::InvalidBlob("unsupported GRU blob version"));
    }
    let header_len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
    if header_len == 0 || header_len > MAX_GRU_HEADER_BYTES {
        return Err(GruTypeError::InvalidBlob("invalid v2 header length"));
    }
    let payload_start = GRU_HEADER_PREFIX_LEN
        .checked_add(header_len)
        .ok_or(GruTypeError::InvalidBlob("v2 header offset overflow"))?;
    if bytes.len() <= payload_start {
        return Err(GruTypeError::InvalidBlob("truncated v2 header or payload"));
    }
    let headers: Vec<GruModelHeaderEntry> =
        serde_json::from_slice(&bytes[GRU_HEADER_PREFIX_LEN..payload_start])?;
    if headers.is_empty() || headers.len() > MAX_GRU_MODELS {
        return Err(GruTypeError::InvalidBlob("invalid v2 model count"));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut cursor = 0u64;
    for entry in &headers {
        if entry.pred_start > entry.pred_end {
            return Err(GruTypeError::InvalidBlob("invalid prediction date range"));
        }
        if !seen.insert((entry.fold_index, entry.seed)) {
            return Err(GruTypeError::InvalidBlob("duplicate (fold_index, seed)"));
        }
        if entry.len == 0 || entry.len > MAX_GRU_ENTRY_BYTES as u64 {
            return Err(GruTypeError::InvalidBlob("invalid v2 entry length"));
        }
        if entry.offset != cursor {
            return Err(GruTypeError::InvalidBlob("non-contiguous v2 entry offsets"));
        }
        if !is_hex_sha256(&entry.sha256) {
            return Err(GruTypeError::InvalidBlob("invalid v2 entry sha256"));
        }
        if let Some(indices) = &entry.active_extra_indices {
            let mut uniq = std::collections::BTreeSet::new();
            if indices.iter().any(|&idx| !uniq.insert(idx)) {
                return Err(GruTypeError::InvalidBlob("duplicate active_extra_indices"));
            }
        }
        cursor = cursor
            .checked_add(entry.len)
            .ok_or(GruTypeError::InvalidBlob("v2 total length overflow"))?;
        if cursor > MAX_GRU_TOTAL_BYTES as u64 {
            return Err(GruTypeError::InvalidBlob("v2 payload exceeds limit"));
        }
    }
    Ok((headers, payload_start, cursor as usize))
}

#[cfg(feature = "codec")]
fn decode_v1_gru_models(bytes: &[u8]) -> Result<Vec<GruModelEntry>, GruTypeError> {
    use std::io::Read;
    let max_json = MAX_GRU_TOTAL_BYTES
        .saturating_mul(4)
        .saturating_add(1024 * 1024);
    let mut cursor = std::io::Cursor::new(bytes);
    let mut decoder = flate2::read::MultiGzDecoder::new(&mut cursor);
    let mut json_buf = Vec::new();
    decoder
        .by_ref()
        .take((max_json as u64).saturating_add(1))
        .read_to_end(&mut json_buf)?;
    if json_buf.len() > max_json {
        return Err(GruTypeError::InvalidBlob("v1 payload exceeds limit"));
    }
    let root: serde_json::Value = serde_json::from_slice(&json_buf)?;
    let obj = root
        .as_object()
        .ok_or(GruTypeError::InvalidBlob("v1 root must be object"))?;
    if obj.get("version").and_then(|v| v.as_u64()) != Some(GRU_BLOB_VERSION_V1) {
        return Err(GruTypeError::InvalidBlob("unsupported version"));
    }
    let arr = obj
        .get("models")
        .and_then(|v| v.as_array())
        .ok_or(GruTypeError::InvalidBlob("v1 models must be array"))?;
    if arr.is_empty() || arr.len() > MAX_GRU_MODELS {
        return Err(GruTypeError::InvalidBlob("empty model list"));
    }
    let mut models = Vec::with_capacity(arr.len());
    let mut seen = std::collections::BTreeSet::new();
    let mut total = 0usize;
    for item in arr {
        let m = item
            .as_object()
            .ok_or(GruTypeError::InvalidBlob("v1 entry must be object"))?;
        let fold_index = m
            .get("fold_index")
            .and_then(|v| v.as_u64())
            .and_then(|v| usize::try_from(v).ok())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 fold_index"))?;
        let seed = m
            .get("seed")
            .and_then(|v| v.as_u64())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 seed"))?;
        if !seen.insert((fold_index, seed)) {
            return Err(GruTypeError::InvalidBlob("duplicate (fold_index, seed)"));
        }
        let pred_start = m
            .get("pred_start")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<TradeDate>().ok())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 pred_start"))?;
        let pred_end = m
            .get("pred_end")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<TradeDate>().ok())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 pred_end"))?;
        if pred_start > pred_end {
            return Err(GruTypeError::InvalidBlob("invalid prediction date range"));
        }
        let best_epoch = m
            .get("best_epoch")
            .and_then(|v| v.as_u64())
            .and_then(|v| usize::try_from(v).ok())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 best_epoch"))?;
        let raw_arr = m
            .get("safetensors_bytes")
            .and_then(|v| v.as_array())
            .ok_or(GruTypeError::InvalidBlob("invalid v1 safetensors_bytes"))?;
        if raw_arr.is_empty() || raw_arr.len() > MAX_GRU_ENTRY_BYTES {
            return Err(GruTypeError::InvalidBlob("invalid v1 entry length"));
        }
        total = total
            .checked_add(raw_arr.len())
            .ok_or(GruTypeError::InvalidBlob("v1 total length overflow"))?;
        if total > MAX_GRU_TOTAL_BYTES {
            return Err(GruTypeError::InvalidBlob("v1 payload exceeds limit"));
        }
        let mut safetensors_bytes = Vec::with_capacity(raw_arr.len());
        for b in raw_arr {
            let byte = b
                .as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .ok_or(GruTypeError::InvalidBlob("invalid v1 byte value"))?;
            safetensors_bytes.push(byte);
        }
        models.push(GruModelEntry {
            fold_index,
            seed,
            pred_start,
            pred_end,
            best_epoch,
            active_extra_indices: None,
            safetensors_bytes,
        });
    }
    Ok(models)
}

#[cfg(feature = "codec")]
pub fn encode_gru_models_blob(models: &[GruModelEntry]) -> Result<Vec<u8>, GruTypeError> {
    use std::io::Write;
    if models.is_empty() {
        return Err(GruTypeError::InvalidBlob("empty model list"));
    }
    if models.len() > MAX_GRU_MODELS {
        return Err(GruTypeError::InvalidBlob("too many GRU models"));
    }
    let mut headers = Vec::with_capacity(models.len());
    let mut seen = std::collections::BTreeSet::new();
    let mut offset = 0u64;
    for model in models {
        if model.pred_start > model.pred_end {
            return Err(GruTypeError::InvalidBlob("invalid prediction date range"));
        }
        if !seen.insert((model.fold_index, model.seed)) {
            return Err(GruTypeError::InvalidBlob("duplicate (fold_index, seed)"));
        }
        let len = model.safetensors_bytes.len();
        if len == 0 || len > MAX_GRU_ENTRY_BYTES {
            return Err(GruTypeError::InvalidBlob("invalid GRU model byte length"));
        }
        let next = offset
            .checked_add(len as u64)
            .ok_or(GruTypeError::InvalidBlob("GRU payload offset overflow"))?;
        if next > MAX_GRU_TOTAL_BYTES as u64 {
            return Err(GruTypeError::InvalidBlob("GRU payload exceeds limit"));
        }
        if let Some(indices) = &model.active_extra_indices {
            let mut uniq = std::collections::BTreeSet::new();
            if indices.iter().any(|&idx| !uniq.insert(idx)) {
                return Err(GruTypeError::InvalidBlob("duplicate active_extra_indices"));
            }
        }
        headers.push(GruModelHeaderEntry {
            fold_index: model.fold_index,
            seed: model.seed,
            pred_start: model.pred_start,
            pred_end: model.pred_end,
            best_epoch: model.best_epoch,
            active_extra_indices: model.active_extra_indices.clone(),
            offset,
            len: len as u64,
            sha256: sha256(&model.safetensors_bytes),
        });
        offset = next;
    }
    let header_bytes = serde_json::to_vec(&headers)?;
    if header_bytes.is_empty() || header_bytes.len() > MAX_GRU_HEADER_BYTES {
        return Err(GruTypeError::InvalidBlob("GRU header exceeds limit"));
    }
    let mut out = Vec::with_capacity(GRU_HEADER_PREFIX_LEN + header_bytes.len() + offset as usize);
    out.extend_from_slice(GRU_BLOB_MAGIC);
    out.extend_from_slice(&GRU_BLOB_VERSION_V2.to_le_bytes());
    out.extend_from_slice(&(header_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&header_bytes);
    let mut encoder = flate2::write::GzEncoder::new(out, flate2::Compression::fast());
    for model in models {
        encoder.write_all(&model.safetensors_bytes)?;
    }
    Ok(encoder.finish()?)
}

#[cfg(feature = "codec")]
pub fn inspect_gru_models_header(bytes: &[u8]) -> Result<Vec<GruModelHeaderEntry>, GruTypeError> {
    if bytes.starts_with(GRU_BLOB_MAGIC) {
        return parse_v2_header(bytes).map(|(headers, _, _)| headers);
    }
    if bytes.starts_with(&[0x1f, 0x8b]) {
        let models = decode_v1_gru_models(bytes)?;
        let mut offset = 0u64;
        let mut headers = Vec::with_capacity(models.len());
        for m in models {
            let len = m.safetensors_bytes.len() as u64;
            headers.push(GruModelHeaderEntry {
                fold_index: m.fold_index,
                seed: m.seed,
                pred_start: m.pred_start,
                pred_end: m.pred_end,
                best_epoch: m.best_epoch,
                active_extra_indices: None,
                offset,
                len,
                sha256: sha256(&m.safetensors_bytes),
            });
            offset = offset
                .checked_add(len)
                .ok_or(GruTypeError::InvalidBlob("v1 offset overflow"))?;
        }
        return Ok(headers);
    }
    Err(GruTypeError::InvalidBlob(
        "unrecognized GRU model blob header",
    ))
}

#[cfg(feature = "codec")]
pub fn decode_gru_models_blob(bytes: &[u8]) -> Result<Vec<GruModelEntry>, GruTypeError> {
    use std::io::Read;
    if bytes.starts_with(GRU_BLOB_MAGIC) {
        let (headers, payload_start, total_bytes) = parse_v2_header(bytes)?;
        let tail = &bytes[payload_start..];
        let mut cursor = std::io::Cursor::new(tail);
        let mut decoder = flate2::bufread::GzDecoder::new(&mut cursor);
        let mut payload = Vec::with_capacity(total_bytes.min(1024 * 1024));
        decoder
            .by_ref()
            .take((total_bytes as u64).saturating_add(1))
            .read_to_end(&mut payload)?;
        if payload.len() != total_bytes {
            return Err(GruTypeError::InvalidBlob("v2 payload length mismatch"));
        }
        let mut probe = [0u8; 1];
        if decoder.read(&mut probe)? != 0 {
            return Err(GruTypeError::InvalidBlob("v2 payload has trailing bytes"));
        }
        drop(decoder);
        if cursor.position() as usize != tail.len() {
            return Err(GruTypeError::InvalidBlob(
                "v2 gzip stream has trailing data",
            ));
        }
        let mut models = Vec::with_capacity(headers.len());
        for entry in headers {
            let start = entry.offset as usize;
            let end = start + entry.len as usize;
            let slice = &payload[start..end];
            if !sha256(slice).eq_ignore_ascii_case(&entry.sha256) {
                return Err(GruTypeError::InvalidBlob("v2 entry sha256 mismatch"));
            }
            models.push(GruModelEntry {
                fold_index: entry.fold_index,
                seed: entry.seed,
                pred_start: entry.pred_start,
                pred_end: entry.pred_end,
                best_epoch: entry.best_epoch,
                active_extra_indices: entry.active_extra_indices,
                safetensors_bytes: slice.to_vec(),
            });
        }
        return Ok(models);
    }
    if bytes.starts_with(&[0x1f, 0x8b]) {
        return decode_v1_gru_models(bytes);
    }
    Err(GruTypeError::InvalidBlob(
        "unrecognized GRU model blob header",
    ))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruMineConfig {
    pub eval: GruMineEvalConfig,
    pub walk_forward: GruWalkForwardConfig,
    pub search: GruSearchConfig,
    #[serde(default, with = "crate::gate::QualityGateSnapshot")]
    pub quality_gate: QualityGateConfig,
    #[serde(default)]
    pub dedup_gate: DedupGateConfig,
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
    #[serde(default)]
    pub fee_bps: f64,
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
                !matches!(universe, UniverseSpec::AllEtf) || !neutralize.requires_stock_universe(),
                "eval.neutralize for all-etf",
            ),
        ])?;
        let fee_bps = crate::eval::validate_fee_bps(self.fee_bps)?;
        Ok(EvalConfig {
            start,
            end: Some(end),
            universe,
            scope_universe: None,
            benchmark,
            min_list_days: self.min_list_days,
            neutralize: self.neutralize,
            exec_price: self.exec_price,
            fee_bps,
            truncation: self.truncation,
            decay: self.decay,
            booksize: self.booksize,
            ic_horizon: self.ic_horizon,
            quantiles: self.quantiles.unwrap_or(true),
            custom_head: None,
            periods_per_year: None,
            param_overrides: Vec::new(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GruWalkForwardConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predict_scope: Option<crate::combine::PredictScope>,
    pub window_mode: WindowMode,
    pub train_window: usize,
    pub valid_window: usize,
    pub retrain_every: usize,
    pub embargo_days: Option<usize>,
    pub label_mode: LabelMode,
    pub preprocess: FeaturePreprocess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<FeatureNeutralizeConfig>,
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
    pub fn validate(&self) -> Result<(), GruTypeError> {
        let eval = self.eval.to_eval_config()?;
        if let Some(feature) = &self.walk_forward.feature_neutralize {
            feature.check_universe(&eval.universe)?;
        }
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
        self.quality_gate.validate().map_err(invalid)?;
        self.dedup_gate.validate().map_err(invalid)?;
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
        if canonical.walk_forward.scope_universe.is_some() {
            canonical.walk_forward.predict_scope.get_or_insert_default();
        }
        canonical.search.device = DevicePreference::Auto;
        canonical.search.max_trials = 1;
        canonical.search.max_accepted = 1;
        canonical.eval.quantiles = Some(self.eval.quantiles.unwrap_or(true));
        let bytes = if canonical.walk_forward.feature_neutralize.is_some() {
            serde_json::to_vec(&(FEATURE_NEUTRALIZE_VERSION, canonical))?
        } else {
            serde_json::to_vec(&canonical)?
        };
        Ok(sha256(&bytes))
    }

    pub fn trial_count(&self) -> Result<usize, GruTypeError> {
        self.validate()?;
        Ok(self.search.max_trials.min(self.space_size()?))
    }

    pub fn space_size(&self) -> Result<usize, GruTypeError> {
        self.search
            .lengths()
            .into_iter()
            .try_fold(1_usize, |size, len| size.checked_mul(len))
            .ok_or_else(|| invalid("search space exceeds the supported size"))
    }

    pub fn train_config(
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
            feature_neutralize: w.feature_neutralize.clone(),
            sample_filter: None,
            rank_within_filtered: None,
            scope_universe: w.scope_universe.clone(),
            predict_scope: w.predict_scope,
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
    pub fn lengths(&self) -> [usize; 9] {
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
    mod feature_neutralize;
    mod scope_tests;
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

[quality_gate]
min_ic_periods = 60
max_two_sided_turnover = 1.5

[dedup_gate]
max_abs_rank_corr = 0.70
sample_days = 60
"#;

    #[test]
    fn parses_schema_and_validates_all_search_choices() {
        let cfg: GruMineConfig = toml::from_str(CONFIG).unwrap();
        cfg.validate().unwrap();
        let eval = cfg.eval.to_eval_config().unwrap();
        assert!(eval.quantiles);
        assert_eq!(eval.resolved_benchmark().to_string(), "000852.SH");
        assert_eq!(cfg.search.extra_factors, ["mom"]);
        assert_eq!(cfg.quality_gate.min_ic_periods, Some(60));
        assert_eq!(cfg.dedup_gate.coarse_margin.to_bits(), 0.1_f64.to_bits());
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
                toml::from_str::<GruMineConfig>(&CONFIG.replace(before, after))
                    .unwrap()
                    .validate()
                    .is_err(),
                "{after}"
            );
        }
        assert!(toml::from_str::<GruMineConfig>(&format!("{CONFIG}\nunknown = 1")).is_err());
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    #[cfg(feature = "codec")]
    #[test]
    fn archive_preserves_metadata_and_binary_weights() {
        let entry = GruModelEntry {
            fold_index: 1,
            seed: 42,
            pred_start: "2025-01-02".parse().unwrap(),
            pred_end: "2025-02-03".parse().unwrap(),
            best_epoch: 4,
            active_extra_indices: None,
            safetensors_bytes: (0..=255).collect(),
        };
        let models = [entry.clone(), GruModelEntry { seed: 43, ..entry }];
        assert!(encode_gru_models_blob(&[]).is_err());
        let blob = encode_gru_models_blob(&models).unwrap();
        assert!(blob.starts_with(GRU_BLOB_MAGIC));
        assert_eq!(blob, encode_gru_models_blob(&models).unwrap());
        let headers = inspect_gru_models_header(&blob).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[0].offset, 0);
        assert_eq!(headers[1].offset, 256);
        assert_eq!(decode_gru_models_blob(&blob).unwrap(), models);
        assert!(decode_gru_models_blob(&blob[..blob.len() - 1]).is_err());

        // Corrupt v2 header/version/trailing data must fail explicitly (never fall back to v1).
        let mut bad_ver = blob.clone();
        bad_ver[4..8].copy_from_slice(&99u32.to_le_bytes());
        assert!(inspect_gru_models_header(&bad_ver).is_err());
        assert!(decode_gru_models_blob(&bad_ver).is_err());
        let mut trailing = blob.clone();
        trailing.extend_from_slice(&[0u8; 4]);
        assert!(decode_gru_models_blob(&trailing).is_err());

        // Legacy v1 gzipped JSON remains readable via read-only path.
        let legacy = serde_json::json!({
            "version": 1,
            "models": models.iter().map(|m| serde_json::json!({
                "fold_index": m.fold_index,
                "seed": m.seed,
                "pred_start": m.pred_start.to_string(),
                "pred_end": m.pred_end.to_string(),
                "best_epoch": m.best_epoch,
                "safetensors_bytes": m.safetensors_bytes,
            })).collect::<Vec<_>>()
        });
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        serde_json::to_writer(&mut enc, &legacy).unwrap();
        let v1_bytes = enc.finish().unwrap();
        assert_eq!(decode_gru_models_blob(&v1_bytes).unwrap(), models);
        assert_eq!(inspect_gru_models_header(&v1_bytes).unwrap().len(), 2);

        // Corrupt v2 payload digest mismatch fails explicitly.
        let bad_sha = blob.clone();
        let hlen = u32::from_le_bytes(bad_sha[8..12].try_into().unwrap()) as usize;
        let mut parsed: Vec<GruModelHeaderEntry> =
            serde_json::from_slice(&bad_sha[12..12 + hlen]).unwrap();
        parsed[0].sha256 = "0".repeat(64);
        let new_header = serde_json::to_vec(&parsed).unwrap();
        let mut rebuilt = Vec::new();
        rebuilt.extend_from_slice(GRU_BLOB_MAGIC);
        rebuilt.extend_from_slice(&GRU_BLOB_VERSION_V2.to_le_bytes());
        rebuilt.extend_from_slice(&(new_header.len() as u32).to_le_bytes());
        rebuilt.extend_from_slice(&new_header);
        rebuilt.extend_from_slice(&blob[12 + hlen..]);
        assert!(decode_gru_models_blob(&rebuilt).is_err());

        // Overlapping / gapped v2 offsets fail header validation immediately.
        parsed[0].sha256 = headers[0].sha256.clone();
        parsed[1].offset = 10;
        let gap_header = serde_json::to_vec(&parsed).unwrap();
        let mut gapped = Vec::new();
        gapped.extend_from_slice(GRU_BLOB_MAGIC);
        gapped.extend_from_slice(&GRU_BLOB_VERSION_V2.to_le_bytes());
        gapped.extend_from_slice(&(gap_header.len() as u32).to_le_bytes());
        gapped.extend_from_slice(&gap_header);
        gapped.extend_from_slice(&blob[12 + hlen..]);
        assert!(inspect_gru_models_header(&gapped).is_err());
        assert!(decode_gru_models_blob(&gapped).is_err());

        // active_extra_indices round-trips cleanly and rejects duplicates.
        let sliced = [
            GruModelEntry {
                fold_index: 0,
                seed: 42,
                pred_start: "2025-01-02".parse().unwrap(),
                pred_end: "2025-01-31".parse().unwrap(),
                best_epoch: 2,
                active_extra_indices: Some(vec![0, 2]),
                safetensors_bytes: (0..64).collect(),
            },
            GruModelEntry {
                fold_index: 1,
                seed: 42,
                pred_start: "2025-02-01".parse().unwrap(),
                pred_end: "2025-02-28".parse().unwrap(),
                best_epoch: 3,
                active_extra_indices: Some(vec![1]),
                safetensors_bytes: (64..128).collect(),
            },
        ];
        let sliced_blob = encode_gru_models_blob(&sliced).unwrap();
        assert_eq!(decode_gru_models_blob(&sliced_blob).unwrap(), sliced);
        let sliced_headers = inspect_gru_models_header(&sliced_blob).unwrap();
        assert_eq!(sliced_headers[0].active_extra_indices, Some(vec![0, 2]));
        assert_eq!(sliced_headers[1].active_extra_indices, Some(vec![1]));
        let dup_entry = [GruModelEntry {
            active_extra_indices: Some(vec![1, 1]),
            ..sliced[0].clone()
        }];
        assert!(encode_gru_models_blob(&dup_entry).is_err());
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
