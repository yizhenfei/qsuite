use qsuite_core::TradeDate;
use qsuite_eval::EvalConfig;
use qsuite_factor_types::{
    combine::{CombineFactorMeta, FoldSummary, LgbmFoldMeta},
    gru::GruFoldSummary,
};
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_worker_proto::{BlobRef, ProtoError, WireCombineInputFactor, verify_blob_sha256};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, ops::Range, path::Path};

pub const SHARD_CHECKPOINT_VERSION: u32 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedGruShard {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub oos_predicted_cells: usize,
    pub folds: Vec<GruFoldSummary>,
    pub model_sha256: String,
    pub signal_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GruShardCheckpoint {
    pub version: u32,
    pub trial_index: usize,
    pub spec_hash: String,
    pub total_folds: usize,
    pub shard_ranges: Vec<(usize, usize)>,
    pub completed: BTreeMap<usize, SavedGruShard>,
}

impl GruShardCheckpoint {
    pub fn new(
        trial_index: usize,
        spec_hash: String,
        total_folds: usize,
        ranges: &[Range<usize>],
    ) -> Self {
        Self {
            version: SHARD_CHECKPOINT_VERSION,
            trial_index,
            spec_hash,
            total_folds,
            shard_ranges: ranges.iter().map(|r| (r.start, r.end)).collect(),
            completed: BTreeMap::new(),
        }
    }

    pub fn restore(
        raw: Option<&serde_json::Value>,
        trial_index: usize,
        spec_hash: &str,
        total_folds: usize,
        ranges: &[Range<usize>],
        blobs_dir: &Path,
    ) -> (Self, bool) {
        let expected_ranges: Vec<(usize, usize)> =
            ranges.iter().map(|r| (r.start, r.end)).collect();
        let fresh = || Self::new(trial_index, spec_hash.to_owned(), total_folds, ranges);
        let Some(val) = raw else {
            return (fresh(), false);
        };
        let Ok(mut loaded) = serde_json::from_value::<Self>(val.clone()) else {
            return (fresh(), true);
        };
        if loaded.version != SHARD_CHECKPOINT_VERSION
            || loaded.trial_index != trial_index
            || loaded.spec_hash != spec_hash
            || loaded.total_folds != total_folds
            || loaded.shard_ranges != expected_ranges
        {
            return (fresh(), true);
        }
        let mut dirty = false;
        loaded.completed.retain(|&idx, shard| {
            let Some(expected) = ranges.get(idx) else {
                dirty = true;
                return false;
            };
            let ok = shard.fold_start == expected.start
                && shard.fold_end == expected.end
                && verify_cas_shard_blobs(blobs_dir, &shard.model_sha256, &shard.signal_sha256);
            if !ok {
                dirty = true;
            }
            ok
        });
        (loaded, dirty)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedCombineShard {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub folds: Vec<FoldSummary>,
    pub fold_summaries: Vec<LgbmFoldMeta>,
    pub per_fold_gain: Vec<Vec<f64>>,
    pub per_fold_split: Vec<Vec<f64>>,
    pub model_sha256: String,
    pub signal_sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CombineShardCheckpoint {
    pub version: u32,
    pub plan_hash: String,
    pub total_folds: usize,
    pub shard_ranges: Vec<(usize, usize)>,
    pub factors: Option<Vec<CombineFactorMeta>>,
    #[serde(
        default,
        alias = "context_factors",
        skip_serializing_if = "Option::is_none"
    )]
    pub extra_factors: Option<Vec<CombineFactorMeta>>,
    pub completed: BTreeMap<usize, SavedCombineShard>,
}

impl CombineShardCheckpoint {
    pub fn new(plan_hash: String, total_folds: usize, ranges: &[Range<usize>]) -> Self {
        Self {
            version: SHARD_CHECKPOINT_VERSION,
            plan_hash,
            total_folds,
            shard_ranges: ranges.iter().map(|r| (r.start, r.end)).collect(),
            factors: None,
            extra_factors: None,
            completed: BTreeMap::new(),
        }
    }

    pub fn restore(
        raw: Option<&serde_json::Value>,
        plan_hash: &str,
        total_folds: usize,
        ranges: &[Range<usize>],
        blobs_dir: &Path,
    ) -> (Self, bool) {
        let expected_ranges: Vec<(usize, usize)> =
            ranges.iter().map(|r| (r.start, r.end)).collect();
        let fresh = || Self::new(plan_hash.to_owned(), total_folds, ranges);
        let Some(val) = raw else {
            return (fresh(), false);
        };
        let Ok(mut loaded) = serde_json::from_value::<Self>(val.clone()) else {
            return (fresh(), true);
        };
        if loaded.version != SHARD_CHECKPOINT_VERSION
            || loaded.plan_hash != plan_hash
            || loaded.total_folds != total_folds
            || loaded.shard_ranges != expected_ranges
            || (!loaded.completed.is_empty() && loaded.factors.is_none())
        {
            return (fresh(), true);
        }
        let mut dirty = false;
        loaded.completed.retain(|&idx, shard| {
            let Some(expected) = ranges.get(idx) else {
                dirty = true;
                return false;
            };
            let ok = shard.fold_start == expected.start
                && shard.fold_end == expected.end
                && verify_cas_shard_blobs(blobs_dir, &shard.model_sha256, &shard.signal_sha256);
            if !ok {
                dirty = true;
            }
            ok
        });
        if loaded.completed.is_empty()
            && (loaded.factors.is_some() || loaded.extra_factors.is_some())
        {
            loaded.factors = None;
            loaded.extra_factors = None;
            dirty = true;
        }
        (loaded, dirty)
    }
}

pub fn persist_shard_blobs(
    blobs_dir: &Path,
    model_bytes: &[u8],
    model_sha256: &str,
    signal_bytes: &[u8],
    signal_sha256: &str,
) -> Result<(), ProtoError> {
    verify_blob_sha256(model_bytes, model_sha256)?;
    verify_blob_sha256(signal_bytes, signal_sha256)?;
    let stored_model =
        put_blob(blobs_dir, model_bytes).map_err(|e| ProtoError::Storage(e.to_string()))?;
    if !stored_model.eq_ignore_ascii_case(model_sha256) {
        return Err(ProtoError::Invalid("shard model CAS digest mismatch"));
    }
    let stored_signal =
        put_blob(blobs_dir, signal_bytes).map_err(|e| ProtoError::Storage(e.to_string()))?;
    if !stored_signal.eq_ignore_ascii_case(signal_sha256) {
        return Err(ProtoError::Invalid("shard signal CAS digest mismatch"));
    }
    Ok(())
}

pub fn verify_cas_shard_blobs(blobs_dir: &Path, model_sha256: &str, signal_sha256: &str) -> bool {
    let model_ok = read_blob(blobs_dir, model_sha256)
        .is_ok_and(|bytes| verify_blob_sha256(&bytes, model_sha256).is_ok());
    if !model_ok {
        return false;
    }
    read_blob(blobs_dir, signal_sha256)
        .is_ok_and(|bytes| verify_blob_sha256(&bytes, signal_sha256).is_ok())
}

pub type PackedShardBlobs = (Vec<(BlobRef, BlobRef)>, Vec<u8>);

pub fn pack_cas_shard_blobs(
    blobs_dir: &Path,
    budget: usize,
    pairs: &[(&str, &str)],
) -> Result<PackedShardBlobs, ProtoError> {
    let mut refs = Vec::with_capacity(pairs.len());
    let mut blobs = Vec::new();
    for &(model_sha, signal_sha) in pairs {
        let model_bytes =
            read_blob(blobs_dir, model_sha).map_err(|e| ProtoError::Storage(e.to_string()))?;
        verify_blob_sha256(&model_bytes, model_sha)?;
        let signal_bytes =
            read_blob(blobs_dir, signal_sha).map_err(|e| ProtoError::Storage(e.to_string()))?;
        verify_blob_sha256(&signal_bytes, signal_sha)?;
        let next_total = blobs
            .len()
            .checked_add(model_bytes.len())
            .and_then(|n| n.checked_add(signal_bytes.len()))
            .ok_or(ProtoError::TooLarge)?;
        if next_total > budget {
            return Err(ProtoError::TooLarge);
        }
        let model_offset = u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?;
        let model_len = u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        blobs.extend_from_slice(&model_bytes);
        let signal_offset = u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?;
        let signal_len = u32::try_from(signal_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        blobs.extend_from_slice(&signal_bytes);
        refs.push((
            BlobRef {
                offset: model_offset,
                len: model_len,
            },
            BlobRef {
                offset: signal_offset,
                len: signal_len,
            },
        ));
    }
    Ok((refs, blobs))
}

#[allow(clippy::too_many_arguments)]
pub fn compute_combine_plan_hash(
    segment_start: TradeDate,
    segment_end: Option<TradeDate>,
    eval_template: &EvalConfig,
    combine_config: &qsuite_combine::CombineConfig,
    inputs: &[WireCombineInputFactor],
    extra_inputs: &[WireCombineInputFactor],
    factor_set_slices: &[qsuite_worker_proto::WireFactorSetSlice],
    fold_index_offset: usize,
    resolved_start: TradeDate,
    resolved_end: TradeDate,
    total_folds: usize,
    ranges: &[Range<usize>],
    snapshot_ref: Option<&str>,
) -> Result<String, qsuite_factor_service::FactorServiceError> {
    let mut payload = serde_json::json!({
        "segment_start": segment_start.to_string(),
        "segment_end": segment_end.map(|d| d.to_string()),
        "eval_template": eval_template,
        "combine_config": combine_config,
        "inputs": inputs,
        "extra_inputs": extra_inputs,
        "factor_set_slices": factor_set_slices,
        "fold_index_offset": fold_index_offset,
        "resolved_start": resolved_start.to_string(),
        "resolved_end": resolved_end.to_string(),
        "total_folds": total_folds,
        "shard_ranges": ranges.iter().map(|r| (r.start, r.end)).collect::<Vec<_>>(),
        "snapshot_ref": snapshot_ref,
    });
    if combine_config.feature_neutralize.is_some() {
        payload["feature_neutralize_version"] =
            qsuite_factor_types::combine::FEATURE_NEUTRALIZE_VERSION.into();
    }
    let bytes = serde_json::to_vec(&payload)?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}
