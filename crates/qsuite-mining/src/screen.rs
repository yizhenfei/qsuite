use crate::ComputeBackend;
use qsuite_factor_store::{FactorStore, RawFingerprintRow};
use qsuite_worker_proto::{
    BlobRef, ComputeKind, ContextMeta, DEFAULT_SCREEN_SHARDS, FingerprintEncoding,
    LogicalScreenShard, MAX_MESSAGE_BYTES, ProtoError, ScreenRepChunk, ScreenShardDelta,
    ScreenShardProvider, WireCurationRep, WireFingerprint, compute_screen_shard_revision,
    screen_shard_index,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};

const MAX_REVISION_JOURNAL: usize = 8;
const LOAD_REPS_BATCH: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct RawCandidateFingerprint {
    pub wire: WireFingerprint,
    pub blob: Vec<u8>,
}

impl RawCandidateFingerprint {
    pub fn from_wire(mut wire: WireFingerprint, src_blobs: &[u8]) -> Result<Self, ProtoError> {
        let bytes = wire.data.bytes(src_blobs)?.to_vec();
        wire.data.offset = 0;
        wire.data.len = bytes.len() as u32;
        Ok(Self { wire, blob: bytes })
    }

    pub fn is_zlib(&self) -> bool {
        self.wire.encoding == FingerprintEncoding::Zlib
    }

    pub fn expected_dims(&self) -> (usize, usize) {
        (self.wire.security_count, self.wire.sample_days)
    }

    pub fn expanded_len(&self) -> Result<usize, ProtoError> {
        self.wire.expanded_len()
    }

    pub fn push_into(&self, dst_blobs: &mut Vec<u8>) -> Result<WireFingerprint, ProtoError> {
        let len = self.blob.len();
        if dst_blobs.len().saturating_add(len) > MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let offset = u32::try_from(dst_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
        let mut wire = self.wire.clone();
        wire.data = BlobRef {
            offset,
            len: len as u32,
        };
        dst_blobs.extend_from_slice(&self.blob);
        Ok(wire)
    }
}

pub(crate) struct SupplyGuard<'a> {
    backend: &'a mut dyn ComputeBackend,
    kind: ComputeKind,
}

impl<'a> SupplyGuard<'a> {
    pub fn new(
        backend: &'a mut dyn ComputeBackend,
        kind: ComputeKind,
        units: usize,
        parallelism: usize,
    ) -> Self {
        backend.report_supply(kind, units, parallelism);
        Self { backend, kind }
    }

    pub fn backend(&mut self) -> &mut dyn ComputeBackend {
        self.backend
    }
}

impl Drop for SupplyGuard<'_> {
    fn drop(&mut self) {
        self.backend.report_supply(self.kind, 0, 0);
    }
}

#[derive(Clone, Debug)]
struct ShardDelta {
    base_revision: u64,
    added: BTreeSet<i64>,
    removed: BTreeSet<i64>,
}

#[derive(Default, Clone, Debug)]
struct ShardState {
    committed_revision: Option<u64>,
    committed_members: BTreeMap<i64, String>,
    history: VecDeque<ShardDelta>,
    /// True once a factor has been added locally without being committed in this session.
    /// Prevents emitting a speculative warm probe for brand-new shards created mid-run.
    has_unsynced_add: bool,
}

impl ShardState {
    fn diff_from_committed(&self, current: &BTreeMap<i64, &str>) -> (BTreeSet<i64>, BTreeSet<i64>) {
        let mut added = BTreeSet::new();
        let mut removed = BTreeSet::new();
        for (&id, old_sha) in &self.committed_members {
            match current.get(&id) {
                None => {
                    removed.insert(id);
                }
                Some(&new_sha) if new_sha != old_sha.as_str() => {
                    removed.insert(id);
                    added.insert(id);
                }
                Some(_) => {}
            }
        }
        for &id in current.keys() {
            if !self.committed_members.contains_key(&id) {
                added.insert(id);
            }
        }
        (added, removed)
    }

    fn delta_for(
        &self,
        base_revision: u64,
        current: &BTreeMap<i64, &str>,
    ) -> Option<ScreenShardDelta> {
        if base_revision == 0 {
            return None;
        }
        let committed = self.committed_revision?;
        let (pending_added, pending_removed) = self.diff_from_committed(current);
        if base_revision == committed {
            return Some(ScreenShardDelta {
                base_revision,
                added_ids: pending_added.into_iter().collect(),
                removed_ids: pending_removed.into_iter().collect(),
            });
        }
        let start = self
            .history
            .iter()
            .position(|entry| entry.base_revision == base_revision)?;
        let mut added = BTreeSet::new();
        let mut removed = BTreeSet::new();
        for entry in self.history.iter().skip(start) {
            for &id in &entry.removed {
                added.remove(&id);
                removed.insert(id);
            }
            for &id in &entry.added {
                added.insert(id);
            }
        }
        for &id in &pending_removed {
            added.remove(&id);
            removed.insert(id);
        }
        for &id in &pending_added {
            added.insert(id);
        }
        Some(ScreenShardDelta {
            base_revision,
            added_ids: added.into_iter().collect(),
            removed_ids: removed.into_iter().collect(),
        })
    }

    fn commit(&mut self, target_revision: u64, members: BTreeMap<i64, String>) {
        if self.committed_revision == Some(target_revision) && self.committed_members == members {
            self.has_unsynced_add = false;
            return;
        }
        let current_refs: BTreeMap<i64, &str> =
            members.iter().map(|(&id, s)| (id, s.as_str())).collect();
        let (added, removed) = self.diff_from_committed(&current_refs);
        if let Some(base_revision) = self.committed_revision
            && base_revision != target_revision
        {
            self.history.push_back(ShardDelta {
                base_revision,
                added,
                removed,
            });
            while self.history.len() > MAX_REVISION_JOURNAL {
                self.history.pop_front();
            }
        } else {
            self.history.clear();
        }
        self.committed_revision = Some(target_revision);
        self.committed_members = members;
        self.has_unsynced_add = false;
    }
}

pub(crate) struct ScreenPlan {
    pub logical_shards: Vec<LogicalScreenShard>,
    pub groups: Vec<Vec<i64>>,
    pub shard_members: Vec<BTreeMap<i64, String>>,
    pub deltas: Vec<Option<ScreenShardDelta>>,
}

pub(crate) struct MiningScreenLibrary {
    shards: Vec<ShardState>,
    total_shards: usize,
    sample_fp_bytes: usize,
}

impl Default for MiningScreenLibrary {
    fn default() -> Self {
        Self::new(DEFAULT_SCREEN_SHARDS)
    }
}

impl MiningScreenLibrary {
    pub fn new(total_shards: usize) -> Self {
        let count = total_shards.max(1);
        Self {
            shards: (0..count).map(|_| ShardState::default()).collect(),
            total_shards: count,
            sample_fp_bytes: 340 * 1024,
        }
    }

    pub fn reset(&mut self) {
        self.shards = (0..self.total_shards)
            .map(|_| ShardState::default())
            .collect();
    }

    pub fn mark_added_local(&mut self, factor_id: i64) {
        let idx = screen_shard_index(factor_id, self.total_shards);
        if self.shards[idx].committed_revision.is_none() {
            self.shards[idx].has_unsynced_add = true;
        }
    }

    pub fn set_sample_fp_bytes(&mut self, bytes: usize) {
        self.sample_fp_bytes = bytes.max(1024);
    }

    pub fn plan(
        &self,
        fp_config_hash: &str,
        accepted_meta: &BTreeMap<i64, (String, usize)>,
        has_candidates: bool,
    ) -> ScreenPlan {
        let total = self.total_shards;
        let mut groups: Vec<Vec<i64>> = vec![Vec::new(); total];
        let mut shard_members: Vec<BTreeMap<i64, String>> = vec![BTreeMap::new(); total];
        for (&id, (sha, _)) in accepted_meta {
            let idx = screen_shard_index(id, total);
            groups[idx].push(id);
            shard_members[idx].insert(id, sha.clone());
        }
        let has_non_empty = groups
            .iter()
            .enumerate()
            .any(|(i, ids)| !ids.is_empty() || !self.shards[i].committed_members.is_empty());

        let mut logical_shards = Vec::with_capacity(total);
        let mut deltas = vec![None; total];
        for (idx, ids) in groups.iter().enumerate() {
            let state = &self.shards[idx];
            let was_committed_non_empty = !state.committed_members.is_empty();
            if ids.is_empty()
                && !was_committed_non_empty
                && (has_non_empty || idx != 0 || !has_candidates)
            {
                continue;
            }
            let target_revision = compute_screen_shard_revision(
                fp_config_hash,
                idx,
                total,
                ids.iter()
                    .map(|&id| (id, shard_members[idx].get(&id).map(String::as_str))),
            );
            let current_refs: BTreeMap<i64, &str> = shard_members[idx]
                .iter()
                .map(|(&id, s)| (id, s.as_str()))
                .collect();
            let probe_base_revision = state.committed_revision.or_else(|| {
                (!ids.is_empty() && !state.has_unsynced_add).then_some(target_revision)
            });
            if let Some(base_rev) = probe_base_revision {
                deltas[idx] = if state.committed_revision == Some(base_rev) {
                    state.delta_for(base_rev, &current_refs)
                } else if base_rev == target_revision {
                    Some(ScreenShardDelta {
                        base_revision: base_rev,
                        added_ids: Vec::new(),
                        removed_ids: Vec::new(),
                    })
                } else {
                    None
                };
            }
            let estimated_bytes =
                (ids.len() as u64).saturating_mul(self.sample_fp_bytes.saturating_add(4096) as u64);
            logical_shards.push(LogicalScreenShard {
                shard_id: idx as u32,
                total_shards: total as u32,
                probe_base_revision,
                target_revision,
                representative_count: ids.len(),
                estimated_bytes,
            });
        }
        ScreenPlan {
            logical_shards,
            groups,
            shard_members,
            deltas,
        }
    }

    pub fn commit_plan(&mut self, plan: &ScreenPlan) {
        for shard in &plan.logical_shards {
            let idx = shard.shard_id as usize;
            self.shards[idx].commit(shard.target_revision, plan.shard_members[idx].clone());
        }
    }

    #[cfg(test)]
    pub fn shard_delta_for(
        &self,
        shard_id: usize,
        base_revision: u64,
        members: &BTreeMap<i64, String>,
    ) -> Option<ScreenShardDelta> {
        let refs: BTreeMap<i64, &str> = members.iter().map(|(&id, s)| (id, s.as_str())).collect();
        self.shards.get(shard_id)?.delta_for(base_revision, &refs)
    }
}

pub(crate) struct MiningShardProvider<'a> {
    store: &'a FactorStore,
    meta: &'a ContextMeta,
    groups: &'a [Vec<i64>],
    deltas: &'a [Option<ScreenShardDelta>],
    expected_members: &'a [BTreeMap<i64, String>],
    library: &'a MiningScreenLibrary,
}

impl<'a> MiningShardProvider<'a> {
    pub fn new(
        store: &'a FactorStore,
        meta: &'a ContextMeta,
        plan: &'a ScreenPlan,
        library: &'a MiningScreenLibrary,
    ) -> Self {
        Self {
            store,
            meta,
            groups: &plan.groups,
            deltas: &plan.deltas,
            expected_members: &plan.shard_members,
            library,
        }
    }
}

impl ScreenShardProvider for MiningShardProvider<'_> {
    fn delta_for(&self, shard_id: u32, base_revision: u64) -> Option<ScreenShardDelta> {
        let idx = shard_id as usize;
        if let Some(d) = self.deltas.get(idx).and_then(|d| d.as_ref())
            && d.base_revision == base_revision
        {
            return Some(d.clone());
        }
        let members = self.expected_members.get(idx)?;
        let refs: BTreeMap<i64, &str> = members.iter().map(|(&id, s)| (id, s.as_str())).collect();
        self.library
            .shards
            .get(idx)
            .and_then(|s| s.delta_for(base_revision, &refs))
    }

    fn full_ids(
        &self,
        shard_id: u32,
        range: std::ops::Range<usize>,
    ) -> Result<Vec<i64>, ProtoError> {
        let Some(ids) = self.groups.get(shard_id as usize) else {
            return Err(ProtoError::Invalid("unknown logical shard"));
        };
        let start = range.start.min(ids.len());
        let end = range.end.min(ids.len());
        Ok(ids[start..end].to_vec())
    }

    fn load_reps(
        &self,
        ids: &[i64],
        max_expanded_bytes: usize,
        max_blob_bytes: usize,
        stop: &AtomicBool,
    ) -> Result<(usize, ScreenRepChunk), ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if ids.is_empty() {
            return Ok((0, ScreenRepChunk::default()));
        }
        let max_expanded = max_expanded_bytes.max(1);
        let max_blob = max_blob_bytes.max(1);
        let batch_cap = ids.len().min(LOAD_REPS_BATCH);
        let batch = &ids[..batch_cap];
        let rows = self
            .store
            .load_raw_fingerprint_rows(&self.meta.fp_config_hash, batch)
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        let mut by_id: BTreeMap<i64, RawFingerprintRow> =
            rows.into_iter().map(|row| (row.factor_id, row)).collect();
        let mut reps = Vec::new();
        let mut blobs = Vec::new();
        let mut expanded = 0usize;
        let mut consumed = 0usize;
        for &id in batch {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let Some(row) = by_id.remove(&id) else {
                return Err(ProtoError::Storage(format!(
                    "missing representative fingerprint blob for factor #{id}"
                )));
            };
            if row.fp_config_hash != self.meta.fp_config_hash
                || (row.security_count, row.sample_days) != self.meta.expected_dims
            {
                return Err(ProtoError::Storage(format!(
                    "fingerprint context mismatch for factor #{id}"
                )));
            }
            if let Some(expected_sha) = self
                .expected_members
                .get(screen_shard_index(id, self.expected_members.len()))
                .and_then(|m| m.get(&id))
                && row.blob_sha256 != *expected_sha
            {
                return Err(ProtoError::Storage(format!(
                    "fingerprint blob sha256 mismatch for factor #{id}"
                )));
            }
            let blob_len = row.compressed_blob.len();
            let est = row
                .sample_days
                .checked_mul(row.security_count)
                .ok_or(ProtoError::TooLarge)?
                .max(blob_len);
            if consumed > 0
                && (expanded.saturating_add(est) > max_expanded
                    || blobs.len().saturating_add(blob_len) > max_blob)
            {
                break;
            }
            if est > max_expanded || blob_len > max_blob {
                return Err(ProtoError::TooLarge);
            }
            let neutralize = row
                .neutralize
                .parse()
                .map_err(|e| ProtoError::Storage(format!("invalid neutralize mode: {e}")))?;
            let data = BlobRef {
                offset: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
                len: u32::try_from(blob_len).map_err(|_| ProtoError::TooLarge)?,
            };
            let expanded_len = row
                .sample_days
                .checked_mul(row.security_count)
                .ok_or(ProtoError::Invalid("fingerprint dimensions"))?;
            let blob_sha256 = {
                use sha2::{Digest, Sha256};
                format!("{:x}", Sha256::digest(&row.compressed_blob))
            };
            let wire = WireFingerprint {
                fp_config_hash: row.fp_config_hash,
                data_latest_date: row.data_latest_date,
                start_date: row.start_date,
                end_date: row.end_date,
                universe: row.universe,
                neutralize,
                sample_days: row.sample_days,
                security_count: row.security_count,
                coverage_ratio: row.coverage_ratio,
                encoding: FingerprintEncoding::Zlib,
                expanded_len,
                blob_sha256,
                data,
            };
            wire.expanded_len()?;
            blobs.extend_from_slice(&row.compressed_blob);
            expanded = expanded.saturating_add(est);
            reps.push(WireCurationRep {
                factor_id: id,
                fingerprint: wire,
            });
            consumed += 1;
        }
        Ok((consumed, ScreenRepChunk { reps, blobs }))
    }
}

/// Passthrough single-shard provider for incremental recheck against newly added factors.
pub(crate) struct RecheckShardProvider<'a> {
    store: &'a FactorStore,
    meta: &'a ContextMeta,
    ids: &'a [i64],
}

impl<'a> RecheckShardProvider<'a> {
    pub fn new(store: &'a FactorStore, meta: &'a ContextMeta, ids: &'a [i64]) -> Self {
        Self { store, meta, ids }
    }
}

impl ScreenShardProvider for RecheckShardProvider<'_> {
    fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
        None
    }

    fn full_ids(
        &self,
        shard_id: u32,
        range: std::ops::Range<usize>,
    ) -> Result<Vec<i64>, ProtoError> {
        if shard_id != 0 {
            return Err(ProtoError::Invalid("unknown recheck shard"));
        }
        let start = range.start.min(self.ids.len());
        let end = range.end.min(self.ids.len());
        Ok(self.ids[start..end].to_vec())
    }

    fn load_reps(
        &self,
        ids: &[i64],
        max_expanded_bytes: usize,
        max_blob_bytes: usize,
        stop: &AtomicBool,
    ) -> Result<(usize, ScreenRepChunk), ProtoError> {
        let dummy_groups = [self.ids.to_vec()];
        let dummy_deltas = [None];
        let dummy_members = [BTreeMap::new()];
        let dummy_lib = MiningScreenLibrary::new(1);
        let inner = MiningShardProvider {
            store: self.store,
            meta: self.meta,
            groups: &dummy_groups,
            deltas: &dummy_deltas,
            expected_members: &dummy_members,
            library: &dummy_lib,
        };
        inner.load_reps(ids, max_expanded_bytes, max_blob_bytes, stop)
    }
}
