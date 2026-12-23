use super::*;

#[cfg(test)]
mod tests;

type ScreenResult<T> = std::result::Result<T, ProtoError>;
type Matches = Vec<Vec<CoarseMatchWire>>;

pub(super) const DEFAULT_LOGICAL_SHARDS: usize = DEFAULT_SCREEN_SHARDS;
const MAX_REVISION_JOURNAL: usize = 8;

#[derive(Default)]
struct ShardDeltaEntry {
    base_revision: u64,
    added: BTreeSet<i64>,
    removed: BTreeSet<i64>,
}

#[derive(Default)]
struct Shard {
    committed_revision: Option<u64>,
    pending_added: BTreeSet<i64>,
    pending_removed: BTreeSet<i64>,
    /// Bounded history of transitions leading to `committed_revision`, oldest first.
    history: VecDeque<ShardDeltaEntry>,
}

impl Shard {
    fn has_pending_delta(&self) -> bool {
        !self.pending_added.is_empty() || !self.pending_removed.is_empty()
    }

    fn record_commit(&mut self, target_revision: u64) {
        if self.committed_revision == Some(target_revision)
            && self.pending_added.is_empty()
            && self.pending_removed.is_empty()
        {
            return;
        }
        if let Some(base_revision) = self.committed_revision
            && base_revision != target_revision
        {
            let entry = ShardDeltaEntry {
                base_revision,
                added: std::mem::take(&mut self.pending_added),
                removed: std::mem::take(&mut self.pending_removed),
            };
            self.history.push_back(entry);
            while self.history.len() > MAX_REVISION_JOURNAL {
                self.history.pop_front();
            }
        } else {
            self.pending_added.clear();
            self.pending_removed.clear();
            self.history.clear();
        }
        self.committed_revision = Some(target_revision);
    }

    /// Computes net delta from `base_revision` to the current target set (including pending edits).
    fn delta_from(&self, base_revision: u64) -> Option<ScreenShardDelta> {
        if base_revision == 0 {
            return None;
        }
        let committed = self.committed_revision?;
        if base_revision == committed {
            return Some(ScreenShardDelta {
                base_revision,
                added_ids: self.pending_added.iter().copied().collect(),
                removed_ids: self.pending_removed.iter().copied().collect(),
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
                if !added.remove(&id) {
                    removed.insert(id);
                }
            }
            for &id in &entry.added {
                removed.remove(&id);
                added.insert(id);
            }
        }
        for &id in &self.pending_removed {
            if !added.remove(&id) {
                removed.insert(id);
            }
        }
        for &id in &self.pending_added {
            removed.remove(&id);
            added.insert(id);
        }
        Some(ScreenShardDelta {
            base_revision,
            added_ids: added.into_iter().collect(),
            removed_ids: removed.into_iter().collect(),
        })
    }
}

pub(super) struct RepLibrary {
    pub(super) active_ids: BTreeSet<i64>,
    pub(super) unpersisted: BTreeMap<i64, qsuite_factor_types::eval::CompressedFingerprint>,
    pub(super) fingerprints: HashMap<i64, FactorSetFingerprint>,
    shards: Vec<Shard>,
    logical_shards: usize,
    sample_fp_bytes: usize,
    version: u64,
}

impl Default for RepLibrary {
    fn default() -> Self {
        Self::with_logical_shards(DEFAULT_LOGICAL_SHARDS)
    }
}

pub(super) fn compute_shard_revision(
    hash: &str,
    shard_idx: usize,
    total_shards: usize,
    ids_in_shard: impl IntoIterator<Item = i64>,
    fingerprints: &HashMap<i64, FactorSetFingerprint>,
) -> u64 {
    compute_screen_shard_revision(
        hash,
        shard_idx,
        total_shards,
        ids_in_shard
            .into_iter()
            .map(|id| (id, fingerprints.get(&id).map(|m| m.blob_sha256.as_str()))),
    )
}

fn shard_index(id: i64, total: usize) -> usize {
    screen_shard_index(id, total)
}

fn storage(error: FactorServiceError) -> ProtoError {
    ProtoError::Storage(error.to_string())
}

struct LibraryProvider<'a> {
    store: &'a FactorService,
    hash: &'a str,
    groups: &'a [Vec<i64>],
    unpersisted: &'a BTreeMap<i64, qsuite_factor_types::eval::CompressedFingerprint>,
    shards: &'a [Shard],
}

impl ScreenShardProvider for LibraryProvider<'_> {
    fn delta_for(&self, shard_id: u32, base_revision: u64) -> Option<ScreenShardDelta> {
        self.shards
            .get(shard_id as usize)
            .and_then(|shard| shard.delta_from(base_revision))
    }

    fn full_ids(&self, shard_id: u32, range: std::ops::Range<usize>) -> ScreenResult<Vec<i64>> {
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
    ) -> ScreenResult<(usize, ScreenRepChunk)> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if ids.is_empty() {
            return Ok((0, ScreenRepChunk::default()));
        }
        let max_expanded = max_expanded_bytes.max(1);
        let max_blob = max_blob_bytes.max(1);
        // Load a bounded metadata batch so we never hold a DB read tx across network I/O
        // or pull an entire large shard into memory at once.
        let batch_cap = ids.len().min(64);
        let batch = &ids[..batch_cap];
        let db_ids: Vec<i64> = batch
            .iter()
            .copied()
            .filter(|id| !self.unpersisted.contains_key(id))
            .collect();
        let mut by_id: BTreeMap<i64, qsuite_factor_types::FingerprintRecord> = if db_ids.is_empty()
        {
            BTreeMap::new()
        } else {
            self.store
                .list_fingerprints(self.hash, &db_ids)
                .map_err(storage)?
                .into_iter()
                .map(|r| (r.factor_id, r))
                .collect()
        };
        let blobs_dir = self.store.blobs_dir();
        let mut reps = Vec::new();
        let mut builder = BlobAttachmentBuilder::with_max_bytes(max_blob);
        let mut expanded = 0usize;
        let mut consumed = 0usize;
        for &id in batch {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            if let Some(fp) = self.unpersisted.get(&id) {
                let est = fp.expanded_len;
                let blob_len = fp.blob_bytes.len();
                if consumed > 0
                    && (expanded.saturating_add(est) > max_expanded
                        || builder.len().saturating_add(blob_len) > max_blob)
                {
                    break;
                }
                if est > max_expanded || blob_len > max_blob {
                    return Err(ProtoError::TooLarge);
                }
                let data = builder.attach_bytes(fp.blob_sha256.as_str(), &fp.blob_bytes)?;
                let wire = WireFingerprint {
                    fp_config_hash: fp.fp_config_hash.as_str().to_owned(),
                    data_latest_date: fp.data_latest_date.to_string(),
                    start_date: fp.start_date.to_string(),
                    end_date: fp.end_date.to_string(),
                    universe: fp.universe.clone(),
                    neutralize: fp.neutralize,
                    sample_days: fp.sample_days,
                    security_count: fp.security_count,
                    coverage_ratio: fp.coverage_ratio,
                    encoding: FingerprintEncoding::Zlib,
                    expanded_len: fp.expanded_len,
                    blob_sha256: fp.blob_sha256.as_str().to_owned(),
                    data,
                };
                expanded = expanded.saturating_add(est);
                reps.push(WireCurationRep {
                    factor_id: id,
                    fingerprint: wire,
                });
                consumed += 1;
            } else {
                let rec = by_id
                    .remove(&id)
                    .ok_or(ProtoError::Invalid("missing representative fingerprint"))?;
                let est = rec.sample_days.saturating_mul(rec.security_count).max(1);
                if consumed > 0 && expanded.saturating_add(est) > max_expanded {
                    break;
                }
                if est > max_expanded {
                    return Err(ProtoError::TooLarge);
                }
                let snap = builder.clone();
                let wire = match pack_wire_fingerprint(&rec, &blobs_dir, &mut builder) {
                    Ok(w) => w,
                    Err(ProtoError::TooLarge) if consumed > 0 => {
                        builder = snap;
                        break;
                    }
                    Err(e) => return Err(e),
                };
                expanded = expanded.saturating_add(est);
                reps.push(WireCurationRep {
                    factor_id: id,
                    fingerprint: wire,
                });
                consumed += 1;
            }
        }
        Ok((
            consumed,
            ScreenRepChunk {
                reps,
                blobs: builder.into_bytes(),
            },
        ))
    }
}

impl RepLibrary {
    pub(super) fn with_logical_shards(logical_shards: usize) -> Self {
        let count = logical_shards.max(1);
        Self {
            active_ids: BTreeSet::new(),
            unpersisted: BTreeMap::new(),
            fingerprints: HashMap::new(),
            shards: (0..count).map(|_| Shard::default()).collect(),
            logical_shards: count,
            sample_fp_bytes: 340 * 1024,
            version: 0,
        }
    }

    pub(super) fn ensure_shards(&mut self) {
        if self.shards.len() != self.logical_shards {
            self.shards = (0..self.logical_shards).map(|_| Shard::default()).collect();
        }
    }

    pub(super) fn add(&mut self, id: i64, fp: qsuite_factor_types::eval::CompressedFingerprint) {
        self.unpersisted.insert(id, fp);
        self.add_persisted(id);
    }

    pub(super) fn add_persisted(&mut self, id: i64) {
        self.ensure_shards();
        let inserted = self.active_ids.insert(id);
        let idx = shard_index(id, self.logical_shards);
        let shard = &mut self.shards[idx];
        let removed_pending = shard.pending_removed.remove(&id);
        let added_pending = shard.pending_added.insert(id);
        if inserted || removed_pending || added_pending {
            self.version = self.version.wrapping_add(1);
        }
    }

    pub(super) fn remove(&mut self, id: i64) {
        self.ensure_shards();
        let existed = self.active_ids.remove(&id);
        self.unpersisted.remove(&id);
        let idx = shard_index(id, self.logical_shards);
        let shard = &mut self.shards[idx];
        if !shard.pending_added.remove(&id) && existed {
            shard.pending_removed.insert(id);
        }
        if existed {
            self.version = self.version.wrapping_add(1);
        }
    }

    pub(super) fn needs_flush(&self) -> bool {
        self.shards.iter().any(Shard::has_pending_delta)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "curation screen coordinator carrying backend, shard scope, threshold, and signed mode"
    )]
    pub(super) fn screen(
        &mut self,
        store: &FactorService,
        backend: &mut dyn KernelBackend,
        domain: &str,
        hash: &str,
        candidates: &[WireCurationRep],
        blobs: &[u8],
        threshold: f64,
        signed: bool,
        fp_cfg: FingerprintConfig,
        stop: Option<&AtomicBool>,
    ) -> ScreenResult<Matches> {
        let idle = AtomicBool::new(false);
        let stop = stop.unwrap_or(&idle);
        self.ensure_shards();
        if let Some(first) = candidates.first() {
            let fp = &first.fingerprint;
            self.sample_fp_bytes = fp.security_count.saturating_mul(fp.sample_days).max(1024);
        }
        if candidates.is_empty() && !self.needs_flush() {
            return Ok(Vec::new());
        }
        let mut candidate_blobs = Vec::new();
        let packed_candidates = append_candidate_slice(candidates, blobs, &mut candidate_blobs)?;
        let expected_dims = candidates
            .first()
            .map(|c| (c.fingerprint.security_count, c.fingerprint.sample_days));

        let total = self.logical_shards;
        let mut groups = vec![Vec::new(); total];
        for &id in &self.active_ids {
            groups[shard_index(id, total)].push(id);
        }
        let has_non_empty = groups
            .iter()
            .enumerate()
            .any(|(i, ids)| !ids.is_empty() || self.shards[i].has_pending_delta());
        let mut logical_shards = Vec::with_capacity(total);
        for (idx, ids) in groups.iter().enumerate() {
            if ids.is_empty()
                && !self.shards[idx].has_pending_delta()
                && (has_non_empty || idx != 0 || candidates.is_empty())
            {
                continue;
            }
            let target_revision =
                compute_shard_revision(hash, idx, total, ids.iter().copied(), &self.fingerprints);
            let probe_base_revision = self.shards[idx].committed_revision.or_else(|| {
                (!ids.is_empty()
                    && !self.shards[idx].has_pending_delta()
                    && ids.iter().all(|id| !self.unpersisted.contains_key(id)))
                .then_some(target_revision)
            });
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
        let version_before = self.version;
        let mut merged: Matches = vec![Vec::new(); packed_candidates.len()];
        let provider = LibraryProvider {
            store,
            hash,
            groups: &groups,
            unpersisted: &self.unpersisted,
            shards: &self.shards,
        };
        let req = LogicalScreenRequest {
            domain: domain.to_owned(),
            snapshot_ref: None,
            fp_config_hash: hash.to_owned(),
            expected_dims,
            threshold,
            fp: fp_cfg,
            include_intra_candidates: true,
            signed,
            shards: logical_shards.clone(),
            candidates: packed_candidates,
            candidate_blobs,
        };
        backend.execute_screen_stream(req, &provider, stop, &mut |chunk| {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            if chunk.matches.len() != chunk.candidate_range.len()
                || chunk.candidate_range.end > merged.len()
            {
                return Err(ProtoError::Invalid("curation screen response"));
            }
            for (dest, hits) in merged[chunk.candidate_range].iter_mut().zip(chunk.matches) {
                dest.extend(hits);
            }
            Ok(StreamDecision::Continue)
        })?;
        // Commit shard revision transitions only if representative membership did not drift.
        if self.version == version_before {
            for shard in &logical_shards {
                self.shards[shard.shard_id as usize].record_commit(shard.target_revision);
            }
        }
        for hits in &mut merged {
            if signed {
                hits.sort_by(|a, b| {
                    b.approx_corr
                        .total_cmp(&a.approx_corr)
                        .then(a.id.cmp(&b.id))
                });
            } else {
                hits.sort_by(|a, b| {
                    b.approx_abs_corr
                        .total_cmp(&a.approx_abs_corr)
                        .then(a.id.cmp(&b.id))
                });
            }
            hits.dedup_by_key(|h| h.id);
        }
        Ok(merged)
    }
}
