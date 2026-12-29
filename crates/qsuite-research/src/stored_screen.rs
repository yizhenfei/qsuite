//! Immutable, content-addressed history shared by arena import, GRU and GP.
use super::*;

pub(super) struct StoredScreen<'a> {
    store: &'a FactorService,
    pub(super) hash: String,
    pub(super) dims: (usize, usize),
    groups: Vec<Vec<i64>>,
    shas: BTreeMap<i64, String>,
    shards: Vec<LogicalScreenShard>,
}

impl<'a> StoredScreen<'a> {
    pub(super) fn new(
        store: &'a FactorService,
        meta: &ContextMeta,
        shas: BTreeMap<i64, String>,
    ) -> Self {
        let total = DEFAULT_SCREEN_SHARDS;
        let mut groups = vec![Vec::new(); total];
        for &id in shas.keys() {
            groups[screen_shard_index(id, total)].push(id);
        }
        let dims = meta.expected_dims;
        let bytes = dims.0.saturating_mul(dims.1).max(1024).saturating_add(4096);
        let shards = groups
            .iter()
            .enumerate()
            .filter(|(_, ids)| !ids.is_empty())
            .map(|(idx, ids)| LogicalScreenShard {
                shard_id: idx as u32,
                total_shards: total as u32,
                probe_base_revision: None,
                target_revision: compute_screen_shard_revision(
                    &meta.fp_config_hash,
                    idx,
                    total,
                    ids.iter().map(|&id| (id, Some(shas[&id].as_str()))),
                ),
                representative_count: ids.len(),
                estimated_bytes: (ids.len() as u64).saturating_mul(bytes as u64),
            })
            .collect();
        Self {
            store,
            hash: meta.fp_config_hash.clone(),
            dims,
            groups,
            shas,
            shards,
        }
    }

    pub(super) fn shards(&self, probe: bool) -> Vec<LogicalScreenShard> {
        let mut shards = self.shards.clone();
        if probe {
            for shard in &mut shards {
                shard.probe_base_revision = Some(shard.target_revision);
            }
        }
        shards
    }

    pub(super) fn shard_for(&self, id: i64) -> Option<u32> {
        self.shas
            .contains_key(&id)
            .then(|| screen_shard_index(id, self.groups.len()) as u32)
    }

    pub(super) fn replace(&mut self, id: i64, sha: String) {
        self.shas.insert(id, sha);
        let total = self.groups.len();
        let idx = screen_shard_index(id, total);
        let revision = compute_screen_shard_revision(
            &self.hash,
            idx,
            total,
            self.groups[idx]
                .iter()
                .map(|&id| (id, Some(self.shas[&id].as_str()))),
        );
        if let Some(shard) = self.shards.iter_mut().find(|s| s.shard_id as usize == idx) {
            shard.target_revision = revision;
        }
    }
}

impl ScreenShardProvider for StoredScreen<'_> {
    fn delta_for(&self, _: u32, _: u64) -> Option<ScreenShardDelta> {
        None
    }

    fn full_ids(
        &self,
        shard_id: u32,
        range: std::ops::Range<usize>,
    ) -> std::result::Result<Vec<i64>, ProtoError> {
        let ids = self
            .groups
            .get(shard_id as usize)
            .ok_or(ProtoError::Invalid("unknown logical shard"))?;
        Ok(ids[range.start.min(ids.len())..range.end.min(ids.len())].to_vec())
    }

    fn load_reps(
        &self,
        ids: &[i64],
        max_expanded_bytes: usize,
        max_blob_bytes: usize,
        stop: &AtomicBool,
    ) -> std::result::Result<(usize, ScreenRepChunk), ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        // Release the SQLite reader before loading any CAS blocks.
        let batch = &ids[..ids.len().min(64)];
        let rows = self
            .store
            .list_fingerprints(&self.hash, batch)
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        let mut by_id: BTreeMap<_, _> = rows.into_iter().map(|r| (r.factor_id, r)).collect();
        let blobs_dir = self.store.blobs_dir();
        let mut reps = Vec::new();
        let mut builder = BlobAttachmentBuilder::with_max_bytes(max_blob_bytes.max(1));
        let mut remaining = max_expanded_bytes.max(1);
        for &id in batch {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let rec = by_id.remove(&id).ok_or_else(|| {
                ProtoError::Storage(format!(
                    "missing representative fingerprint blob for factor #{id}"
                ))
            })?;
            if rec.fp_config_hash.as_str() != self.hash
                || (rec.security_count, rec.sample_days) != self.dims
            {
                return Err(ProtoError::Storage(format!(
                    "fingerprint context mismatch for factor #{id}"
                )));
            }
            if self.shas.get(&id).map(String::as_str) != Some(rec.blob_sha256.as_str()) {
                return Err(ProtoError::Storage(format!(
                    "fingerprint blob sha256 mismatch for factor #{id}"
                )));
            }
            let size = rec
                .sample_days
                .checked_mul(rec.security_count)
                .ok_or(ProtoError::TooLarge)?;
            if size > remaining {
                if reps.is_empty() {
                    return Err(ProtoError::TooLarge);
                }
                break;
            }
            // The builder checks the byte limit before appending, so an over-budget
            // item leaves the preceding attachments untouched.
            let fingerprint = match pack_wire_fingerprint(&rec, &blobs_dir, &mut builder) {
                Ok(fp) => fp,
                Err(ProtoError::TooLarge) if !reps.is_empty() => break,
                Err(e) => return Err(e),
            };
            remaining -= size;
            reps.push(WireCurationRep {
                factor_id: id,
                fingerprint,
            });
        }
        Ok((
            reps.len(),
            ScreenRepChunk {
                reps,
                blobs: builder.into_bytes(),
            },
        ))
    }
}
