use super::*;
use sha2::{Digest, Sha256};
use std::{sync::mpsc, thread};

#[cfg(test)]
mod tests;

type ScreenResult<T> = std::result::Result<T, ProtoError>;
type Matches = Vec<Vec<CoarseMatchWire>>;

#[derive(Default)]
struct Shard {
    revision: Option<u64>,
    evicted: bool,
    added: BTreeSet<i64>,
    removed: BTreeSet<i64>,
}

pub(super) struct RepLibrary {
    pub(super) active_ids: BTreeSet<i64>,
    pub(super) unpersisted: BTreeMap<i64, FactorFingerprint>,
    pub(super) fingerprints: HashMap<i64, FactorSetFingerprint>,
    shards: Vec<Shard>,
    plan_nodes: Vec<ScreenShardNode>,
    sample_fp_bytes: usize,
    min_sub_shards_override: usize,
}

impl Default for RepLibrary {
    fn default() -> Self {
        Self {
            active_ids: BTreeSet::new(),
            unpersisted: BTreeMap::new(),
            fingerprints: HashMap::new(),
            shards: Vec::new(),
            plan_nodes: Vec::new(),
            sample_fp_bytes: 340 * 1024,
            min_sub_shards_override: 1,
        }
    }
}

fn compute_shard_revision(
    hash: &str,
    shard_idx: usize,
    total_shards: usize,
    ids_in_shard: impl IntoIterator<Item = i64>,
    fingerprints: &HashMap<i64, FactorSetFingerprint>,
) -> u64 {
    let mut digest = Sha256::new();
    digest.update(hash.as_bytes());
    digest.update((shard_idx as u64).to_le_bytes());
    digest.update((total_shards as u64).to_le_bytes());
    for id in ids_in_shard {
        digest.update(id.to_le_bytes());
        if let Some(meta) = fingerprints.get(&id) {
            digest.update(meta.blob_sha256.as_bytes());
        }
    }
    u64::from_le_bytes(digest.finalize()[..8].try_into().unwrap()).max(1)
}

fn shard_index(id: i64, total: usize) -> usize {
    id.rem_euclid(total as i64) as usize
}

struct Screen<'a> {
    store: &'a FactorStore,
    hash: &'a str,
    candidates: &'a [WireCurationRep],
    blobs: &'a [u8],
    representative_budget: usize,
    threshold: f64,
    fp: FingerprintConfig,
    stop: &'a AtomicBool,
}

impl RepLibrary {
    pub(super) fn add(&mut self, id: i64, fp: FactorFingerprint) {
        self.unpersisted.insert(id, fp);
        self.add_persisted(id);
    }

    pub(super) fn add_persisted(&mut self, id: i64) {
        self.active_ids.insert(id);
        if !self.shards.is_empty() {
            let idx = shard_index(id, self.shards.len());
            let shard = &mut self.shards[idx];
            shard.removed.remove(&id);
            shard.added.insert(id);
        }
    }

    pub(super) fn remove(&mut self, id: i64) {
        self.active_ids.remove(&id);
        self.unpersisted.remove(&id);
        if !self.shards.is_empty() {
            let idx = shard_index(id, self.shards.len());
            let shard = &mut self.shards[idx];
            if !shard.added.remove(&id) {
                shard.removed.insert(id);
            }
        }
    }

    fn passes(&self, nodes: &[ScreenShardNode]) -> usize {
        let limit = nodes
            .iter()
            .map(|n| n.memory_limit_mb)
            .min()
            .unwrap_or(u64::MAX);
        if limit == u64::MAX {
            return self.min_sub_shards_override;
        }
        let budget =
            (limit.saturating_mul(1024 * 1024).saturating_mul(45) / 100).max(64 * 1024 * 1024);
        let bytes = (self.active_ids.len() as u64)
            .saturating_mul(self.sample_fp_bytes.saturating_add(4096) as u64);
        let passes = bytes.div_ceil(nodes.len() as u64).div_ceil(budget);
        self.min_sub_shards_override.max(passes as usize)
    }

    pub(super) fn needs_flush(&self) -> bool {
        self.shards.len() == self.plan_nodes.len()
            && self.shards.iter().zip(&self.plan_nodes).any(|(s, n)| {
                n.dedup_cache_budget_bytes > 0
                    && !s.evicted
                    && (!s.added.is_empty() || !s.removed.is_empty())
            })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn screen(
        &mut self,
        store: &FactorStore,
        backend: &mut dyn KernelBackend,
        hash: &str,
        candidates: &[WireCurationRep],
        blobs: &[u8],
        threshold: f64,
        fp_cfg: FingerprintConfig,
        stop: Option<&AtomicBool>,
    ) -> ScreenResult<Matches> {
        let idle = AtomicBool::new(false);
        let stop = stop.unwrap_or(&idle);
        if let Some(first) = candidates.first() {
            let fp = &first.fingerprint;
            self.sample_fp_bytes = fp.security_count.saturating_mul(fp.sample_days).max(1024);
        }
        let mut candidate_bytes = 0;
        let mut count = 0;
        for item in candidates {
            let len = item
                .fingerprint
                .data
                .bytes(blobs)?
                .len()
                .max(item.fingerprint.expanded_len()?);
            if len > SCREEN_BLOB_BUDGET {
                return Err(ProtoError::TooLarge);
            }
            if count > 0 && candidate_bytes + len > SCREEN_BLOB_BUDGET / 2 {
                break;
            }
            candidate_bytes += len;
            count += 1;
        }
        let screen = Screen {
            store,
            hash,
            candidates: &candidates[..count],
            blobs,
            representative_budget: SCREEN_BLOB_BUDGET - candidate_bytes,
            threshold,
            fp: fp_cfg,
            stop,
        };
        for retry in 0..=3 {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let mut nodes = backend.screen_nodes(stop)?;
            if nodes.is_empty() {
                return Err(ProtoError::Storage("no screen workers".into()));
            }
            nodes.sort_by_key(|n| n.worker_id);
            let passes = self.passes(&nodes);
            let total = passes * nodes.len();
            let same_workers = self.plan_nodes.len() == nodes.len()
                && self
                    .plan_nodes
                    .iter()
                    .zip(&nodes)
                    .all(|(a, b)| a.worker_id == b.worker_id);
            if !same_workers || self.shards.len() != total {
                self.shards = (0..total).map(|_| Shard::default()).collect();
            }
            self.plan_nodes = nodes;
            match self.run(backend, &screen, passes) {
                Err(e @ (ProtoError::Storage(_) | ProtoError::InsufficientMemory(_)))
                    if retry < 3 =>
                {
                    if matches!(e, ProtoError::InsufficientMemory(_)) {
                        self.min_sub_shards_override = passes.saturating_mul(2);
                    }
                    self.plan_nodes.clear();
                }
                result => return result,
            }
        }
        unreachable!()
    }

    fn run(
        &mut self,
        backend: &mut dyn KernelBackend,
        screen: &Screen<'_>,
        passes: usize,
    ) -> ScreenResult<Matches> {
        let k = self.plan_nodes.len();
        let total = self.shards.len();
        let mut groups = vec![Vec::new(); total];
        for &id in &self.active_ids {
            groups[shard_index(id, total)].push(id);
        }
        let mut merged: Matches = vec![Vec::new(); screen.candidates.len()];
        for pass in 0..passes {
            let mut jobs = Vec::new();
            for (node_index, node) in self.plan_nodes.iter().enumerate() {
                let idx = pass * k + node_index;
                let shard = &self.shards[idx];
                let ids = &groups[idx];
                let hash = screen.hash;
                let revision = compute_shard_revision(
                    hash,
                    idx,
                    total,
                    ids.iter().copied(),
                    &self.fingerprints,
                );
                let shard_bytes = (ids.len() as u64)
                    .saturating_mul(self.sample_fp_bytes.saturating_add(4096) as u64);
                let cacheable = passes == 1
                    && node.dedup_cache_budget_bytes > 0
                    && shard_bytes <= node.dedup_cache_budget_bytes;
                let base = if !cacheable {
                    0
                } else {
                    shard.revision.unwrap_or_else(|| {
                        if shard.evicted
                            || ids.is_empty()
                            || ids.iter().any(|id| self.unpersisted.contains_key(id))
                        {
                            0
                        } else {
                            revision
                        }
                    })
                };
                if screen.candidates.is_empty()
                    && (!cacheable || (shard.added.is_empty() && shard.removed.is_empty()))
                {
                    continue;
                }
                let key = if passes > 1 {
                    Some(format!("{hash}#stream@{}", node.worker_id))
                } else if total > 1 {
                    Some(format!("{hash}#shard{idx}of{total}"))
                } else {
                    None
                };
                jobs.push(Job {
                    idx,
                    cacheable,
                    representative_count: ids.len(),
                    worker: node.worker_id,
                    key,
                    base,
                    revision,
                    ids: if base == 0 {
                        ids.clone()
                    } else {
                        shard.added.iter().copied().collect()
                    },
                    removed: if base == 0 {
                        vec![]
                    } else {
                        shard.removed.iter().copied().collect()
                    },
                });
            }
            for _ in 0..2 {
                if jobs.is_empty() {
                    break;
                }
                let results = self.dispatch(backend, screen, &jobs)?;
                let mut missed = Vec::new();
                for (mut job, result) in jobs.into_iter().zip(results) {
                    if let Some(rows) = result {
                        for (dest, hits) in merged.iter_mut().zip(rows) {
                            dest.extend(hits);
                        }
                        self.shards[job.idx] = Shard {
                            revision: job.cacheable.then_some(job.revision),
                            evicted: !job.cacheable,
                            ..Default::default()
                        };
                    } else {
                        job.base = 0;
                        job.ids = std::mem::take(&mut groups[job.idx]);
                        job.removed.clear();
                        missed.push(job);
                    }
                }
                jobs = missed;
            }
            if !jobs.is_empty() {
                return Err(ProtoError::Invalid("incomplete full screen"));
            }
        }
        for hits in &mut merged {
            hits.sort_by(|a, b| {
                b.approx_abs_corr
                    .total_cmp(&a.approx_abs_corr)
                    .then(a.id.cmp(&b.id))
            });
            hits.dedup_by_key(|h| h.id);
        }
        Ok(merged)
    }

    fn dispatch(
        &self,
        backend: &mut dyn KernelBackend,
        screen: &Screen<'_>,
        jobs: &[Job],
    ) -> ScreenResult<Vec<Option<Matches>>> {
        let forks = (0..jobs.len())
            .map(|_| backend.fork())
            .collect::<Option<Vec<_>>>();
        let Some(forks) = forks else {
            return jobs
                .iter()
                .map(|job| {
                    let mut sender = Sender::new(backend, screen, job);
                    let mut missed = false;
                    self.produce(screen, std::slice::from_ref(job), |_, row| {
                        missed = !sender.push(row)?;
                        Ok(!missed)
                    })?;
                    if missed { Ok(None) } else { sender.finish() }
                })
                .collect();
        };
        thread::scope(|scope| {
            let mut channels = Vec::new();
            let mut threads = Vec::new();
            for (job, mut fork) in jobs.iter().zip(forks) {
                let (tx, rx) = mpsc::sync_channel(2);
                channels.push(tx);
                threads.push(scope.spawn(move || {
                    let mut sender = Sender::new(&mut *fork, screen, job);
                    for _ in &job.ids {
                        let Ok(row) = rx.recv() else {
                            return Ok(None);
                        };
                        if !sender.push(row)? {
                            return Ok(None);
                        }
                    }
                    sender.finish()
                }));
            }
            let produced =
                self.produce(screen, jobs, |idx, row| Ok(channels[idx].send(row).is_ok()));
            drop(channels);
            let results = threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>();
            if results
                .iter()
                .any(|r| matches!(r, Err(ProtoError::Cancelled)))
            {
                return Err(ProtoError::Cancelled);
            }
            produced?;
            results.into_iter().collect()
        })
    }

    fn produce<'a>(
        &'a self,
        screen: &Screen<'_>,
        jobs: &[Job],
        mut send: impl FnMut(usize, Row<'a>) -> ScreenResult<bool>,
    ) -> ScreenResult<()> {
        let mut ids = jobs
            .iter()
            .enumerate()
            .flat_map(|(i, j)| j.ids.iter().map(move |&id| (id, i)))
            .collect::<Vec<_>>();
        ids.sort_unstable();
        let mut closed = vec![false; jobs.len()];
        let chunk_size = (SCREEN_BLOB_BUDGET / self.sample_fp_bytes).clamp(1, 512);
        for chunk in ids.chunks(chunk_size) {
            if screen.stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let requested = chunk
                .iter()
                .copied()
                .filter(|&(_, i)| !closed[i])
                .collect::<Vec<_>>();
            if requested.is_empty() {
                continue;
            }
            let db_ids = requested
                .iter()
                .filter_map(|&(id, _)| (!self.unpersisted.contains_key(&id)).then_some(id))
                .collect::<Vec<_>>();
            let mut rows = screen
                .store
                .load_raw_fingerprint_rows(screen.hash, &db_ids)
                .map_err(storage)?
                .into_iter();
            for (id, i) in requested {
                let row = if let Some(fp) = self.unpersisted.get(&id) {
                    Row::New(id, fp)
                } else {
                    Row::Raw(
                        rows.next()
                            .filter(|row| row.factor_id == id)
                            .ok_or(ProtoError::Invalid("missing representative fingerprint"))?,
                    )
                };
                if !closed[i] && !send(i, row)? {
                    closed[i] = true;
                }
            }
        }
        Ok(())
    }
}

fn storage(error: FactorStoreError) -> ProtoError {
    ProtoError::Storage(error.to_string())
}

enum Row<'a> {
    New(i64, &'a FactorFingerprint),
    Raw(RawFingerprintRow),
}

struct Job {
    idx: usize,
    cacheable: bool,
    representative_count: usize,
    worker: u64,
    key: Option<String>,
    base: u64,
    revision: u64,
    ids: Vec<i64>,
    removed: Vec<i64>,
}

struct Sender<'a> {
    backend: &'a mut dyn KernelBackend,
    screen: &'a Screen<'a>,
    job: &'a Job,
    base: u64,
    removed: Vec<i64>,
    added: Vec<WireCurationRep>,
    data: Vec<u8>,
    expanded: usize,
    matches: Option<Matches>,
}

impl<'a> Sender<'a> {
    fn new(backend: &'a mut dyn KernelBackend, screen: &'a Screen<'a>, job: &'a Job) -> Self {
        Self {
            backend,
            screen,
            job,
            base: job.base,
            removed: job.removed.clone(),
            added: vec![],
            data: vec![],
            expanded: 0,
            matches: None,
        }
    }
    fn push(&mut self, row: Row<'_>) -> ScreenResult<bool> {
        if self.screen.stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        let (factor_id, size) = match &row {
            Row::New(id, fp) => (*id, fp.data.len()),
            Row::Raw(row) => (
                row.factor_id,
                row.sample_days
                    .saturating_mul(row.security_count)
                    .max(row.compressed_blob.len()),
            ),
        };
        if size > self.screen.representative_budget {
            return Err(ProtoError::TooLarge);
        }
        if self.expanded + size > self.screen.representative_budget {
            if self.job.base != 0 {
                return Ok(false);
            }
            self.send(false)?;
        }
        let fingerprint = match row {
            Row::New(_, fp) => WireFingerprint::attach(fp.clone(), &mut self.data)?,
            Row::Raw(row) => attach_stored(row, &mut self.data).map_err(storage)?,
        };
        self.expanded += size;
        self.added.push(WireCurationRep {
            factor_id,
            fingerprint,
        });
        Ok(true)
    }
    fn finish(mut self) -> ScreenResult<Option<Matches>> {
        self.send(true)?;
        Ok(self.matches)
    }
    fn send(&mut self, last: bool) -> ScreenResult<()> {
        if self.screen.stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        let mut candidates = Vec::with_capacity(self.screen.candidates.len());
        for mut item in self.screen.candidates.iter().cloned() {
            let bytes = item.fingerprint.data.bytes(self.screen.blobs)?;
            item.fingerprint.data.offset = self.data.len() as u32;
            self.data.extend_from_slice(bytes);
            candidates.push(item);
        }
        let expected = candidates.len();
        let new_revision = if last {
            self.job.revision
        } else {
            let mut digest = Sha256::new();
            digest.update(b"curation-partial");
            digest.update(self.base.to_le_bytes());
            digest.update(self.job.revision.to_le_bytes());
            for rep in &self.added {
                digest.update(rep.factor_id.to_le_bytes());
            }
            u64::from_le_bytes(digest.finalize()[..8].try_into().unwrap()).max(1)
        };
        self.expanded = 0;
        let (scope, representative_count) = if self.job.base == 0 {
            (ScreenScope::Frame, self.added.len())
        } else {
            (ScreenScope::Bucket, self.job.representative_count)
        };
        let req = CurateScreenBatch {
            bucket_key: self.job.key.clone(),
            scope,
            representative_count,
            include_intra_candidates: self.job.idx == 0 && self.matches.is_none(),
            fp_config_hash: self.screen.hash.into(),
            threshold: self.screen.threshold,
            fp: self.screen.fp.clone(),
            base_revision: self.base,
            new_revision,
            added_reps: std::mem::take(&mut self.added),
            removed_rep_ids: std::mem::take(&mut self.removed),
            candidates,
            blobs: std::mem::take(&mut self.data),
        };
        match self.backend.execute_on_worker(
            self.job.worker,
            ComputeRequest::CurateScreen(req),
            self.screen.stop,
        )? {
            ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync)
                if scope == ScreenScope::Bucket =>
            {
                Ok(())
            }
            ComputeResponse::CurationScreened(CurateScreenOutput::Screened { matches, .. })
                if matches.len() == expected =>
            {
                self.base = new_revision;
                if let Some(merged) = &mut self.matches {
                    for (dest, hits) in merged.iter_mut().zip(matches) {
                        dest.extend(hits);
                    }
                } else {
                    self.matches = Some(matches);
                }
                Ok(())
            }
            _ => Err(ProtoError::Invalid("curation screen response")),
        }
    }
}
