use super::*;
use qsuite_factor_types::eval::CachedRankCorrelation;

// Limit scratch space even for an uncapped set. The cluster still owns the
// in-flight window, memory admission and physical subdivision of these blocks.
const TARGETS_PER_STREAM: usize = 256;
const WRITE_BATCH: usize = 512;

pub(in crate::factor_sets) struct WindowCorrelations<'a> {
    store: &'a FactorService,
    prepared: &'a PrepareSeedEvalOutput,
    expressions: HashMap<i64, &'a str>,
    scope: Sha256,
    sources: HashMap<i64, [u8; 32]>,
    pub hits: usize,
    pub computed: usize,
    pub blocks: usize,
}

impl<'a> WindowCorrelations<'a> {
    pub(in crate::factor_sets) fn new(
        store: &'a FactorService,
        prepared: &'a PrepareSeedEvalOutput,
        compiled: &'a [Candidate],
    ) -> Self {
        // panel_scope binds the manifest and the sample grid. Keep the
        // evaluation hash as a second fence, including window transforms.
        let mut scope = Sha256::new();
        scope.update(b"rolling_signed_strict_v1");
        for field in [&prepared.panel_scope, &prepared.eval_config_hash] {
            scope.update((field.len() as u64).to_le_bytes());
            scope.update(field.as_bytes());
        }
        Self {
            store,
            prepared,
            expressions: compiled.iter().map(|c| (c.id, c.expr.as_str())).collect(),
            scope,
            sources: HashMap::new(),
            hits: 0,
            computed: 0,
            blocks: 0,
        }
    }

    fn source(&mut self, id: i64) -> Result<[u8; 32]> {
        let expr = self
            .expressions
            .get(&id)
            .ok_or_else(|| invalid("missing rolling factor expression"))?;
        Ok(*self.sources.entry(id).or_insert_with(|| {
            Sha256::new()
                .chain_update(id.to_le_bytes())
                .chain_update(expr.as_bytes())
                .finalize()
                .into()
        }))
    }

    fn key(&mut self, left: i64, right: i64) -> Result<[u8; 32]> {
        // Strict Spearman uses the same intersection, security order and
        // symmetric denominator in both directions. Never fold the sign.
        let (lo, hi) = corr_pair_key(left, right);
        Ok(self
            .scope
            .clone()
            .chain_update(self.source(lo)?)
            .chain_update(self.source(hi)?)
            .finalize()
            .into())
    }

    pub(in crate::factor_sets) fn compare(
        &mut self,
        backend: &mut dyn KernelBackend,
        wave: &[i64],
        kept: &[i64],
        limit: f64,
        stop: Option<&AtomicBool>,
    ) -> Result<WaveConflicts> {
        check_stop(stop)?;
        if self.prepared.panel_scope.is_empty() || self.prepared.eval_config_hash.is_empty() {
            return Err(invalid("missing rolling correlation snapshot or window"));
        }
        let mut conflicts = WaveConflicts::default();
        if kept.is_empty() {
            self.compare_batch(backend, peer_blocks(wave), limit, stop, &mut conflicts)?;
        } else {
            for chunk in kept.chunks(TARGETS_PER_STREAM) {
                let active: Vec<_> = wave
                    .iter()
                    .copied()
                    .filter(|id| !conflicts.against_kept.contains(id))
                    .collect();
                if active.is_empty() {
                    break;
                }
                self.compare_batch(
                    backend,
                    kept_blocks(&active, chunk),
                    limit,
                    stop,
                    &mut conflicts,
                )?;
            }
        }
        Ok(conflicts)
    }

    fn compare_batch(
        &mut self,
        backend: &mut dyn KernelBackend,
        blocks: Vec<CorrBlock>,
        limit: f64,
        stop: Option<&AtomicBool>,
        conflicts: &mut WaveConflicts,
    ) -> Result<()> {
        check_stop(stop)?;
        let mut keys = Vec::new();
        let mut pairs = Vec::new();
        for block in &blocks {
            for (left, right) in block.pairs().filter(|(l, r)| l != r) {
                keys.push(self.key(left, right)?);
                pairs.push((left, right));
            }
        }
        let cached = self.store.load_rolling_rank_correlations(&keys)?;
        check_stop(stop)?;
        let mut missing = HashMap::new();
        let against_kept = blocks.first().is_some_and(|block| block.against_kept);
        for ((left, right), key) in pairs.into_iter().zip(keys) {
            if let Some(hit) = cached.get(&key) {
                conflicts.record(left, right, hit.mean_rank_corr, limit, against_kept);
            } else {
                missing.insert((left, right), key);
            }
        }
        let blocks = missing_blocks(blocks, &missing, conflicts);
        self.hits += cached.len();
        self.blocks += blocks.len();
        let (found, pairs) = compare_blocks(
            backend,
            self.prepared,
            &self.expressions,
            &blocks,
            limit,
            stop,
        )?;
        conflicts.against_kept.extend(found.against_kept);
        conflicts.within_wave.extend(found.within_wave);
        self.computed += pairs.len();
        // A malformed, truncated or cancelled stream must not seed other tasks.
        // Only validated pairs from a successfully closed stream reach SQLite.
        for chunk in pairs.chunks(WRITE_BATCH) {
            check_stop(stop)?;
            let writes: Vec<_> = chunk
                .iter()
                .map(|p| {
                    (
                        missing[&(p.left_id, p.right_id)],
                        CachedRankCorrelation {
                            mean_rank_corr: p.mean_rank_corr,
                            overlap_days: p.overlap_days,
                        },
                    )
                })
                .collect();
            self.store.upsert_rolling_rank_correlations(&writes)?;
        }
        check_stop(stop)
    }
}

// Keep cold triangles compact. For sparse holes, pack rows with identical
// outstanding targets together, never reintroducing a pair that hit the cache.
fn missing_blocks(
    blocks: Vec<CorrBlock>,
    missing: &HashMap<(i64, i64), [u8; 32]>,
    conflicts: &WaveConflicts,
) -> Vec<CorrBlock> {
    let mut full = Vec::new();
    let mut grouped = BTreeMap::<(bool, Vec<i64>), Vec<i64>>::new();
    for block in blocks {
        let needed = |&(a, b): &(i64, i64)| {
            (!block.against_kept || !conflicts.against_kept.contains(&a))
                && missing.contains_key(&(a, b))
        };
        if block
            .pairs()
            .filter(|(a, b)| a != b)
            .all(|pair| needed(&pair))
        {
            full.push(block);
            continue;
        }
        let mut rows = BTreeMap::<i64, Vec<i64>>::new();
        for (a, b) in block.pairs().filter(needed) {
            rows.entry(a).or_default().push(b);
        }
        for (id, targets) in rows {
            grouped
                .entry((block.against_kept, targets))
                .or_default()
                .push(id);
        }
    }
    for ((against_kept, targets), queries) in grouped {
        for chunk in queries.chunks(QUERY_CHUNK) {
            full.push(CorrBlock {
                queries: chunk.to_vec(),
                targets: targets.clone(),
                against_kept,
            });
        }
    }
    // Launch large independent blocks first. Small tail work can fill gaps
    // without holding up a late large block at the wave barrier.
    full.sort_by_key(|block| std::cmp::Reverse(block.units()));
    full
}
