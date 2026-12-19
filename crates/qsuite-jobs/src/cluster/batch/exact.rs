use super::*;

pub(super) struct ExactPlan {
    positions: HashMap<usize, usize>,
    history: HashMap<i64, usize>,
    ends: Vec<usize>,
    len: usize,
}

impl ExactPlan {
    pub fn merge(
        b: &ExactDedupBatch,
        responses: Vec<ComputeResponse>,
    ) -> Result<ComputeResponse, ProtoError> {
        let mut merged = ExactDedupOutput::default();
        for response in responses {
            let ComputeResponse::DedupCompleted(out) = response else {
                return Err(ProtoError::Invalid("exact comparison response"));
            };
            for (pos, mut hits) in out.historical_conflicts_by_pos {
                let target = merged.historical_conflicts_by_pos.entry(pos).or_default();
                if b.dedup_gate.allow_replace || target.is_empty() {
                    target.append(&mut hits);
                }
            }
            for (id, pair) in out.replacement_portfolios {
                if merged
                    .replacement_portfolios
                    .insert(id, pair)
                    .is_some_and(|old| old != pair)
                {
                    return Err(ProtoError::Invalid("conflicting replacement portfolio"));
                }
            }
            merged.intra_round_corrs.extend(out.intra_round_corrs);
            merged.perf.merge(out.perf);
            merged.dedup.merge(out.dedup);
        }
        if merged.historical_conflicts_by_pos.len() != b.candidates.len()
            || merged.intra_round_corrs.len() != b.intra_round_pairs.len()
        {
            return Err(ProtoError::Invalid("incomplete exact comparisons"));
        }
        Ok(ComputeResponse::DedupCompleted(merged))
    }
    pub fn new(b: &ExactDedupBatch) -> Result<Self, ProtoError> {
        let positions: HashMap<_, _> = b
            .candidates
            .iter()
            .enumerate()
            .map(|(i, c)| (c.candidate_pos, i))
            .collect();
        if positions.len() != b.candidates.len() {
            return Err(ProtoError::Invalid("duplicate candidate position"));
        }
        let history: HashMap<_, _> = b
            .historical_factors
            .iter()
            .enumerate()
            .map(|(i, (id, _))| (*id, i))
            .collect();
        let mut endpoints = HashSet::new();
        for &(a, z) in &b.intra_round_pairs {
            if !positions.contains_key(&a) || !positions.contains_key(&z) {
                return Err(ProtoError::Invalid("pair position"));
            }
            endpoints.extend([a, z]);
        }
        let mut ends = Vec::with_capacity(b.candidates.len() + 1);
        ends.push(0);
        let mut len = 0usize;
        for c in &b.candidates {
            let n = c.historical_suspect_ids.len();
            len += n.max(usize::from(!endpoints.contains(&c.candidate_pos)));
            ends.push(len);
        }
        len += b.intra_round_pairs.len();
        Ok(Self {
            positions,
            history,
            ends,
            len,
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn end(&self, start: usize, target: usize) -> usize {
        let end = start.saturating_add(target.max(1)).min(self.len.max(1));
        let history = *self.ends.last().unwrap();
        if end >= history {
            return end;
        }
        let boundary = self.ends[self.ends.partition_point(|&n| n <= end) - 1];
        if boundary > start && boundary - start >= (end - start).div_ceil(2) {
            boundary
        } else {
            end
        }
    }

    pub fn slice(&self, b: &ExactDedupBatch, range: Range<usize>) -> ExactDedupBatch {
        if range.start == 0 && range.end >= self.len {
            return b.clone();
        }
        let history = *self.ends.last().unwrap();
        let pairs = &b.intra_round_pairs
            [range.start.saturating_sub(history)..range.end.saturating_sub(history)];
        let mut selected = BTreeMap::new();
        for &(a, z) in pairs {
            selected.insert(self.positions[&a], 0..0);
            selected.insert(self.positions[&z], 0..0);
        }
        let first = self.ends.partition_point(|&n| n <= range.start) - 1;
        for i in first..b.candidates.len() {
            let start = self.ends[i];
            if start >= range.end {
                break;
            }
            let end = self.ends[i + 1].min(range.end);
            if end > start {
                let n = b.candidates[i].historical_suspect_ids.len();
                selected.insert(i, range.start.saturating_sub(start)..n.min(end - start));
            }
        }
        let mut needed = std::collections::BTreeSet::new();
        let candidates = selected
            .into_iter()
            .map(|(i, part)| {
                let c = &b.candidates[i];
                let ids = &c.historical_suspect_ids[part];
                needed.extend(ids.iter().filter_map(|id| self.history.get(id).copied()));
                DedupCandidateSpec {
                    candidate_pos: c.candidate_pos,
                    expr_toml: c.expr_toml.clone(),
                    expr_hash: c.expr_hash.clone(),
                    historical_suspect_ids: ids.to_vec(),
                }
            })
            .collect();
        ExactDedupBatch {
            candidates,
            historical_factors: needed
                .into_iter()
                .map(|i| b.historical_factors[i].clone())
                .collect(),
            intra_round_pairs: pairs.to_vec(),
            panel_scope: b.panel_scope.clone(),
            warmup_days: b.warmup_days,
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            dedup_gate: b.dedup_gate.clone(),
        }
    }

    pub fn valid(&self, b: &ExactDedupBatch, range: Range<usize>, o: &ExactDedupOutput) -> bool {
        let part = self.slice(b, range);
        part.candidates.len() == o.historical_conflicts_by_pos.len()
            && part.candidates.iter().all(|c| {
                o.historical_conflicts_by_pos
                    .get(&c.candidate_pos)
                    .is_some_and(|hits| {
                        let mut ids = c.historical_suspect_ids.iter();
                        (b.dedup_gate.allow_replace || hits.len() <= 1)
                            && hits.iter().all(|(id, _)| ids.any(|v| v == id))
                    })
            })
            && part
                .intra_round_pairs
                .iter()
                .copied()
                .eq(o.intra_round_corrs.iter().map(|&(a, z, _)| (a, z)))
    }
}
