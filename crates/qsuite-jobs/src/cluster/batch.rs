use super::*;
use std::ops::Range;

#[derive(Default)]
struct Size(usize);
impl std::io::Write for Size {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn size(value: &impl Serialize) -> Result<usize, ProtoError> {
    let mut s = Size::default();
    serde_json::to_writer(&mut s, value)?;
    Ok(s.0)
}
pub(super) fn result_size(out: &ComputeResponse) -> Result<usize, ProtoError> {
    use ComputeResponse::*;
    Ok(size(out)?
        + match out {
            RunGruTrain(v) => v.blobs.len(),
            CurationInspected(v) => v.blobs.len(),
            FingerprintsComputed(v) | FingerprintsRefreshed(v) => v.blobs.len(),
            CandidatesEvaluated(v) => v.blobs.len(),
            _ => 0,
        })
}

pub(super) struct Input {
    pub payload: ComputeRequest,
    pub work_units: usize,
    pub max_parallelism: usize,
    pub bytes: usize,
    pub ref_version: Option<u64>,
    pub manifest_id: Option<String>,
    ends: Vec<usize>,
    offsets: Vec<usize>,
    frame_budget: usize,
}

fn offsets<T: Serialize>(items: &[T]) -> Result<Vec<usize>, ProtoError> {
    let mut total = 0usize;
    let mut offsets = vec![0];
    for item in items {
        total = total.saturating_add(size(item)? + 1);
        offsets.push(total);
    }
    Ok(offsets)
}
impl Input {
    pub fn new(payload: ComputeRequest, manifest_id: Option<String>) -> Result<Self, ProtoError> {
        use ComputeRequest::*;
        let mut ends = Vec::new();
        let mut ref_version = None;
        let mut work_units = payload.estimated_units().max(1);
        let mut max_parallelism = usize::MAX;
        let offsets = match &payload {
            CurateInspect(b) => offsets(&b.items)?,
            ComputeFingerprints(b) => offsets(&b.items)?,
            EvalSeeds(b) => offsets(&b.items)?,
            EvalCandidates(b) => {
                if b.probe {
                    let last: HashMap<_, _> = b
                        .items
                        .iter()
                        .enumerate()
                        .map(|(i, x)| (x.candidate_index, i))
                        .collect();
                    let mut through = 0;
                    for (i, item) in b.items.iter().enumerate() {
                        through = through.max(last[&item.candidate_index]);
                        if i == through {
                            ends.push(i + 1);
                        }
                    }
                }
                offsets(&b.items)?
            }
            CurateScreen(b) => {
                ref_version = Some(b.base_revision);
                max_parallelism = b.candidates.len().max(1);
                Vec::new()
            }
            RunBacktest(b) => {
                let end = b
                    .end_date
                    .map_or_else(|| Utc::now().date_naive(), |d| d.as_naive_date());
                work_units =
                    (((end - b.start_date.as_naive_date()).num_days() + 1) * 5 / 7).max(1) as usize;
                max_parallelism = 1;
                Vec::new()
            }
            PrepareCuration(_) | PrepareSeedEval(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            RunGruTrain(_)
            | EvalGru(_)
            | RunCombine(_)
            | EvalLgbm(_)
            | RefreshFingerprints(_)
            | ExactDedup(_) => Vec::new(),
            FinalizeRound(_) => {
                return Err(ProtoError::Invalid("control message in compute queue"));
            }
        };
        let bytes = size(&payload)?
            + match &payload {
                RunBacktest(b) => b.blobs.len(),
                EvalGru(b) => b.blobs.len(),
                CurateScreen(b) => b.blobs.len(),
                _ => 0,
            };
        let mut input = Self {
            payload,
            work_units,
            max_parallelism,
            ref_version,
            manifest_id,
            bytes,
            ends,
            offsets,
            frame_budget: 0,
        };
        if !input.offsets.is_empty() {
            let len = input.offsets.len() - 1;
            if len == 0 {
                input.max_parallelism = 1;
                return Ok(input);
            }
            input.max_parallelism = len;
            if input.ends.is_empty() {
                input.ends.extend(1..=len);
            }
            let header = MasterToWorker::Request {
                req_id: u64::MAX,
                manifest_id: input.manifest_id.clone(),
                payload: input.slice(0..0),
            };
            input.frame_budget = MAX_MESSAGE_BYTES.saturating_sub(size(&header)? + 4);
            let mut start = 0;
            for &end in &input.ends {
                if input.offsets[end] - input.offsets[start] > input.frame_budget {
                    return Err(ProtoError::TooLarge);
                }
                start = end;
            }
        }
        Ok(input)
    }
    pub fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(1)
    }
    pub fn units(&self, range: Range<usize>) -> usize {
        if self.ends.is_empty() {
            self.work_units
        } else {
            range.len()
        }
    }
    pub fn end(&self, start: usize, target: usize) -> Result<usize, ProtoError> {
        if self.ends.is_empty() {
            return Ok(1);
        }
        let lower = self.ends.partition_point(|&n| n <= start);
        let upper = self.ends.partition_point(|&n| {
            n <= start.saturating_add(target)
                && self.offsets[n] - self.offsets[start.min(n)] <= self.frame_budget
        });
        let end = self.ends[upper.max(lower + 1) - 1];
        if self.offsets[end] - self.offsets[start] > self.frame_budget {
            return Err(ProtoError::TooLarge);
        }
        Ok(end)
    }
    pub fn slice(&self, range: Range<usize>) -> ComputeRequest {
        if self.ends.is_empty() {
            return self.payload.clone();
        }
        use ComputeRequest::*;
        match &self.payload {
            EvalSeeds(b) => EvalSeeds(EvalSeedBatch {
                eval: b.eval.clone(),
                warmup_days: b.warmup_days,
                shared_exprs: b.shared_exprs.clone(),
                fp: b.fp.clone(),
                items: b.items[range].to_vec(),
            }),
            CurateInspect(b) => CurateInspect(CurateInspectBatch {
                eval: b.eval.clone(),
                fp: b.fp.clone(),
                warmup_days: b.warmup_days,
                items: b.items[range].to_vec(),
            }),
            ComputeFingerprints(b) => ComputeFingerprints(ComputeFingerprintsBatch {
                eval: b.eval.clone(),
                fp: b.fp.clone(),
                warmup_days: b.warmup_days,
                items: b.items[range].to_vec(),
            }),
            EvalCandidates(b) => EvalCandidates(EvalCandidatesBatch {
                eval: b.eval.clone(),
                fp: b.fp.clone(),
                quality_gate: b.quality_gate.clone(),
                warmup_days: b.warmup_days,
                probe: b.probe,
                extra_fields: b.extra_fields.clone(),
                items: b.items[range].to_vec(),
            }),
            other => other.clone(),
        }
    }
    pub fn validate(&self, range: Range<usize>, out: &ComputeResponse) -> Result<(), ProtoError> {
        use ComputeRequest::*;
        use ComputeResponse::*;
        let range = if self.offsets.len() == 1 { 0..0 } else { range };
        let range = match &self.payload {
            ComputeRequest::RefreshFingerprints(b) => 0..b.items.len(),
            _ => range,
        };
        let valid = match (&self.payload, out) {
            (EvalSeeds(b), SeedsEvaluated(o)) => {
                check_blobs(
                    &o.meta,
                    &o.blobs,
                    o.items.iter().filter_map(|i| i.fingerprint.as_ref()),
                )?;
                o.panel_scope == o.meta.panel_scope
                    && b.items[range]
                        .iter()
                        .map(|i| (i.factor_id, i.need_eval, i.need_fingerprint))
                        .eq(o
                            .items
                            .iter()
                            .map(|i| (i.factor_id, i.report.is_some(), i.fingerprint.is_some())))
            }
            (CurateInspect(b), CurationInspected(o)) => {
                check_blobs(
                    &o.meta,
                    &o.blobs,
                    o.items.iter().filter_map(|i| i.fingerprint.as_ref()),
                )?;
                b.items[range]
                    .iter()
                    .map(|i| i.factor_id)
                    .eq(o.items.iter().map(|i| i.factor_id))
            }
            (EvalCandidates(b), CandidatesEvaluated(o)) => {
                check_blobs(
                    &o.meta,
                    &o.blobs,
                    o.items
                        .iter()
                        .filter_map(|i| i.evaluation.as_ref().ok()?.as_ref()?.fingerprint.as_ref()),
                )?;
                let items = &b.items[range];
                items.len() == o.items.len()
                    && items.iter().zip(&o.items).all(|(i, r)| {
                        i.key_id == r.key_id
                            && ((r.expr_toml == i.expr_toml
                                && r.unflipped_toml == i.unflipped_toml)
                                || (b.quality_gate.auto_flip_sign
                                    && r.unflipped_toml.as_deref() == Some(i.expr_toml.as_str())
                                    && qsuite_worker_proto::gate::negate_factor_toml(&i.expr_toml)
                                        .is_ok_and(|flipped| flipped == r.expr_toml)))
                    })
            }
            (ComputeFingerprints(b), FingerprintsComputed(o))
            | (RefreshFingerprints(b), FingerprintsRefreshed(o)) => {
                check_blobs(&o.meta, &o.blobs, o.fingerprints.iter().map(|i| &i.1))?;
                b.items[range]
                    .iter()
                    .map(|i| i.0)
                    .eq(o.fingerprints.iter().map(|i| i.0))
            }
            (CurateScreen(b), CurationScreened(CurateScreenOutput::Screened { matches, .. })) => {
                matches.len() == b.candidates.len()
            }
            (CurateScreen(_), CurationScreened(CurateScreenOutput::NeedsFullSync)) => {
                self.ref_version != Some(0)
            }
            (ComputeRequest::RunGruTrain(b), ComputeResponse::RunGruTrain(o)) => {
                let model = o.model_blob.bytes(&o.blobs)?;
                if let Some(fp) = &o.fingerprint {
                    fp.data.bytes(&o.blobs)?;
                }
                !model.is_empty() && b.fingerprint.is_some() == o.fingerprint.is_some()
            }
            (ComputeRequest::EvalGru(b), ComputeResponse::EvalGru(o)) => matches!(
                (&b.task, o.as_ref()),
                (GruEvalTask::Prepare, EvalGruResponse::Prepared { .. })
                    | (GruEvalTask::Evaluate(_), EvalGruResponse::Evaluated(_))
                    | (GruEvalTask::Screen { .. }, EvalGruResponse::Screened(_))
                    | (GruEvalTask::Exact { .. }, EvalGruResponse::Exact(_))
            ),
            (RunCombine(_), CombineCompleted(o)) => {
                o.fold_models
                    .windows(2)
                    .all(|p| p[0].fold_index < p[1].fold_index)
                    && o.fold_models
                        .iter()
                        .map(|m| (m.fold_index, m.pred_start, m.pred_end))
                        .eq(o
                            .report
                            .folds
                            .iter()
                            .map(|m| (m.fold_index, m.pred_start, m.pred_end)))
            }
            (ExactDedup(b), DedupCompleted(o)) => {
                b.candidates.len() == o.historical_conflicts_by_pos.len()
                    && b.candidates.iter().all(|candidate| {
                        o.historical_conflicts_by_pos
                            .contains_key(&candidate.candidate_pos)
                    })
                    && b.intra_round_pairs.iter().copied().eq(o
                        .intra_round_corrs
                        .iter()
                        .map(|&(left, right, _)| (left, right)))
            }
            (PrepareSeedEval(_), SeedEvalPrepared(_))
            | (PrepareCuration(_), CurationPrepared(_))
            | (RunBacktest(_), BacktestCompleted(_))
            | (EvalLgbm(_), LgbmEvaluated(_)) => true,
            _ => false,
        };
        valid
            .then_some(())
            .ok_or(ProtoError::Invalid("chunk result does not match input"))
    }
}

fn check_blobs<'a>(
    meta: &ContextMeta,
    blobs: &[u8],
    fps: impl Iterator<Item = &'a WireFingerprint>,
) -> Result<(), ProtoError> {
    let mut offset = 0;
    for fp in fps {
        let bytes = fp.data.bytes(blobs)?;
        if fp.data.offset as usize != offset
            || fp.security_count.checked_mul(fp.sample_days) != Some(bytes.len())
            || (fp.security_count, fp.sample_days) != meta.expected_dims
            || fp.fp_config_hash != meta.fp_config_hash
        {
            return Err(ProtoError::Invalid("fingerprint context or offset"));
        }
        offset += bytes.len();
    }
    if offset != blobs.len() {
        return Err(ProtoError::Invalid("unclaimed fingerprint bytes"));
    }
    Ok(())
}
