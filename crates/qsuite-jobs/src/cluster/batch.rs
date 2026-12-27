use super::*;
use std::ops::Range;
mod exact;
use exact::ExactPlan;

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
            SeedsEvaluated(v) => v.blobs.len(),
            RunGruTrain(v) => v.blobs.len(),
            GruShardCompleted(v) => v.blobs.len(),
            CombineShardCompleted(v) => v.blobs.len(),
            CombineCompleted(v) => v.blobs.len(),
            CurationInspected(v) => v.blobs.len(),
            FingerprintsComputed(v) | FingerprintsRefreshed(v) => v.blobs.len(),
            CandidatesEvaluated(v) => v.blobs.len(),
            GpBatchEvaluated(v) => v.blobs.len(),
            StrategyCompiled(v) => v.blobs.len(),
            _ => 0,
        })
}

pub(super) struct ReadyItem {
    pub request: ComputeRequest,
    pub bytes: usize,
    eval_memory: EvalMemoryPlan,
}

impl ReadyItem {
    pub fn new(request: ComputeRequest) -> Result<Self, ProtoError> {
        Ok(Self {
            bytes: OrderedStreamInput::payload_bytes(&request)?,
            eval_memory: EvalMemoryPlan::prepare(&request)?,
            request,
        })
    }
}

pub(super) struct OrderedStreamInput {
    pub specs: Vec<OrderedItemSpec>,
    pub ready: BTreeMap<usize, ReadyItem>,
    pub enqueued: usize,
    pub closed: bool,
}

impl OrderedStreamInput {
    pub fn new(specs: Vec<OrderedItemSpec>) -> Self {
        Self {
            specs,
            ready: BTreeMap::new(),
            enqueued: 0,
            closed: false,
        }
    }

    pub fn request_for(&self, idx: usize) -> Option<&ComputeRequest> {
        self.ready.get(&idx).map(|item| &item.request)
    }

    pub fn payload_bytes(req: &ComputeRequest) -> Result<usize, ProtoError> {
        Ok(size(req)?
            + match req {
                ComputeRequest::RunBacktest(b) => b.blobs.len(),
                ComputeRequest::ExportFactorScores(b) => b.blobs.len(),
                ComputeRequest::EvalGru(b) => b.blobs.len(),
                ComputeRequest::EvalCombine(b) => b.blobs.len(),
                ComputeRequest::FinalizeCombine(b) => b.blobs.len(),
                ComputeRequest::FinalizeGru(b) => b.blobs.len(),
                ComputeRequest::CurateScreen(b) => b.blobs.len(),
                _ => 0,
            })
    }
}

pub(super) struct Input {
    pub payload: ComputeRequest,
    eval_memory: EvalMemoryPlan,
    pub ordered: Option<Mutex<OrderedStreamInput>>,
    pub ordered_kind: Option<ComputeKind>,
    pub ordered_len: usize,
    pub work_units: usize,
    pub max_parallelism: usize,
    pub bytes: usize,
    pub manifest_id: Option<String>,
    ends: Vec<usize>,
    offsets: Vec<usize>,
    frame_budget: usize,
    max_chunk_items: Option<usize>,
    exact: Option<ExactPlan>,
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
    pub fn ordered(
        kind: ComputeKind,
        specs: Vec<OrderedItemSpec>,
        manifest_id: Option<String>,
    ) -> Self {
        let len = specs.len();
        let placeholder = ComputeRequest::FinalizeRound(FinalizeRoundBatch::default());
        Self {
            payload: placeholder,
            eval_memory: EvalMemoryPlan::default(),
            ordered: Some(Mutex::new(OrderedStreamInput::new(specs))),
            ordered_kind: Some(kind),
            ordered_len: len,
            work_units: 1,
            max_parallelism: len.max(1),
            bytes: 0,
            manifest_id,
            ends: Vec::new(),
            offsets: Vec::new(),
            frame_budget: 0,
            max_chunk_items: Some(1),
            exact: None,
        }
    }
    pub fn is_ordered(&self) -> bool {
        self.ordered.is_some()
    }
    pub fn kind(&self) -> ComputeKind {
        self.ordered_kind.unwrap_or_else(|| self.payload.kind())
    }
    pub fn ordered_enqueued(&self) -> usize {
        self.ordered
            .as_ref()
            .map_or(self.len(), |o| o.lock().unwrap().enqueued)
    }
    pub fn ordered_spec(&self, idx: usize) -> Option<OrderedItemSpec> {
        self.ordered
            .as_ref()
            .and_then(|o| o.lock().unwrap().specs.get(idx).cloned())
    }
    /// The ordered producer retains a single copy until the logical item is
    /// delivered. Admission must not clone binary attachments on each poll.
    pub fn with_request<T>(&self, idx: usize, f: impl FnOnce(&ComputeRequest) -> T) -> Option<T> {
        self.with_memory_plan(idx, |req, _| f(req))
    }
    pub fn with_memory_plan<T>(
        &self,
        idx: usize,
        f: impl FnOnce(&ComputeRequest, &EvalMemoryPlan) -> T,
    ) -> Option<T> {
        if let Some(ordered) = &self.ordered {
            let guard = ordered.lock().unwrap();
            guard
                .ready
                .get(&idx)
                .map(|item| f(&item.request, &item.eval_memory))
        } else {
            Some(f(&self.payload, &self.eval_memory))
        }
    }
    pub fn new(payload: ComputeRequest, manifest_id: Option<String>) -> Result<Self, ProtoError> {
        let input = Self::with_max_chunk_items(payload, manifest_id, None)?;
        input.check_frame_budget()?;
        Ok(input)
    }
    pub fn with_max_chunk_items(
        payload: ComputeRequest,
        manifest_id: Option<String>,
        max_chunk_items: Option<usize>,
    ) -> Result<Self, ProtoError> {
        use ComputeRequest::*;
        let mut ends = Vec::new();
        let mut exact = None;
        let mut work_units = payload.estimated_units().max(1);
        let mut max_parallelism = usize::MAX;
        let offsets = match &payload {
            CurateInspect(b) => offsets(&b.items)?,
            ComputeFingerprints(b) | RefreshFingerprints(b) => offsets(&b.items)?,
            EvalSeeds(b) => offsets(&b.items)?,
            ScreenTop5(b) => {
                b.validate()?;
                offsets(&b.items)?
            }
            EvalGpBatch(b) => offsets(&b.items)?,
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
                max_parallelism = b.candidates.len().max(1);
                Vec::new()
            }
            RunBacktest(b) => {
                let end = b
                    .end_date
                    .map_or_else(|| Utc::now().date_naive(), |d| d.as_naive_date());
                work_units =
                    (((end - b.start_date.as_naive_date()).num_days() + 1) * 5 / 7).max(1) as usize;
                max_parallelism = b.estimated_parallelism();
                Vec::new()
            }
            ExportFactorScores(b) => {
                work_units = (((b.export_end.as_naive_date() - b.export_start.as_naive_date())
                    .num_days()
                    + 1)
                    * 5
                    / 7)
                .max(1) as usize;
                max_parallelism = 1;
                Vec::new()
            }
            ComputeMarketStats(b) => {
                work_units =
                    (((b.end_date.as_naive_date() - b.start_date.as_naive_date()).num_days() + 1)
                        * 5
                        / 7)
                    .max(1) as usize;
                max_parallelism = 1;
                Vec::new()
            }
            RunCryptoBacktest(b) => {
                let days = ((b.end_time_ms - b.start_time_ms) / qsuite_core::DAY_MS).max(1);
                work_units = days as usize;
                max_parallelism = 1;
                Vec::new()
            }
            PrepareCuration(_) | PrepareSeedEval(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            ExactDedup(b) => {
                let plan = ExactPlan::new(b)?;
                work_units = plan.len().max(1);
                max_parallelism = work_units;
                exact = Some(plan);
                Vec::new()
            }
            RunCombine(_) | RunCombineShard(_) => {
                // Preserve estimated_units() (folds * seeds) for P2 fold_seed accounting.
                Vec::new()
            }
            PrepareCombine(_) | FinalizeCombine(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            PrepareGru(_) | FinalizeGru(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            RunGruTrain(r) => {
                if matches!(
                    r.device_preference,
                    qsuite_factor_types::gru::DevicePreference::Cuda
                        | qsuite_factor_types::gru::DevicePreference::Metal
                ) {
                    max_parallelism = 1;
                } else {
                    max_parallelism = work_units.max(1);
                }
                Vec::new()
            }
            RunGruShard(r) => {
                if matches!(
                    r.device_preference,
                    qsuite_factor_types::gru::DevicePreference::Cuda
                        | qsuite_factor_types::gru::DevicePreference::Metal
                ) {
                    max_parallelism = 1;
                } else {
                    max_parallelism = work_units.max(1);
                }
                Vec::new()
            }
            EvalGru(b) => {
                if matches!(b.task, GruEvalTask::Prepare | GruEvalTask::Evaluate(_)) {
                    max_parallelism = 1;
                } else {
                    max_parallelism = work_units;
                }
                Vec::new()
            }
            EvalSingleFactor(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            CompileStrategy(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            EvalCombine(_) | EvalCryptoFactor(_) | RunCryptoCombine(_) | RunCryptoGru(_) => {
                Vec::new()
            }
            FinalizeRound(_) => {
                return Err(ProtoError::Invalid("control message in compute queue"));
            }
        };
        let bytes = size(&payload)?
            + match &payload {
                RunBacktest(b) => b.blobs.len(),
                ExportFactorScores(b) => b.blobs.len(),
                RunCryptoBacktest(b) => b.blobs.len(),
                EvalGru(b) => b.blobs.len(),
                EvalCombine(b) => b.blobs.len(),
                FinalizeCombine(b) => b.blobs.len(),
                FinalizeGru(b) => b.blobs.len(),
                CurateScreen(b) => b.blobs.len(),
                _ => 0,
            };
        let mut input = Self {
            eval_memory: EvalMemoryPlan::prepare(&payload)?,
            payload,
            ordered: None,
            ordered_kind: None,
            ordered_len: 0,
            work_units,
            max_parallelism,
            manifest_id,
            bytes,
            ends,
            offsets,
            frame_budget: 0,
            max_chunk_items: max_chunk_items.map(|n| n.max(1)),
            exact,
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
                estimated_core_secs: None,
                payload: input.slice(0..0),
            };
            input.frame_budget = MAX_MESSAGE_BYTES.saturating_sub(size(&header)? + 4);
        }
        Ok(input)
    }
    pub fn check_frame_budget(&self) -> Result<(), ProtoError> {
        let mut start = 0;
        for &end in &self.ends {
            if self.offsets[end] - self.offsets[start] > self.frame_budget {
                return Err(ProtoError::TooLarge);
            }
            start = end;
        }
        Ok(())
    }
    pub fn len(&self) -> usize {
        if self.is_ordered() {
            self.ordered_len
        } else if self.exact.is_some() {
            self.work_units
        } else {
            self.ends.last().copied().unwrap_or(1)
        }
    }
    pub fn units(&self, range: Range<usize>) -> usize {
        if let Some(ordered) = &self.ordered {
            let guard = ordered.lock().unwrap();
            return range
                .filter_map(|i| guard.specs.get(i).map(|s| s.work_units.max(1)))
                .sum::<usize>()
                .max(1);
        }
        if self.ends.is_empty() && self.exact.is_none() {
            self.work_units
        } else {
            range.len()
        }
    }
    pub fn split_point(&self, range: &Range<usize>) -> Option<usize> {
        if self.is_ordered() {
            return None;
        }
        if self.exact.is_some() {
            return (range.len() > 1).then(|| range.start + range.len() / 2);
        }
        let first = self.ends.partition_point(|&n| n <= range.start);
        let last = self.ends.partition_point(|&n| n < range.end);
        (first < last).then(|| self.ends[first + (last - first - 1) / 2])
    }
    pub fn end(&self, start: usize, target: usize) -> Result<usize, ProtoError> {
        if self.is_ordered() {
            return Ok(start.saturating_add(1).min(self.ordered_len));
        }
        if let Some(plan) = &self.exact {
            return Ok(plan.end(start, target));
        }
        if self.ends.is_empty() {
            return Ok(1);
        }
        let lower = self.ends.partition_point(|&n| n <= start);
        let target = self.max_chunk_items.map_or(target, |cap| target.min(cap));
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
        if let Some(ordered) = &self.ordered {
            return ordered
                .lock()
                .unwrap()
                .request_for(range.start)
                .expect("ordered request retained until completion")
                .clone();
        }
        if let (Some(plan), ComputeRequest::ExactDedup(b)) = (&self.exact, &self.payload) {
            return ComputeRequest::ExactDedup(plan.slice(b, range));
        }
        if self.ends.is_empty() {
            return self.payload.clone();
        }
        slice_request_range(&self.payload, range)
    }
    pub fn merge(&self, responses: Vec<ComputeResponse>) -> Result<ComputeResponse, ProtoError> {
        match &self.payload {
            ComputeRequest::ExactDedup(b) => ExactPlan::merge(b, responses),
            _ => merge_compute_responses(responses),
        }
    }
    pub fn validate(&self, range: Range<usize>, out: &ComputeResponse) -> Result<(), ProtoError> {
        if let Some(ordered) = &self.ordered {
            let idx = range.start;
            let guard = ordered.lock().unwrap();
            let req = guard
                .request_for(idx)
                .ok_or(ProtoError::Invalid("missing ordered request for validate"))?;
            return validate_pair(None, req, 0..1, out);
        }
        validate_pair(self.exact.as_ref(), &self.payload, range, out)
    }
    pub fn release_ordered_item(&self, idx: usize) -> usize {
        let Some(ordered) = &self.ordered else {
            return 0;
        };
        let mut guard = ordered.lock().unwrap();
        guard.ready.remove(&idx).map_or(0, |item| item.bytes)
    }
}

fn validate_pair(
    exact: Option<&ExactPlan>,
    payload: &ComputeRequest,
    range: Range<usize>,
    out: &ComputeResponse,
) -> Result<(), ProtoError> {
    use ComputeRequest::*;
    use ComputeResponse::*;
    let range = if matches!(
        payload,
        EvalSeeds(b) if b.items.is_empty()
    ) || matches!(
        payload,
        CurateInspect(b) if b.items.is_empty()
    ) || matches!(
        payload,
        ComputeFingerprints(b) | RefreshFingerprints(b) if b.items.is_empty()
    ) || matches!(
        payload,
        EvalCandidates(b) if b.items.is_empty()
    ) || matches!(
        payload,
        EvalGpBatch(b) if b.items.is_empty()
    ) {
        0..0
    } else {
        range
    };
    let valid = match (payload, out) {
        (ScreenTop5(b), Top5Screened(o)) => {
            // The research caller has the prepared snapshot and compiled expression
            // hashes. Check the wire contract here without compiling factors again.
            let hash = |s: &str| s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit());
            o.validate_metrics()?;
            b.horizon == o.horizon
                && hash(&o.eval_config_hash)
                && b.items.get(range).is_some_and(|expected| {
                    !expected.is_empty()
                        && expected.len() == o.items.len()
                        && expected
                            .iter()
                            .zip(&o.items)
                            .all(|((id, _), item)| *id == item.factor_id && hash(&item.expr_hash))
                })
        }
        (EvalSeeds(b), SeedsEvaluated(o)) => {
            check_blobs(
                &o.meta,
                &o.blobs,
                o.items.iter().filter_map(|i| i.fingerprint.as_ref()),
            )?;
            o.panel_scope == o.meta.panel_scope
                && (!b.omit_series
                    || o.items
                        .iter()
                        .filter_map(|i| i.report.as_ref())
                        .all(|r| r.daily.is_empty() && r.ic_series.is_empty()))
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
        (EvalGpBatch(b), GpBatchEvaluated(o)) => {
            check_blobs(
                &o.meta,
                &o.blobs,
                o.items.iter().filter_map(|i| i.fingerprint.as_ref()),
            )?;
            let items = &b.items[range];
            items.len() == o.items.len()
                && items
                    .iter()
                    .zip(&o.items)
                    .all(|(i, r)| i.key_id == r.key_id)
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
                    if i.key_id != r.key_id {
                        return false;
                    }
                    let expr_matches = (r.expr_toml == i.expr_toml
                        && r.unflipped_toml == i.unflipped_toml)
                        || (b.quality_gate.auto_flip_sign
                            && r.unflipped_toml.as_deref() == Some(i.expr_toml.as_str())
                            && qsuite_worker_proto::gate::negate_factor_toml(&i.expr_toml)
                                .is_ok_and(|flipped| flipped == r.expr_toml));
                    if !expr_matches {
                        return false;
                    }
                    if let Ok(Some(q)) = &r.evaluation
                        && qsuite_worker_proto::validate_candidate_eval_report(
                            &r.expr_toml,
                            &b.eval,
                            &q.report,
                        )
                        .is_err()
                    {
                        return false;
                    }
                    true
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
        (CurateScreen(b), CurationScreened(CurateScreenOutput::NeedsFullSync)) => {
            b.scope == ScreenScope::Bucket && b.base_revision != 0
        }
        (ComputeRequest::PrepareGru(_), ComputeResponse::GruPrepared(_)) => true,
        (ComputeRequest::RunGruShard(req), ComputeResponse::GruShardCompleted(o)) => {
            let model = o.model_blob.bytes(&o.blobs)?;
            verify_blob_sha256(model, &o.model_sha256)?;
            let signal = o.signal_blob.bytes(&o.blobs)?;
            verify_blob_sha256(signal, &o.signal_sha256)?;
            !model.is_empty()
                && o.fold_start == req.fold_start
                && o.fold_end == req.fold_end
                && o.folds.len() == o.fold_end.saturating_sub(o.fold_start)
        }
        (ComputeRequest::RunGruTrain(b), ComputeResponse::RunGruTrain(o)) => {
            let model = o.model_blob.bytes(&o.blobs)?;
            verify_blob_sha256(model, &o.model_sha256)?;
            if o.model_blob.offset != 0 {
                return Err(ProtoError::Invalid("GRU model blob must start at offset 0"));
            }
            let mut end = model.len();
            if let Some(fp) = &o.fingerprint {
                if fp.data.offset as usize != end {
                    return Err(ProtoError::Invalid("GRU fingerprint offset mismatch"));
                }
                let fp_bytes = fp.verify_compressed_attachment(&o.blobs)?;
                end += fp_bytes.len();
            }
            if end != o.blobs.len() {
                return Err(ProtoError::Invalid("unclaimed GRU response bytes"));
            }
            !model.is_empty() && b.fingerprint.is_some() == o.fingerprint.is_some()
        }
        (ComputeRequest::FinalizeGru(b), ComputeResponse::RunGruTrain(o)) => {
            let model = o.model_blob.bytes(&o.blobs)?;
            verify_blob_sha256(model, &o.model_sha256)?;
            if o.model_blob.offset != 0 {
                return Err(ProtoError::Invalid("GRU model blob must start at offset 0"));
            }
            let mut end = model.len();
            if let Some(fp) = &o.fingerprint {
                if fp.data.offset as usize != end {
                    return Err(ProtoError::Invalid("GRU fingerprint offset mismatch"));
                }
                let fp_bytes = fp.verify_compressed_attachment(&o.blobs)?;
                end += fp_bytes.len();
            }
            if end != o.blobs.len() {
                return Err(ProtoError::Invalid("unclaimed GRU response bytes"));
            }
            !model.is_empty() && b.fingerprint.is_some() == o.fingerprint.is_some()
        }
        (ComputeRequest::EvalGru(b), ComputeResponse::EvalGru(o)) => matches!(
            (&b.task, o.as_ref()),
            (GruEvalTask::Prepare, EvalGruResponse::Prepared { .. })
                | (GruEvalTask::Evaluate(_), EvalGruResponse::Evaluated(_))
                | (GruEvalTask::Screen { .. }, EvalGruResponse::Screened(_))
                | (GruEvalTask::Exact { .. }, EvalGruResponse::Exact(_))
                | (
                    GruEvalTask::CorrMatrix { .. } | GruEvalTask::CorrPairSpill { .. },
                    EvalGruResponse::CorrPairs(_)
                )
        ),
        (PrepareCombine(_), CombinePrepared(_)) => true,
        (RunCombineShard(req), CombineShardCompleted(o)) => {
            let model = o.model_blob.bytes(&o.blobs)?;
            verify_blob_sha256(model, &o.model_sha256)?;
            let signal = o.signal_blob.bytes(&o.blobs)?;
            verify_blob_sha256(signal, &o.signal_sha256)?;
            !model.is_empty()
                && o.fold_start == req.fold_start
                && o.fold_end == req.fold_end
                && o.folds.len() == o.fold_end.saturating_sub(o.fold_start)
                && o.fold_summaries.len() == o.folds.len()
        }
        (RunCombine(_) | FinalizeCombine(_), CombineCompleted(o)) => {
            let model = o.model_blob.bytes(&o.blobs)?;
            verify_blob_sha256(model, &o.model_sha256)?;
            !model.is_empty()
                && o.fold_summaries
                    .windows(2)
                    .all(|p| p[0].fold_index < p[1].fold_index)
                && o.fold_summaries
                    .iter()
                    .map(|m| (m.fold_index, m.pred_start, m.pred_end))
                    .eq(o
                        .report
                        .folds
                        .iter()
                        .map(|m| (m.fold_index, m.pred_start, m.pred_end)))
        }
        (ExactDedup(b), DedupCompleted(o)) => {
            exact.as_ref().is_some_and(|plan| plan.valid(b, range, o))
        }
        (PrepareSeedEval(_), SeedEvalPrepared(_))
        | (PrepareCuration(_), CurationPrepared(_))
        | (RunBacktest(_), BacktestCompleted(_))
        | (RunCryptoBacktest(_), BacktestCompleted(_))
        | (EvalCombine(_), CombineEvaluated(_)) => true,
        (EvalSingleFactor(req), SingleFactorEvaluated(out)) => {
            qsuite_worker_proto::validate_single_factor_eval_report(req, &out.report).is_ok()
        }
        (EvalCryptoFactor(req), CryptoFactorEvaluated(report)) => {
            qsuite_worker_proto::validate_crypto_eval_report(req, report).is_ok()
        }
        (RunCryptoCombine(req), CryptoCombineCompleted(report)) => {
            qsuite_worker_proto::validate_time_series_eval_contract(
                &req.instruments,
                &req.eval_config,
                &report.eval,
            )
            .is_ok()
        }
        (RunCryptoGru(req), CryptoGruCompleted(out)) => {
            qsuite_worker_proto::validate_time_series_eval_contract(
                &req.instruments,
                &req.eval_config,
                &out.eval,
            )
            .is_ok()
        }
        (CompileStrategy(req), StrategyCompiled(out)) => {
            out.request_id == req.request_id
                && out.target_abi == req.target_abi
                && out.sdk_fingerprint == req.sdk_fingerprint
                && out.source_sha256.eq_ignore_ascii_case(&req.source_sha256)
        }
        (ExportFactorScores(req), FactorScoresExported(out)) => {
            out.format == req.format && out.payload.len() as u64 == out.total_bytes
        }
        (ComputeMarketStats(req), MarketStatsComputed(out)) => {
            out.format == req.format && out.payload.len() as u64 == out.total_bytes
        }
        _ => false,
    };
    valid
        .then_some(())
        .ok_or(ProtoError::Invalid("chunk result does not match input"))
}

fn check_blobs<'a>(
    meta: &ContextMeta,
    blobs: &[u8],
    fps: impl Iterator<Item = &'a WireFingerprint>,
) -> Result<(), ProtoError> {
    let mut offset = 0;
    for fp in fps {
        if fp.data.offset as usize != offset
            || (fp.security_count, fp.sample_days) != meta.expected_dims
            || fp.fp_config_hash != meta.fp_config_hash
        {
            return Err(ProtoError::Invalid("fingerprint context or offset"));
        }
        let bytes = fp.verify_compressed_attachment(blobs)?;
        offset += bytes.len();
    }
    if offset != blobs.len() {
        return Err(ProtoError::Invalid("unclaimed fingerprint bytes"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_meta() -> ContextMeta {
        ContextMeta {
            panel_scope: "scope".into(),
            fp_config_hash: "fp-hash".into(),
            expected_dims: (2, 2),
            warmup_days: 0,
        }
    }

    fn valid_fp() -> qsuite_factor_types::eval::FactorFingerprint {
        let d = "2025-01-02".parse().unwrap();
        qsuite_factor_types::eval::FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("fp-hash").unwrap(),
            data_latest_date: d,
            start_date: d,
            end_date: d,
            universe: "all-stock".into(),
            neutralize: qsuite_eval::NeutralizeMode::None,
            sample_days: 2,
            security_count: 2,
            coverage_ratio: 1.0,
            data: vec![1, -1, 0, 2],
        }
    }

    #[test]
    fn check_blobs_accepts_verified_zlib_and_rejects_corrupt_or_raw_attachments() {
        let meta = valid_meta();
        let mut blobs = Vec::new();
        let wire = WireFingerprint::attach(valid_fp(), &mut blobs).unwrap();
        check_blobs(&meta, &blobs, std::iter::once(&wire)).unwrap();

        // Reject Raw encoding.
        let mut raw = wire.clone();
        raw.encoding = FingerprintEncoding::Raw;
        assert!(check_blobs(&meta, &blobs, std::iter::once(&raw)).is_err());

        // Reject digest mismatch.
        let mut bad_sha = wire.clone();
        bad_sha.blob_sha256 = "f".repeat(64);
        assert!(check_blobs(&meta, &blobs, std::iter::once(&bad_sha)).is_err());

        // Reject invalid zlib header.
        let mut bad_hdr = blobs.clone();
        bad_hdr[0] = 0x00;
        assert!(check_blobs(&meta, &bad_hdr, std::iter::once(&wire)).is_err());

        // Reject truncation / extra unclaimed bytes.
        let mut extra = blobs.clone();
        extra.push(0);
        assert!(check_blobs(&meta, &extra, std::iter::once(&wire)).is_err());
        let mut trunc = blobs.clone();
        trunc.pop();
        assert!(check_blobs(&meta, &trunc, std::iter::once(&wire)).is_err());

        // Reject dimension mismatch / overflow.
        let mut bad_dims = wire.clone();
        bad_dims.security_count = usize::MAX;
        assert!(check_blobs(&meta, &blobs, std::iter::once(&bad_dims)).is_err());
    }

    #[test]
    fn validate_chunk_rejects_crypto_and_cs_contract_mismatches() {
        use qsuite_eval::{
            TimeSeriesEvalConfig, TimeSeriesEvalMetrics, TimeSeriesEvalReport,
            TimeSeriesPositionMode,
        };

        let expr_toml = "[steps]\noutput = 'to_raw_number(volume)'";
        let start_ms = 1_704_067_200_000_i64; // 2024-01-01T00:00:00Z
        let end_ms = 1_706_659_199_999_i64; // 2024-01-30T23:59:59.999Z
        let eval_cfg = TimeSeriesEvalConfig {
            interval: qsuite_core::BarInterval::H1,
            start_time_ms: start_ms,
            end_time_ms: Some(end_ms),
            fee_bps: 5.0,
            ..TimeSeriesEvalConfig::new(qsuite_core::BarInterval::H1, start_ms)
        };
        let req = EvalCryptoFactorRequest {
            spec_toml: expr_toml.into(),
            params: Default::default(),
            instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            eval_config: eval_cfg.clone(),
            include_series: false,
        };
        let report = TimeSeriesEvalReport {
            expr_hash: qsuite_worker_proto::validate_crypto_eval_report(
                &req,
                &TimeSeriesEvalReport {
                    expr_hash: String::new(),
                    eval_config_hash: "h".into(),
                    interval: "1h".into(),
                    instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
                    position_mode: TimeSeriesPositionMode::LongShort,
                    fee_bps: 5.0,
                    start_time_ms: start_ms,
                    end_time_ms: end_ms,
                    data_cutoff_time_ms: end_ms,
                    metrics: TimeSeriesEvalMetrics {
                        bars: 100,
                        days: 4.0,
                        total_net_return: 0.1,
                        total_gross_return: 0.12,
                        total_funding_drag: 0.01,
                        total_fee_drag: 0.01,
                        ann_net_return: 0.5,
                        net_sharpe: Some(1.5),
                        gross_sharpe: Some(1.6),
                        net_sortino: Some(1.8),
                        net_calmar: Some(2.0),
                        max_drawdown: 0.05,
                        max_dd_duration_days: 2.0,
                        profit_factor: Some(1.5),
                        net_bps_per_turnover: Some(4.0),
                        daily_turnover: 0.3,
                        long_net_sharpe: Some(1.5),
                        long_net_return: 0.05,
                        short_net_sharpe: Some(1.5),
                        short_net_return: 0.05,
                        benchmark_net_return: 0.02,
                        excess_vs_hodl: 0.08,
                        positive_subperiod_ratio: 0.8,
                        worst_subperiod_sharpe: Some(0.4),
                        active_exposure_ratio: 0.8,
                        valid_coverage_ratio: 0.9,
                        first_valid_time_ms: Some(start_ms),
                        signal_half_life_bars: Some(6.0),
                        bankrupted: false,
                        bankruptcy_time_ms: None,
                    },
                    subperiods: vec![],
                    daily_curve: vec![],
                },
            )
            .unwrap_err()
            .to_string(),
            eval_config_hash: "h".into(),
            interval: "1h".into(),
            instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            position_mode: TimeSeriesPositionMode::LongShort,
            fee_bps: 5.0,
            start_time_ms: start_ms,
            end_time_ms: end_ms,
            data_cutoff_time_ms: end_ms,
            metrics: TimeSeriesEvalMetrics {
                bars: 100,
                days: 4.0,
                total_net_return: 0.1,
                total_gross_return: 0.12,
                total_funding_drag: 0.01,
                total_fee_drag: 0.01,
                ann_net_return: 0.5,
                net_sharpe: Some(1.5),
                gross_sharpe: Some(1.6),
                net_sortino: Some(1.8),
                net_calmar: Some(2.0),
                max_drawdown: 0.05,
                max_dd_duration_days: 2.0,
                profit_factor: Some(1.5),
                net_bps_per_turnover: Some(4.0),
                daily_turnover: 0.3,
                long_net_sharpe: Some(1.5),
                long_net_return: 0.05,
                short_net_sharpe: Some(1.5),
                short_net_return: 0.05,
                benchmark_net_return: 0.02,
                excess_vs_hodl: 0.08,
                positive_subperiod_ratio: 0.8,
                worst_subperiod_sharpe: Some(0.4),
                active_exposure_ratio: 0.8,
                valid_coverage_ratio: 0.9,
                first_valid_time_ms: Some(start_ms),
                signal_half_life_bars: Some(6.0),
                bankrupted: false,
                bankruptcy_time_ms: None,
            },
            subperiods: vec![],
            daily_curve: vec![],
        };
        let crypto_req = ComputeRequest::EvalCryptoFactor(Box::new(req.clone()));
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(report.clone())),
            )
            .is_err(),
            "mismatched expr_hash must be rejected"
        );

        let mut wrong_sym = report.clone();
        wrong_sym.instruments = vec!["ETHUSDT-PERP.BINANCE".into()];
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_sym)),
            )
            .is_err()
        );
        let mut wrong_interval = report.clone();
        wrong_interval.interval = "4h".into();
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_interval)),
            )
            .is_err()
        );
        let mut wrong_fee = report.clone();
        wrong_fee.fee_bps = 10.0;
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_fee)),
            )
            .is_err()
        );
        let mut wrong_end = report.clone();
        wrong_end.end_time_ms = end_ms + 1;
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_end)),
            )
            .is_err()
        );
        let mut wrong_start = report.clone();
        wrong_start.start_time_ms = start_ms - 1;
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_start)),
            )
            .is_err()
        );
        let mut wrong_mode = report.clone();
        wrong_mode.position_mode = TimeSeriesPositionMode::LongOnly;
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_mode)),
            )
            .is_err()
        );
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, expr_toml).unwrap();
        let mut valid_report = report.clone();
        valid_report.expr_hash = checked.expr_hash;
        assert!(
            validate_pair(
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(valid_report)),
            )
            .is_ok()
        );
        assert!(
            qsuite_worker_proto::validate_time_series_eval_contract(
                &req.instruments,
                &eval_cfg,
                &report
            )
            .is_ok()
        );
    }
}
