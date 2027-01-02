use super::*;
use std::ops::Range;
mod exact;
use exact::ExactPlan;
#[cfg(test)]
mod score_export_units_tests;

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
            PortfolioAttributed(v) => v.pending.len(),
            SeedsEvaluated(v) => v.blobs.len(),
            FactorCne5(v) => v.blobs.len(),
            RunGruTrain(v) => v.blobs.len(),
            GruShardCompleted(v) => v.blobs.len(),
            CombineShardCompleted(v) => v.blobs.len(),
            CombineCompleted(v) => v.blobs.len(),
            CombineEvaluated(v) => v.blobs.len(),
            CurationInspected(v) => v.blobs.len(),
            FingerprintsComputed(v) | FingerprintsRefreshed(v) => v.blobs.len(),
            EvalGru(v) => match v.as_ref() {
                EvalGruResponse::Fingerprints(o) => o.blobs.len(),
                _ => 0,
            },
            CandidatesEvaluated(v) => v.blobs.len(),
            GpBatchEvaluated(v) => v.blobs.len(),
            StrategyCompiled(v) => v.blobs.len(),
            _ => 0,
        })
}

pub(super) struct ReadyItem {
    pub model: Option<usize>,
    pub request: ComputeRequest,
    pub bytes: usize,
    eval_memory: EvalMemoryPlan,
}

impl ReadyItem {
    pub fn new(request: ComputeRequest) -> Result<Self, ProtoError> {
        Ok(Self {
            model: None,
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
                ComputeRequest::PortfolioCne5(b) => b.blobs.len(),
                ComputeRequest::RunBacktest(b) => b.blobs.len(),
                ComputeRequest::ExportFactorScores(b) => b.blobs.len(),
                ComputeRequest::EvalFactorCne5(b) => b.blobs.len(),
                ComputeRequest::EvalGru(b) => b.blobs.len(),
                ComputeRequest::RunCombine(b) => b.blobs.len(),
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
        mut max_chunk_items: Option<usize>,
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
            ScreenCne5(b) => {
                b.validate()?;
                max_chunk_items = Some(
                    max_chunk_items
                        .unwrap_or(usize::MAX)
                        .min(ScreenCne5Batch::MAX_ITEMS),
                );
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
            ExportFactorScores(_) | EvalFactorCne5(_) => {
                max_parallelism = 1;
                Vec::new()
            }
            PortfolioCne5(_) => {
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
                max_parallelism = b.task.parallelism_limit().unwrap_or(work_units);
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
                PortfolioCne5(b) => b.blobs.len(),
                RunBacktest(b) => b.blobs.len(),
                ExportFactorScores(b) => b.blobs.len(),
                EvalFactorCne5(b) => b.blobs.len(),
                RunCryptoBacktest(b) => b.blobs.len(),
                EvalGru(b) => b.blobs.len(),
                RunCombine(b) => b.blobs.len(),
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
    pub(super) fn max_chunk_items(&self) -> Option<usize> {
        self.max_chunk_items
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
        self.slice_observed(range, None)
    }
    pub fn slice_observed(
        &self,
        range: Range<usize>,
        model: Option<&mut Option<usize>>,
    ) -> ComputeRequest {
        if let Some(ordered) = &self.ordered {
            let ready = ordered.lock().unwrap();
            let item = ready
                .ready
                .get(&range.start)
                .expect("ordered request retained until completion");
            if let Some(m) = model {
                *m = item.model;
            }
            return item.request.clone();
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
            return validate_pair(None, self.manifest_id.as_deref(), req, 0..1, out);
        }
        validate_pair(
            self.exact.as_ref(),
            self.manifest_id.as_deref(),
            &self.payload,
            range,
            out,
        )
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
    manifest_id: Option<&str>,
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
    // The research caller has the prepared snapshot and compiled expression
    // hashes. Check the wire contract here without compiling factors again.
    let hash = |s: &str| {
        s.len() == 64 && s.bytes().all(|c| c.is_ascii_hexdigit()) && s.bytes().any(|c| c != b'0')
    };
    let valid = match (payload, out) {
        (ScreenCne5(b), Cne5Screened(o)) => {
            o.validate_metrics()?;
            b.ret_kind == o.ret_kind
                && hash(&o.eval_config_hash)
                && hash(&o.cne5_spec_hash)
                && b.items.get(range).is_some_and(|expected| {
                    !expected.is_empty()
                        && expected.len() == o.items.len()
                        && expected
                            .iter()
                            .zip(&o.items)
                            .all(|((id, _), (got, expr_hash, _))| id == got && hash(expr_hash))
                })
        }
        (ScreenTop5(b), Top5Screened(o)) => {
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
            let Some(manifest_id) = manifest_id else {
                return Err(ProtoError::Invalid(
                    "missing manifest_id for EvalCandidates",
                ));
            };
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
                            manifest_id,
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
            if let Some(attachment) = &o.cne5 {
                if !b.diagnose_cne5 || attachment.curve.offset as usize != end {
                    return Err(ProtoError::Invalid("unexpected GRU CNE5 attachment"));
                }
                end += attachment.unpack(&o.blobs)?.blobs.len();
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
            if let Some(attachment) = &o.cne5 {
                if !b.diagnose_cne5 || attachment.curve.offset as usize != end {
                    return Err(ProtoError::Invalid("unexpected GRU CNE5 attachment"));
                }
                end += attachment.unpack(&o.blobs)?.blobs.len();
            }
            if end != o.blobs.len() {
                return Err(ProtoError::Invalid("unclaimed GRU response bytes"));
            }
            !model.is_empty() && b.fingerprint.is_some() == o.fingerprint.is_some()
        }
        (ComputeRequest::EvalGru(b), ComputeResponse::EvalGru(o)) => match (&b.task, o.as_ref()) {
            (GruEvalTask::Fingerprints { sources }, EvalGruResponse::Fingerprints(o)) => {
                check_blobs(&o.meta, &o.blobs, o.fingerprints.iter().map(|i| &i.1))?;
                !sources.is_empty()
                    && sources
                        .iter()
                        .map(|s| s.0)
                        .eq(o.fingerprints.iter().map(|i| i.0))
            }
            (GruEvalTask::Prepare, EvalGruResponse::Prepared { .. })
            | (GruEvalTask::Evaluate(_), EvalGruResponse::Evaluated(_))
            | (GruEvalTask::Screen { .. }, EvalGruResponse::Screened(_))
            | (GruEvalTask::Exact { .. }, EvalGruResponse::Exact(_))
            | (
                GruEvalTask::CorrMatrix { .. } | GruEvalTask::CorrPairSpill { .. },
                EvalGruResponse::CorrPairs(_),
            ) => true,
            _ => false,
        },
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
        (EvalSingleFactor(req), SingleFactorEvaluated(out)) => manifest_id.is_some_and(|mid| {
            qsuite_worker_proto::validate_single_factor_eval_report(req, mid, &out.report).is_ok()
        }),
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
        (EvalFactorCne5(req), FactorCne5(out)) => {
            let hash = |s: &str| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
                    && s.bytes().any(|b| b != b'0')
            };
            let end = req.eval.end.unwrap_or(req.unlocked_end);
            range == (0..1)
                && manifest_id == Some(req.market_manifest.as_str())
                && !req.market_manifest.is_empty()
                && end <= req.unlocked_end
                && out.start_date == req.eval.start
                && out.end_date == end
                && hash(&out.eval_config_hash)
                && hash(&out.cne5_spec_hash)
                && (0.0..=1.0).contains(&out.summary.avg_coverage)
                && out.summary.extra.ridge_days <= out.summary.valid_days
                && out.summary.extra.top_industries.len() <= 3
                && qsuite_risk_cne5::codec::decode_daily(&out.blobs, req.eval.start, end)
                    .is_ok_and(|days| days.len() == out.summary.valid_days)
        }
        (PortfolioCne5(req), PortfolioAttributed(out)) => {
            manifest_id == Some(req.market_manifest.as_str()) && out.matches_request(req)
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
            ExecPriceMode, TimeSeriesEvalConfig, TimeSeriesEvalMetrics, TimeSeriesEvalReport,
            TimeSeriesPositionMode,
        };

        let expr_toml = "[steps]\noutput = 'to_raw_number(volume)'";
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, expr_toml).unwrap();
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
        let expected_hash = qsuite_eval::time_series_eval_config_hash(
            &checked.expr_hash,
            &req.instruments,
            &eval_cfg,
            end_ms,
        )
        .unwrap();
        let report = TimeSeriesEvalReport {
            expr_hash: checked.expr_hash.clone(),
            eval_config_hash: expected_hash,
            interval: "1h".into(),
            instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
            position_mode: TimeSeriesPositionMode::LongShort,
            exec_price: Some(ExecPriceMode::Open),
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
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(report.clone())),
            )
            .is_ok()
        );

        let mut wrong_hash = report.clone();
        wrong_hash.expr_hash = "wrong".into();
        assert!(
            validate_pair(
                None,
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_hash)),
            )
            .is_err(),
            "mismatched expr_hash must be rejected"
        );
        let mut zero_cfg_hash = report.clone();
        zero_cfg_hash.eval_config_hash = "0".repeat(64);
        assert!(
            validate_pair(
                None,
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(zero_cfg_hash)),
            )
            .is_err(),
            "all-zero eval_config_hash must be rejected"
        );
        let mut vwap_req = req.clone();
        vwap_req.eval_config.exec_price = ExecPriceMode::Vwap;
        assert!(
            validate_pair(
                None,
                None,
                &ComputeRequest::EvalCryptoFactor(Box::new(vwap_req)),
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(report.clone())),
            )
            .is_err(),
            "VWAP request paired with Open report must be rejected"
        );

        let mut wrong_sym = report.clone();
        wrong_sym.instruments = vec!["ETHUSDT-PERP.BINANCE".into()];
        assert!(
            validate_pair(
                None,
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
                None,
                &crypto_req,
                0..1,
                &ComputeResponse::CryptoFactorEvaluated(Box::new(wrong_mode)),
            )
            .is_err()
        );
    }

    #[test]
    fn validate_chunk_rejects_forged_param_overrides_and_hex_hash_high_and_low_score() {
        use qsuite_eval::{EvalConfig, EvalSummaryConfig, FactorEvalReport, NeutralizeMode};
        use qsuite_worker_proto::{CandidateEvaluation, QualityVerdict};

        let day: qsuite_core::TradeDate = "2024-01-02".parse().unwrap();
        let end: qsuite_core::TradeDate = "2024-12-30".parse().unwrap();
        let expr_toml = "[steps]\noutput = 'close'";
        let checked =
            qsuite_factor::compile_expr(qsuite_core::MarketDomain::CnA, expr_toml).unwrap();
        let mut eval_cfg = EvalConfig::new(day);
        eval_cfg.end = Some(end);
        let manifest_id = "manifest-shard-1";

        let make_report = |high_score: bool,
                           params_map: &std::collections::BTreeMap<String, serde_json::Value>,
                           hash_override: Option<String>| {
            let summary = EvalSummaryConfig {
                start_date: day,
                end_date: end,
                data_latest_date: end,
                trading_days: 240,
                warmup_days: 0,
                universe: eval_cfg.universe.to_string(),
                benchmark: eval_cfg.resolved_benchmark().to_string(),
                min_list_days: eval_cfg.min_list_days,
                neutralize: NeutralizeMode::default_for(&eval_cfg.universe),
                exec_price: eval_cfg.exec_price,
                fee_bps: eval_cfg.fee_bps,
                truncation: eval_cfg.truncation,
                decay: eval_cfg.decay,
                booksize: eval_cfg.booksize,
                ic_horizon: eval_cfg.ic_horizon,
                quantiles: eval_cfg.quantiles,
            };
            let eval_config_hash = hash_override.unwrap_or_else(|| {
                qsuite_eval::cross_sectional_eval_config_hash(
                    &summary,
                    params_map,
                    manifest_id,
                    None,
                )
                .unwrap()
            });
            let (ir, fitness) = if high_score { (3.5, 5.0) } else { (-1.0, -2.0) };
            let mut rep: FactorEvalReport = serde_json::from_value(serde_json::json!({
                "expr_hash": checked.expr_hash,
                "eval_config_hash": eval_config_hash,
                "param_overrides_json": serde_json::to_string(params_map).unwrap(),
                "config": summary,
                "ic": {"periods": 200, "mean": 0.05, "std": 0.02, "ir": ir, "ann_ir": ir, "t_stat": 4.0, "win_rate": 0.6},
                "rank_ic": {"periods": 200, "mean": 0.05, "std": 0.02, "ir": ir, "ann_ir": ir, "t_stat": 4.0, "win_rate": 0.6},
                "portfolio": {
                    "total_excess_return": 0.2, "ann_excess_return": 0.2, "ann_raw_return": 0.2,
                    "ann_excess_vol": 0.05, "ir": ir, "max_drawdown": 0.03, "max_dd_days": 5,
                    "calmar": 4.0, "win_days_ratio": 0.6, "fitness": fitness,
                    "avg_long_count": 50.0, "avg_pool_count": 300.0,
                    "one_sided_turnover": 0.1, "two_sided_turnover": 0.2, "margin_bps": 10.0,
                    "excess_pnl": 1000.0, "rank_autocorr_1d": 0.9
                },
                "constraints": {
                    "limit_up_blocked_count": 0,
                    "limit_down_blocked_count": 0,
                    "suspended_blocked_count": 0,
                    "blocked_buy_amt": 0.0,
                    "intended_buy_amt": 0.0,
                    "limit_up_blocked_ratio": 0.0
                },
                "yearly_breakdown": [],
                "quantiles": null,
                "daily": [],
                "ic_series": []
            }))
            .unwrap();
            rep.expr_hash = checked.expr_hash.clone();
            rep
        };

        let empty_params = std::collections::BTreeMap::new();
        let forged_params =
            std::collections::BTreeMap::from([("win".into(), serde_json::Value::from(2_i64))]);

        let single_req = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
            spec_toml: expr_toml.into(),
            params: Default::default(),
            eval_config: eval_cfg.clone(),
            include_series: false,
        }));
        let cand_req = ComputeRequest::EvalCandidates(EvalCandidatesBatch {
            eval: eval_cfg.clone(),
            fp: Default::default(),
            quality_gate: Default::default(),
            warmup_days: 0,
            probe: false,
            extra_fields: vec![],
            items: vec![EvalCandidateItem {
                key_id: 0,
                candidate_index: 0,
                expr_toml: expr_toml.into(),
                unflipped_toml: None,
            }],
        });

        let make_cand_resp = |high_score: bool, report: FactorEvalReport| {
            let mut blobs = Vec::new();
            let fingerprint =
                high_score.then(|| WireFingerprint::attach(valid_fp(), &mut blobs).unwrap());
            ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                meta: valid_meta(),
                perf: Default::default(),
                memory: Default::default(),
                batch: Default::default(),
                items: vec![EvalCandidateResult {
                    key_id: 0,
                    expr_toml: expr_toml.into(),
                    unflipped_toml: None,
                    raw_rank_ic_mean: Some(0.05),
                    evaluation: Ok(Some(CandidateEvaluation {
                        report,
                        health: qsuite_factor_types::eval::SignalHealthSummary {
                            valid_days: 240,
                            coverage_ratio: 1.0,
                            max_tie_ratio: 0.0,
                            rank_autocorr_1d: Some(0.9),
                            max_pos_rank_ic: 0.05,
                            max_pos_rank_ic_t_stat: 4.0,
                            max_abs_rank_ic: 0.05,
                            max_abs_rank_ic_t_stat: 4.0,
                        },
                        verdict: QualityVerdict {
                            passed: high_score,
                            failures: Vec::new(),
                            coverage_ratio: 1.0,
                            positive_period_ratio: 0.6,
                            positive_month_ratio: None,
                            max_single_month_pnl_share: None,
                            max_single_period_share: 0.1,
                        },
                        universe_avg: 300.0,
                        fingerprint,
                    })),
                }],
                blobs,
            })
        };

        for high_score in [true, false] {
            let valid_rep = make_report(high_score, &empty_params, None);
            // Normal control succeeds with matching manifest_id and empty param_overrides.
            validate_pair(
                None,
                Some(manifest_id),
                &single_req,
                0..1,
                &ComputeResponse::SingleFactorEvaluated(Box::new(EvalSingleFactorOutput {
                    report: valid_rep.clone(),
                })),
            )
            .unwrap();
            validate_pair(
                None,
                Some(manifest_id),
                &cand_req,
                0..1,
                &make_cand_resp(high_score, valid_rep.clone()),
            )
            .unwrap();

            // Missing manifest_id fails closed on both shard paths.
            assert!(
                validate_pair(
                    None,
                    None,
                    &single_req,
                    0..1,
                    &ComputeResponse::SingleFactorEvaluated(Box::new(EvalSingleFactorOutput {
                        report: valid_rep.clone(),
                    })),
                )
                .is_err()
            );
            assert!(
                validate_pair(
                    None,
                    None,
                    &cand_req,
                    0..1,
                    &make_cand_resp(high_score, valid_rep),
                )
                .is_err()
            );

            // Tampered 64x 'f' hash fails on both shard paths (high & low score).
            let fff_rep = make_report(high_score, &empty_params, Some("f".repeat(64)));
            assert!(
                validate_pair(
                    None,
                    Some(manifest_id),
                    &single_req,
                    0..1,
                    &ComputeResponse::SingleFactorEvaluated(Box::new(EvalSingleFactorOutput {
                        report: fff_rep.clone(),
                    })),
                )
                .is_err()
            );
            assert!(
                validate_pair(
                    None,
                    Some(manifest_id),
                    &cand_req,
                    0..1,
                    &make_cand_resp(high_score, fff_rep),
                )
                .is_err()
            );

            // Self-reported param_overrides_json={"win":2} WITH matching re-computed hash MUST be rejected
            // on both EvalSingleFactor and EvalCandidates (high & low score)!
            let forged_rep = make_report(high_score, &forged_params, None);
            assert!(
                validate_pair(
                    None,
                    Some(manifest_id),
                    &single_req,
                    0..1,
                    &ComputeResponse::SingleFactorEvaluated(Box::new(EvalSingleFactorOutput {
                        report: forged_rep.clone(),
                    })),
                )
                .is_err(),
                "EvalSingleFactor must reject self-reported param_overrides_json (high={high_score})"
            );
            assert!(
                validate_pair(
                    None,
                    Some(manifest_id),
                    &cand_req,
                    0..1,
                    &make_cand_resp(high_score, forged_rep),
                )
                .is_err(),
                "EvalCandidates must reject self-reported param_overrides_json (high={high_score})"
            );
        }
    }
}
