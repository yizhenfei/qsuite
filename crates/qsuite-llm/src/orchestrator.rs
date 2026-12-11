use crate::*;
use qsuite_eval::{
    EvalConfig, EvalContext, FactorEvalReport, FactorFingerprint, FingerprintConfig,
    NeutralizedPanel, coarse_screen, exact_rank_corr,
};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_store::*;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::collections::{HashMap, hash_map::Entry};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RoundTiming {
    pub total_ms: u64,
    pub llm_ms: u64,
    pub repair_ms: u64,
    pub ctx_ms: u64,
    pub eval_ms: u64,
    pub dedup_ms: u64,
    pub repairs: usize,
}

impl RoundTiming {
    pub fn add_assign(&mut self, other: RoundTiming) {
        self.total_ms = self.total_ms.saturating_add(other.total_ms);
        self.llm_ms = self.llm_ms.saturating_add(other.llm_ms);
        self.repair_ms = self.repair_ms.saturating_add(other.repair_ms);
        self.ctx_ms = self.ctx_ms.saturating_add(other.ctx_ms);
        self.eval_ms = self.eval_ms.saturating_add(other.eval_ms);
        self.dedup_ms = self.dedup_ms.saturating_add(other.dedup_ms);
        self.repairs = self.repairs.saturating_add(other.repairs);
    }
}

fn elapsed_ms(t: Instant) -> u64 {
    t.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn timed<T>(ms: &mut u64, work: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = work();
    *ms = ms.saturating_add(elapsed_ms(start));
    result
}

#[derive(Debug, Default)]
pub struct RoundSummary {
    pub round_no: usize,
    pub generated: usize,
    pub accepted: usize,
    pub gate1_failed: usize,
    pub gate2_dup: usize,
    pub hash_dup: usize,
    pub rejected_syntax: usize,
    pub usage: TokenUsage,
    pub timing: RoundTiming,
}

#[derive(Debug)]
pub struct MineRunSummary {
    pub run_id: i64,
    pub status: MiningRunStatus,
    pub rounds_completed: usize,
    pub total_generated: usize,
    pub total_accepted: usize,
    pub usage: TokenUsage,
    pub timing: RoundTiming,
    pub stop_reason: String,
}

pub struct MineOrchestrator<'a> {
    data_store: &'a DataStore,
    factor_store: &'a FactorStore,
    config: MineConfig,
    raw_config_toml: String,
    stop_flag: Arc<AtomicBool>,
}

struct MiningSession<'a> {
    provider: &'a dyn LlmProvider,
    eval: EvalConfig,
    fp: FingerprintConfig,
    context: Option<(usize, EvalContext)>,
    fingerprints: Vec<(i64, FactorFingerprint)>,
    panels: HashMap<i64, NeutralizedPanel>,
    accepted: Vec<FactorRecord>,
}

enum Precheck {
    Rejected(RejectedCandidate),
    Ready(Box<PendingCandidate>),
}

type FeedbackItem = (SanitizedAttemptFeedback, Option<i64>);
type AttemptOutcome = (MiningOutcome, FeedbackItem);
type RejectedCandidate = (
    (MiningOutcome, SanitizedAttemptFeedback),
    Option<i64>,
    Option<String>,
    usize,
    Value,
);
type QualityEvaluation = (
    FactorEvalReport,
    Gate1Verdict,
    Option<(NeutralizedPanel, FactorFingerprint)>,
);

struct PendingCandidate {
    factor: CheckedCandidate,
    flipped_hash: Option<String>,
    evaluation: Option<Result<QualityEvaluation, LlmError>>,
}

struct FeedbackRound {
    round: usize,
    items: Vec<FeedbackItem>,
}

impl FeedbackRound {
    fn new(round: usize) -> Self {
        Self {
            round,
            items: Vec::new(),
        }
    }

    fn for_library(&self, library: &AnonymizedLibrary) -> SanitizedFeedback {
        let items = self
            .items
            .iter()
            .map(|(item, factor_id)| {
                let mut item = item.clone();
                let alias = factor_id
                    .and_then(|id| library.alias_for_id(id))
                    .map(str::to_owned);
                match &mut item.outcome {
                    SanitizedOutcome::Accepted { alias: accepted } => {
                        *accepted = alias.unwrap_or_default();
                    }
                    SanitizedOutcome::CorrelatedDuplicate { conflict_alias, .. } => {
                        *conflict_alias = alias;
                    }
                    _ => {}
                }
                item
            })
            .collect();
        SanitizedFeedback {
            round: self.round,
            items,
        }
    }
}

fn feedback_factor_id(
    outcome: MiningOutcome,
    factor_id: Option<i64>,
    detail: &Value,
) -> Option<i64> {
    match outcome {
        MiningOutcome::Accepted => factor_id,
        MiningOutcome::Gate2Dup => detail["conflict_id"].as_i64(),
        _ => None,
    }
}

fn pin_conflict(pinned: &mut Vec<i64>, id: i64) {
    pinned.retain(|&existing| existing != id);
    pinned.insert(0, id);
}

fn load_feedback(round: &mut FeedbackRound, attempt: &MiningAttemptRecord, pinned: &mut Vec<i64>) {
    if let Ok(mut data) = serde_json::from_str::<Value>(&attempt.diagnostic_json) {
        let factor_id = feedback_factor_id(attempt.outcome, attempt.factor_id, &data["detail"]);
        if attempt.outcome == MiningOutcome::Gate2Dup
            && let Some(id) = factor_id
        {
            pin_conflict(pinned, id);
        }
        if let Some(feedback) = data.get_mut("feedback")
            && let Ok(item) = serde_json::from_value(feedback.take())
        {
            round.items.push((item, factor_id));
        }
    }
}

#[rustfmt::skip]
impl<'a> MineOrchestrator<'a> {
    pub fn new(
        data_store: &'a DataStore, factor_store: &'a FactorStore, config: MineConfig,
        raw_config_toml: String, stop_flag: Arc<AtomicBool>,
    ) -> Self {
        Self { data_store, factor_store, config, raw_config_toml, stop_flag }
    }

    fn audit_config_toml(&self) -> String {
        let Ok(mut raw) = self.raw_config_toml.parse::<toml::Table>() else {
            return self.raw_config_toml.clone();
        };
        if raw.get_mut("llm").and_then(toml::Value::as_table_mut)
            .and_then(|llm| llm.remove("api_key")).is_some()
        {
            return toml::to_string(&raw).expect("serializable TOML table");
        }
        self.raw_config_toml.clone()
    }

    fn accepted(&self) -> Result<Vec<FactorRecord>, LlmError> {
        let query = ListFactorsQuery { status: Some(FactorStatus::Accepted), limit: usize::MAX, ..Default::default() };
        Ok(self.factor_store.list_factors(&query)?.into_iter().map(|item| item.factor).collect())
    }
    fn avoid_list(&self) -> Result<Vec<SanitizedAvoidEntry>, LlmError> {
        Ok(self.factor_store.list_frequent_rejected_factors(self.config.llm.rejected_avoid_limit)?
            .into_iter().map(|entry| SanitizedAvoidEntry {
                expr_preview: entry.expr_toml, reason: entry.reason, repeat_count: entry.dup_count,
            }).collect())
    }

    pub fn build_dry_run_prompt(&self) -> Result<PromptBundle, LlmError> {
        let llm = &self.config.llm;
        let library = AnonymizedLibrary::build_sampled(&self.accepted()?, llm.library_sample_limit, &[], Some(0));
        let avoid_list = self.avoid_list()?;
        let exploration_hint = build_exploration_hint(llm, 0);
        Ok(PromptBundle {
            system: build_system_prompt(llm, &self.config.gate0_complexity),
            user: build_user_prompt_with_context(llm.batch_size, &library, &[], &avoid_list, exploration_hint.as_deref()),
        })
    }

    pub fn run(
        &self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
        on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        self.run_with_hooks(provider, resume_run_id, None, on_round)
    }

    pub fn run_with_hooks(
        &self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
        on_start: Option<&mut dyn FnMut(i64)>,
        mut on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        self.config.validate()?;
        let store = self.factor_store;
        let config_hash = self.config.config_hash();
        let mut run = match resume_run_id {
            Some(id) => store.get_mining_run(id)?,
            None => store.create_mining_run(CreateMiningRunInput {
                model: &self.config.llm.model, endpoint: &self.config.llm.endpoint,
                config_hash: &config_hash, config_toml: &self.audit_config_toml(),
            })?,
        };
        if run.config_hash != config_hash { return Err(LlmError::Config("resume config hash mismatch".into())); }
        if let Some(callback) = on_start { callback(run.id); }
        run.status = MiningRunStatus::Running;
        let mut usage = TokenUsage {
            prompt_tokens: run.prompt_tokens,
            cached_tokens: 0,
            prompt_cache_miss_tokens: None,
            completion_tokens: run.completion_tokens,
        };
        let mut run_timing = RoundTiming::default();
        let result: Result<&str, LlmError> = (|| {
            save_run(store, &run, usage)?;
            let gate2 = &self.config.gate2_dedup;
            let mut session = MiningSession {
                provider, eval: self.config.eval.to_eval_config()?,
                fp: FingerprintConfig {
                    sample_days: gate2.sample_days, coarse_margin: gate2.coarse_margin,
                    low_coverage_fallback: gate2.low_coverage_fallback,
                },
                context: None, fingerprints: Vec::new(), accepted: self.accepted()?,
                panels: HashMap::new(),
            };
            let llm = &self.config.llm;
            let wave_seed = (run.id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA076_1D64_78BD_642F;
            let avoid_list = self.avoid_list()?;
            let exploration_hint = build_exploration_hint(llm, run.id as u64);
            let window = llm.feedback_window_rounds;
            let pin_limit = (llm.library_sample_limit / 4).max(1);
            let mut feedback: Vec<FeedbackRound> = Vec::new();
            let mut pinned_conflict_ids = Vec::new();
            let (mut last_accept, mut offset) = (0, 0);
            if resume_run_id.is_some() {
                let first_round = run.rounds_completed.saturating_sub(window) + 1;
                feedback.extend((first_round..=run.rounds_completed).map(FeedbackRound::new));
                for attempt in store.list_mining_attempts(run.id)? {
                    if attempt.outcome == MiningOutcome::Accepted { last_accept = attempt.round_no; }
                    if attempt.round_no > run.rounds_completed { offset = offset.max(attempt.candidate_index + 1); }
                    if let Some(round) = feedback.iter_mut().find(|r| r.round == attempt.round_no) {
                        load_feedback(round, &attempt, &mut pinned_conflict_ids);
                    }
                }
            } else if window > 0 {
                let mut last_round = None;
                for attempt in store.list_recent_mining_attempts(window)? {
                    let key = (attempt.run_id, attempt.round_no);
                    if last_round != Some(key) {
                        feedback.push(FeedbackRound::new(attempt.round_no));
                        last_round = Some(key);
                    }
                    let round = feedback.last_mut().expect("recorded feedback round");
                    load_feedback(round, &attempt, &mut pinned_conflict_ids);
                }
            }
            pinned_conflict_ids.truncate(pin_limit);
            let build_library = |accepted: &[FactorRecord], pinned_ids: &[i64]| {
                AnonymizedLibrary::build_sampled(accepted, llm.library_sample_limit, pinned_ids, Some(wave_seed))
            };
            let mut library = build_library(&session.accepted, &pinned_conflict_ids);
            let mut library_dirty = false;
            let budget = &self.config.budget;
            let system = build_system_prompt(llm, &self.config.gate0_complexity);
            loop {
                let reason = match () {
                    _ if self.stop_flag.load(Ordering::Relaxed) => "stop_requested",
                    _ if run.rounds_completed >= budget.max_rounds => "max_rounds",
                    _ if run.total_accepted >= budget.max_accepted => "max_accepted",
                    _ if usage.total() >= budget.max_total_tokens => "max_total_tokens",
                    _ if run.rounds_completed.saturating_sub(last_accept) >= budget.patience_rounds => "patience_rounds",
                    _ => "",
                };
                if !reason.is_empty() { return Ok(reason); }
                let round_start = Instant::now();
                let mut round = RoundSummary { round_no: run.rounds_completed + 1, ..Default::default() };
                if library_dirty {
                    library = build_library(&session.accepted, &pinned_conflict_ids);
                    library_dirty = false;
                }
                let prompt_feedback: Vec<_> = feedback.iter().map(|round| round.for_library(&library)).collect();
                let user = build_user_prompt_with_context(
                    llm.batch_size, &library, &prompt_feedback, &avoid_list, exploration_hint.as_deref(),
                );
                let response = timed(&mut round.timing.llm_ms, || provider.complete(&system, &user))?;
                usage.add_assign(response.usage);
                let candidates = parse_candidates_response(&response.content)?;
                (round.generated, round.usage) = (candidates.len(), response.usage);
                let mut items = Vec::with_capacity(round.generated);
                run.total_generated += round.generated;
                let mut staged = Vec::with_capacity(round.generated);
                for (index, candidate) in candidates.iter().enumerate() {
                    if self.stop_flag.load(Ordering::Relaxed) { break; }
                    let stage = self.precheck(session.provider, &system, &candidate.expr_toml, (&mut usage, &mut round));
                    let failed = stage.is_err();
                    staged.push((index, candidate, stage));
                    if failed { break; }
                }
                let survivors: Vec<_> = staged.iter_mut().filter_map(|(index, candidate, stage)| match stage {
                    Ok(Precheck::Ready(pending)) => Some((*index, *candidate, pending.as_mut())),
                    _ => None,
                }).collect();
                let warmup = survivors.iter().map(|(_, _, pending)| pending.factor.checked.warmup_days).max();
                let mut context_error = warmup.and_then(|days| timed(&mut round.timing.ctx_ms, || session.prepare(self.data_store, store, days)).err());
                if warmup.is_some() && context_error.is_none() {
                    let ctx = &session.context.as_ref().expect("loaded context").1;
                    let (eval, fp, gate1) = (&session.eval, &session.fp, &self.config.gate1_quality);
                    timed(&mut round.timing.eval_ms, || std::thread::scope(|scope| {
                        let universe_avg = ctx.avg_universe_size();
                        for (_, _, pending) in survivors {
                            scope.spawn(move || pending.evaluation = Some(Self::evaluate_candidate(pending, ctx, eval, fp, gate1, universe_avg)));
                        }
                    }));
                }
                for (index, candidate, stage) in staged {
                    if run.total_accepted >= budget.max_accepted || self.stop_flag.load(Ordering::Relaxed) { break; }
                    let (outcome, item) = self.process(&mut session, &library, candidate,
                        (run.id, round.round_no, index + offset), (stage?, &mut context_error), &mut round.timing)?;
                    match outcome {
                        MiningOutcome::Accepted => {
                            round.accepted += 1;
                            run.total_accepted += 1;
                            last_accept = round.round_no;
                            library_dirty = true;
                        }
                        MiningOutcome::Gate1Failed => round.gate1_failed += 1,
                        MiningOutcome::Gate2Dup => {
                            round.gate2_dup += 1;
                            if let Some(id) = item.1 && library.alias_for_id(id).is_none() {
                                pin_conflict(&mut pinned_conflict_ids, id);
                                pinned_conflict_ids.truncate(pin_limit);
                                library_dirty = true;
                            }
                        }
                        MiningOutcome::HashDup => round.hash_dup += 1,
                        _ => round.rejected_syntax += 1,
                    }
                    items.push(item);
                }
                offset = 0;
                feedback.push(FeedbackRound { round: round.round_no, items });
                feedback.drain(..feedback.len().saturating_sub(window));
                run.rounds_completed = round.round_no;
                save_run(store, &run, usage)?;
                round.timing.total_ms = elapsed_ms(round_start);
                run_timing.add_assign(round.timing);
                if let Some(callback) = on_round.as_deref_mut() { callback(&round); }
            }
        })();
        run.status = match &result {
            Ok("stop_requested") => MiningRunStatus::Stopped,
            Ok(_) => MiningRunStatus::Completed,
            Err(_) => MiningRunStatus::Failed,
        };
        let saved = save_run(store, &run, usage);
        let stop_reason = result?.into();
        saved?;
        Ok(MineRunSummary {
            run_id: run.id, status: run.status, rounds_completed: run.rounds_completed,
            total_generated: run.total_generated, total_accepted: run.total_accepted, usage, stop_reason, timing: run_timing,
        })
    }

    fn auditor<'c>(
        &self, candidate: &'c GeneratedCandidate, position: (i64, usize, usize),
    ) -> impl Fn(MiningOutcome, Option<i64>, Option<&str>, usize, Value, SanitizedAttemptFeedback)
        -> Result<AttemptOutcome, LlmError> + use<'a, 'c> {
        let store = self.factor_store;
        let raw = candidate.expr_toml.as_str();
        move |outcome, factor_id, expr_hash: Option<&str>, repair_count, detail, feedback| {
            let feedback_id = feedback_factor_id(outcome, factor_id, &detail);
            store.record_mining_attempt(CreateMiningAttemptInput {
                run_id: position.0, round_no: position.1, candidate_index: position.2,
                factor_id, expr_hash, hypothesis: Some(&candidate.hypothesis),
                raw_expr_toml: raw, repair_count, outcome,
                diagnostic_json: &json!({"detail": detail, "feedback": feedback}).to_string(),
            })?;
            Ok((outcome, (feedback, feedback_id)))
        }
    }

    fn precheck(
        &self, provider: &dyn LlmProvider, system: &str, raw: &str,
        accounting: (&mut TokenUsage, &mut RoundSummary),
    ) -> Result<Precheck, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let audit = |outcome, id, hash: Option<&str>, repairs, detail, feedback| {
            Ok(Precheck::Rejected(((outcome, feedback), id, hash.map(str::to_owned), repairs, detail)))
        };
        let preview = |outcome| SanitizedAttemptFeedback { expr_preview: raw.into(), outcome };
        let (run_usage, round) = accounting;
        let timing = &mut round.timing;
        let mut add_usage = |tokens| { run_usage.add_assign(tokens); round.usage.add_assign(tokens); };
        let mut repair_ms = 0;
        let factor = match timed(&mut repair_ms, || check_with_auto_repair(provider, system, raw, self.config.llm.max_repairs)) {
            Ok(factor) => factor,
            Err(error) => {
                use CheckOrRepairFailure as Check;
                let (outcome, message, repairs, tokens) = match error {
                    Check::ParseError { message, repair_count, usage } => (ParseError, message, repair_count, usage),
                    Check::TypeError { message, repair_count, usage } => (TypeError, message, repair_count, usage),
                };
                if repairs > 0 { timing.repair_ms += repair_ms; timing.repairs += repairs; }
                add_usage(tokens);
                let feedback = preview(SanitizedOutcome::SyntaxOrTypeError { message: outcome.to_string() });
                return audit(outcome, None, None, repairs, json!(message), feedback);
            }
        };
        add_usage(factor.usage);
        let repairs = factor.repair_count;
        if repairs > 0 { timing.repair_ms += repair_ms; timing.repairs += repairs; }
        let duplicate = |id, hash: &str| audit(HashDup, Some(id), Some(hash), repairs, Value::Null,
            preview(SanitizedOutcome::DuplicateHash));
        if let Err(failures) = check_gate0(&factor.spec, &self.config.gate0_complexity) {
            let reasons: Vec<_> = failures.iter().map(|f| format!("{f:?}")).collect();
            return audit(ComplexityExceeded, None, Some(&factor.checked.expr_hash), repairs,
                json!(reasons), preview(SanitizedOutcome::ComplexityExceeded { reasons }));
        }
        let hash = &factor.checked.expr_hash;
        if let Some(existing) = store.find_factor_by_hash(hash)? { return duplicate(existing.id, hash); }
        Ok(Precheck::Ready(Box::new(PendingCandidate { factor, flipped_hash: None, evaluation: None })))
    }

    fn evaluate_candidate(
        pending: &mut PendingCandidate, ctx: &EvalContext, eval: &EvalConfig, fp: &FingerprintConfig,
        gate1: &Gate1Config, universe_avg: f64,
    ) -> Result<QualityEvaluation, LlmError> {
        let factor = &mut pending.factor;
        let mut report = ctx.evaluate(&factor.spec, eval)?;
        if should_flip_sign(&report, gate1) {
            factor.expr_toml = negate_factor_toml(&factor.expr_toml)?;
            factor.spec = FactorSpec::parse_toml(&factor.expr_toml)?;
            let hash = check_factor(&factor.spec)?.expr_hash;
            pending.flipped_hash = Some(hash);
            report = ctx.evaluate(&factor.spec, eval)?;
        }
        let verdict = evaluate_gate1(&report, universe_avg, gate1);
        let panel_and_fp = if verdict.passed {
            let panel = ctx.extract_neutralized_panel(&factor.spec, eval)?;
            let fingerprint = ctx.fingerprint_from_panel(&panel, eval, fp);
            Some((panel, fingerprint))
        } else { None };
        Ok((report, verdict, panel_and_fp))
    }

    fn process(
        &self, session: &mut MiningSession<'_>, library: &AnonymizedLibrary, candidate: &GeneratedCandidate,
        position: (i64, usize, usize), (stage, context_error): (Precheck, &mut Option<LlmError>), timing: &mut RoundTiming,
    ) -> Result<AttemptOutcome, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let raw = candidate.expr_toml.as_str();
        let audit = self.auditor(candidate, position);
        let preview = |outcome| SanitizedAttemptFeedback { expr_preview: raw.into(), outcome };
        let PendingCandidate { factor, flipped_hash, evaluation } = match stage {
            Precheck::Rejected(((outcome, feedback), id, hash, repairs, detail)) =>
                return audit(outcome, id, hash.as_deref(), repairs, detail, feedback),
            Precheck::Ready(pending) => *pending,
        };
        let repairs = factor.repair_count;
        let duplicate = |id, hash: &str| audit(HashDup, Some(id), Some(hash), repairs, Value::Null,
            preview(SanitizedOutcome::DuplicateHash));
        for hash in std::iter::once(factor.checked.expr_hash.as_str()).chain(flipped_hash.as_deref()) {
            if let Some(existing) = store.find_factor_by_hash(hash)? { return duplicate(existing.id, hash); }
        }
        if let Some(error) = context_error.take() { return Err(error); }
        let (report, verdict, panel_and_fp) = evaluation.expect("evaluated candidate")?;
        let ctx = &session.context.as_ref().expect("loaded context").1;
        let gate2 = &self.config.gate2_dedup;
        let mut conflict = None;
        let dedup_start = Instant::now();
        if let Some((panel, fp)) = &panel_and_fp {
            let cached: Vec<_> = session.fingerprints.iter().map(|(id, fp)| (*id, fp)).collect();
            for hit in coarse_screen(fp, &cached, gate2.max_abs_rank_corr, &session.fp)? {
                let old = session.accepted.iter().find(|r| r.id == hit.id).expect("cached accepted factor");
                let spec = FactorSpec::parse_toml(&old.expr_toml)?;
                let other = match session.panels.entry(hit.id) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry.insert(ctx.extract_neutralized_panel(&spec, &session.eval)?),
                };
                let corr = exact_rank_corr(hit.id, panel, other)?.abs_mean_rank_corr;
                if corr >= gate2.max_abs_rank_corr && conflict.as_ref().is_none_or(|(_, best, _)| corr > *best)
                { conflict = Some((hit.id, corr, spec)); }
            }
        }
        timing.dedup_ms += elapsed_ms(dedup_start);
        let replace = if let Some((_, _, spec)) = conflict.as_ref().filter(|_| gate2.allow_replace) {
            let old = timed(&mut timing.eval_ms, || ctx.evaluate(spec, &session.eval))?.portfolio;
            should_replace_existing(&report, old.fitness, old.two_sided_turnover, gate2)
        } else { false };
        let parents: Vec<_> = candidate.parent_refs.iter().filter_map(|alias| library.resolve_alias(alias))
            .map(|id| id.to_string()).collect();
        let created = match store.create_factor(CreateFactorInput {
            expr_toml: &factor.expr_toml, name: None, description: None, parents: &parents, source: FactorSource::Llm,
        }) {
            Ok(record) => record,
            Err(FactorStoreError::DuplicateExprHash { existing_id, expr_hash }) => return duplicate(existing_id, &expr_hash),
            Err(error) => return Err(error.into()),
        };
        let id = created.id;
        store.save_factor_eval(&id.to_string(), &report)?;
        let (outcome, detail, feedback) = if let Some((panel, fp)) = panel_and_fp.filter(|_| conflict.is_none() || replace) {
            timed(&mut timing.dedup_ms, || store.upsert_fingerprint(id, &fp))?;
            let accepted = set_status(store, id, FactorStatus::Accepted, None)?;
            if let Some((old, _, _)) = &conflict {
                set_status(store, *old, FactorStatus::Rejected, Some(&format!("replaced by #{id}")))?;
                session.accepted.retain(|r| r.id != *old);
                session.fingerprints.retain(|(other, _)| other != old);
                session.panels.remove(old);
            }
            session.accepted.push(accepted);
            session.fingerprints.push((id, fp));
            session.panels.insert(id, panel);
            let detail = json!({"replaced": conflict.map(|(old, _, _)| old)});
            (Accepted, detail, preview(SanitizedOutcome::Accepted { alias: String::new() }))
        } else if let Some((old, corr, _)) = conflict {
            set_status(store, id, FactorStatus::Rejected, Some(&format!("dup of #{old} (corr={corr:.3})")))?;
            let feedback = SanitizedAttemptFeedback::from_gate2_dup(raw.into(), library.alias_for_id(old).map(str::to_owned), corr);
            (Gate2Dup, json!({"conflict_id": old, "corr": corr}), feedback)
        } else {
            set_status(store, id, FactorStatus::Rejected, None)?;
            let detail = json!({"failures": verdict.failures, "coverage_ratio": verdict.coverage_ratio});
            (Gate1Failed, detail, SanitizedAttemptFeedback::from_gate1(raw.into(), &verdict))
        };
        audit(outcome, Some(id), Some(&created.expr_hash), repairs, detail, feedback)
    }
}

#[rustfmt::skip]
impl MiningSession<'_> {
    fn prepare(&mut self, data: &DataStore, store: &FactorStore, warmup: usize) -> Result<(), LlmError> {
        if self.context.as_ref().is_some_and(|(loaded, _)| warmup <= *loaded) { return Ok(()); }
        let mut max_warmup = warmup;
        let mut specs = Vec::with_capacity(self.accepted.len());
        for record in &self.accepted {
            let spec = FactorSpec::parse_toml(&record.expr_toml)?;
            max_warmup = max_warmup.max(check_factor(&spec)?.warmup_days);
            specs.push((record.id, spec));
        }
        let ctx = EvalContext::load(data, &self.eval, max_warmup)?;
        let hash = ctx.fingerprint_config_hash(&self.eval, &self.fp);
        let mut cached: std::collections::BTreeMap<_, _> = store.list_accepted_fingerprints(&hash)?.into_iter().collect();
        self.fingerprints.clear();
        for (id, spec) in specs {
            let compatible = |fp: &FactorFingerprint| self.fingerprints.first().is_some_and(|(_, first)|
                (first.security_count, first.sample_days) == (fp.security_count, fp.sample_days));
            let fp = if let Some(fp) = cached.remove(&id).filter(compatible) {
                fp
            } else {
                let fp = ctx.extract_fingerprint(&spec, &self.eval, &self.fp)?;
                store.upsert_fingerprint(id, &fp)?;
                fp
            };
            self.fingerprints.push((id, fp));
        }
        self.context = Some((max_warmup, ctx));
        self.panels.clear();
        Ok(())
    }
}

#[rustfmt::skip]
fn save_run(store: &FactorStore, run: &MiningRunRecord, usage: TokenUsage) -> Result<(), LlmError> {
    store.update_mining_run(UpdateMiningRunInput {
        run_id: run.id, status: run.status, rounds_completed: run.rounds_completed,
        total_generated: run.total_generated, total_accepted: run.total_accepted,
        prompt_tokens: usage.prompt_tokens, completion_tokens: usage.completion_tokens,
    }).map(|_| ()).map_err(Into::into)
}

#[rustfmt::skip]
fn set_status(store: &FactorStore, id: i64, new_status: FactorStatus, status_note: Option<&str>) -> Result<FactorRecord, LlmError> {
    store.update_factor_status(UpdateStatusInput {
        target: &id.to_string(), new_status, status_note, name: None, description: None,
    }).map_err(Into::into)
}
