use crate::*;
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    EvalConfig, EvalContext, FactorEvalReport, FactorFingerprint, FingerprintConfig,
    NeutralizedPanel, coarse_screen, exact_rank_corr,
};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, check_factor};
use qsuite_factor_store::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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

fn evaluate_batch<T: Send, U: Send>(
    jobs: Vec<T>,
    max_concurrency: usize,
    evaluate: impl Fn(T) -> U + Sync,
) -> Vec<U> {
    if jobs.is_empty() {
        return Vec::new();
    }
    let workers = max_concurrency.min(jobs.len()).max(1);
    let next = AtomicUsize::new(0);
    let jobs: Vec<_> = jobs.into_iter().map(|job| Mutex::new(Some(job))).collect();
    let mut results = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| {
                    let mut results = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(job) = jobs.get(index) else {
                            break;
                        };
                        let job = job.lock().expect("job slot").take().expect("unclaimed job");
                        results.push((index, evaluate(job)));
                    }
                    results
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("evaluation worker"))
            .collect::<Vec<_>>()
    });
    results.sort_unstable_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}

fn prepare_batch<'a, 'b>(
    engine: &'a mut DataEngine,
    warmup: usize,
    config: &EvalConfig,
    specs: impl IntoIterator<Item = &'b FactorSpec>,
) -> Result<EvalContext<'a>, LlmError> {
    let mut fields = FieldSet::new();
    for spec in specs {
        fields = fields.union(&FieldSet::from_factor(
            &spec.with_param_overrides(&config.param_overrides)?,
        )?);
    }
    Ok(EvalContext::prepare(engine, config, warmup, fields)?)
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
    engine: DataEngine,
    factor_store: &'a FactorStore,
    config: MineConfig,
    raw_config_toml: String,
    stop_flag: Arc<AtomicBool>,
    max_eval_concurrency: usize,
}

struct MiningSession {
    max_eval_concurrency: usize,
    eval: EvalConfig,
    fp: FingerprintConfig,
    context: Option<(usize, String)>,
    fingerprints: Vec<(i64, FactorFingerprint)>,
    panels: HashMap<i64, NeutralizedPanel>,
    accepted: Vec<FactorRecord>,
}

enum Precheck {
    Rejected(RejectedCandidate),
    Ready(Box<PendingCandidate>),
}

type AttemptOutcome = (MiningOutcome, RoundFeedbackItem);

struct RejectedCandidate {
    outcome: MiningOutcome,
    factor_id: Option<i64>,
    expr_hash: Option<String>,
    detail: Value,
    feedback: SanitizedOutcome,
}

impl RejectedCandidate {
    fn duplicate(existing: FactorRecord, hash: &str) -> Self {
        Self {
            outcome: MiningOutcome::HashDup,
            factor_id: Some(existing.id),
            expr_hash: Some(hash.into()),
            detail: Value::Null,
            feedback: SanitizedOutcome::ExactDuplicate {
                previous_status: existing.status.to_string(),
            },
        }
    }

    fn invalid(outcome: MiningOutcome, error: qsuite_factor::FactorError) -> Self {
        let error = error.to_string();
        Self {
            outcome,
            factor_id: None,
            expr_hash: None,
            detail: json!(error),
            feedback: SanitizedOutcome::SyntaxOrTypeError { error },
        }
    }
}

type QualityEvaluation = (
    FactorEvalReport,
    Gate1Verdict,
    Option<(NeutralizedPanel, FactorFingerprint)>,
);

struct PendingCandidate {
    spec: FactorSpec,
    checked: CheckedFactor,
    expr_toml: String,
    flipped_hash: Option<String>,
    evaluation: Option<Result<QualityEvaluation, LlmError>>,
}

#[derive(Default)]
struct RecordedRound {
    candidates: Vec<GeneratedCandidate>,
    feedback: Vec<RoundFeedbackItem>,
    assistant_response: Option<String>,
}

impl RecordedRound {
    fn assistant_content(&self) -> String {
        self.assistant_response
            .clone()
            .unwrap_or_else(|| json!({"candidates": self.candidates}).to_string())
    }
}

#[derive(Default, serde::Serialize)]
struct ConversationSnapshot<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    opening_prompt: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assistant_response: Option<&'a str>,
}

fn legacy_feedback(
    store: &FactorStore,
    attempt: &MiningAttemptRecord,
    diagnostic: &Value,
) -> Result<SanitizedOutcome, LlmError> {
    let detail = &diagnostic["detail"];
    let feedback = &diagnostic["feedback"]["outcome"]["details"];
    let outcome = match attempt.outcome {
        MiningOutcome::Accepted => SanitizedOutcome::Accepted,
        MiningOutcome::ParseError | MiningOutcome::TypeError => {
            SanitizedOutcome::SyntaxOrTypeError {
                error: detail
                    .as_str()
                    .map_or_else(|| attempt.outcome.to_string(), str::to_owned),
            }
        }
        MiningOutcome::ComplexityExceeded => SanitizedOutcome::TooComplex {
            reasons: serde_json::from_value(detail.clone()).unwrap_or_default(),
        },
        MiningOutcome::HashDup => SanitizedOutcome::ExactDuplicate {
            previous_status: match attempt.factor_id {
                Some(id) => store.get_factor(&id.to_string())?.status.to_string(),
                None => "unknown".into(),
            },
        },
        MiningOutcome::Gate2Dup => SanitizedOutcome::from_gate2_dup(
            match detail["conflict_id"].as_i64() {
                Some(id) => store.get_factor(&id.to_string())?.expr_toml,
                None => String::new(),
            },
            detail["corr"].as_f64().unwrap_or_default(),
        ),
        MiningOutcome::Gate1Failed => {
            serde_json::from_value(json!({"kind": "quality_failed", "details": {
                "coverage": feedback["coverage_bucket"].as_str().unwrap_or("low"),
                "stability": feedback["stability_bucket"].as_str().unwrap_or("low"),
                "failed_checks": detail["failures"].as_array().cloned().unwrap_or_default(),
            }}))
            .map_err(|error| LlmError::Parse(error.to_string()))?
        }
    };
    Ok(outcome)
}

#[rustfmt::skip]
impl<'a> MineOrchestrator<'a> {
    pub fn new(
        engine: DataEngine, factor_store: &'a FactorStore, config: MineConfig,
        raw_config_toml: String, stop_flag: Arc<AtomicBool>,
    ) -> Self {
        let max_eval_concurrency = std::thread::available_parallelism()
            .map(usize::from).unwrap_or(4).min(4);
        Self { engine, factor_store, config, raw_config_toml, stop_flag, max_eval_concurrency }
    }

    pub fn with_max_eval_concurrency(mut self, n: usize) -> Self {
        self.max_eval_concurrency = n.max(1);
        self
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

    fn opening_prompt(&self, accepted: &[FactorRecord]) -> Result<String, LlmError> {
        let llm = &self.config.llm;
        let coverage = LibraryCoverageStats::build(accepted, llm.exclude_market_specific_fields);
        Ok(build_opening_user_prompt(llm.batch_size, llm.extra_prompt.as_deref(), &coverage, &self.avoid_list()?))
    }

    pub fn build_dry_run_prompt(&self) -> Result<(String, String), LlmError> {
        Ok((
            build_system_prompt(&self.config.llm, &self.config.gate0_complexity),
            self.opening_prompt(&self.accepted()?)?,
        ))
    }

    pub fn run(
        &mut self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
        on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        self.run_with_hooks(provider, resume_run_id, None, on_round)
    }

    pub fn run_with_hooks(
        &mut self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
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
                max_eval_concurrency: self.max_eval_concurrency,
                eval: self.config.eval.to_eval_config()?,
                fp: FingerprintConfig {
                    sample_days: gate2.sample_days, coarse_margin: gate2.coarse_margin,
                    low_coverage_fallback: gate2.low_coverage_fallback,
                },
                context: None, fingerprints: Vec::new(), accepted: self.accepted()?,
                panels: HashMap::new(),
            };
            let llm = &self.config.llm;
            let mut rounds: BTreeMap<_, RecordedRound> = BTreeMap::new();
            let mut persisted_opening = None;
            if resume_run_id.is_some() {
                for attempt in store.list_mining_attempts(run.id)? {
                    let diagnostic: Value = serde_json::from_str(&attempt.diagnostic_json).unwrap_or_default();
                    if let Some(opening) = diagnostic["conversation"]["opening_prompt"].as_str() {
                        persisted_opening.get_or_insert_with(|| opening.to_owned());
                    }
                    let round = rounds.entry(attempt.round_no).or_default();
                    if let Some(response) = diagnostic["conversation"]["assistant_response"].as_str() {
                        round.assistant_response = Some(response.to_owned());
                    }
                    let feedback = match serde_json::from_value::<RoundFeedbackItem>(diagnostic["feedback"].clone()) {
                        Ok(item) => item,
                        Err(_) => RoundFeedbackItem {
                            candidate_index: attempt.candidate_index,
                            outcome: legacy_feedback(store, &attempt, &diagnostic)?,
                        },
                    };
                    round.feedback.push(feedback);
                    round.candidates.push(GeneratedCandidate {
                        name: diagnostic["candidate_name"].as_str().map(str::to_owned),
                        hypothesis: attempt.hypothesis.unwrap_or_default(),
                        expr_toml: attempt.raw_expr_toml,
                        parent_refs: Vec::new(),
                    });
                }
            }
            let mut save_opening = persisted_opening.is_none();
            let opening = match persisted_opening {
                Some(opening) => opening,
                None => self.opening_prompt(&session.accepted)?,
            };
            let batch_size = llm.batch_size;
            let system = build_system_prompt(llm, &self.config.gate0_complexity);
            let record_prompt = |round_no, seq, role, content: &str| {
                store.record_mining_message(CreateMiningMessageInput {
                    run_id: run.id, round_no, seq, role, content,
                    reasoning_content: None, parse_error: None, prompt_tokens: None,
                    cached_tokens: None, completion_tokens: None, llm_ms: None,
                })
            };
            let mut next_seq = if resume_run_id.is_some() {
                store.list_mining_messages(run.id)?.last().map_or(1, |message| message.seq + 1)
            } else {
                record_prompt(0, 1, MiningMessageRole::System, &system)?;
                record_prompt(0, 2, MiningMessageRole::User, &opening)?;
                3
            };
            let mut messages = vec![ChatMessage::system(system), ChatMessage::user(opening)];
            for round_no in 1..=run.rounds_completed {
                let round = rounds.remove(&round_no).unwrap_or_default();
                messages.push(ChatMessage::assistant(round.assistant_content()));
                messages.push(ChatMessage::user(build_followup_user_prompt(round_no, batch_size, &round.feedback)));
            }
            loop {
                let reason = match () {
                    _ if self.stop_flag.load(Ordering::Relaxed) => "stop_requested",
                    _ if run.rounds_completed >= self.config.budget.max_rounds => "max_rounds",
                    _ if self.config.budget.max_total_tokens.is_some_and(|limit| usage.total() >= limit) => "max_total_tokens",
                    _ => "",
                };
                if !reason.is_empty() { return Ok(reason); }
                let round_start = Instant::now();
                let mut round = RoundSummary { round_no: run.rounds_completed + 1, ..Default::default() };
                let response = timed(&mut round.timing.llm_ms, || provider.complete_messages(&messages))?;
                usage.add_assign(response.usage);
                let parsed = parse_candidates_response(&response.content);
                let parse_error = parsed.as_ref().err().map(ToString::to_string);
                store.record_mining_message(CreateMiningMessageInput {
                    run_id: run.id, round_no: round.round_no, seq: next_seq,
                    role: MiningMessageRole::Assistant, content: &response.content,
                    reasoning_content: response.reasoning_content.as_deref(), parse_error: parse_error.as_deref(),
                    prompt_tokens: Some(response.usage.prompt_tokens), cached_tokens: Some(response.usage.cached_tokens),
                    completion_tokens: Some(response.usage.completion_tokens), llm_ms: Some(round.timing.llm_ms),
                })?;
                next_seq += 1;
                let candidates = parsed?;
                (round.generated, round.usage) = (candidates.len(), response.usage);
                let mut recorded = rounds.remove(&round.round_no).unwrap_or_default();
                let offset = recorded.feedback.last().map_or(0, |item| item.candidate_index + 1);
                let assistant = if offset > 0 {
                    recorded.candidates.extend(candidates.iter().cloned());
                    json!({"candidates": recorded.candidates}).to_string()
                } else if candidates.is_empty() {
                    recorded.assistant_content()
                } else {
                    response.content
                };
                let mut snapshot = ConversationSnapshot {
                    opening_prompt: save_opening.then_some(messages[1].content.as_str()),
                    assistant_response: Some(&assistant),
                };
                run.total_generated += round.generated;
                let mut staged = Vec::with_capacity(round.generated);
                for (index, candidate) in candidates.iter().enumerate() {
                    if self.stop_flag.load(Ordering::Relaxed) { break; }
                    let stage = self.precheck(&candidate.expr_toml);
                    let failed = stage.is_err();
                    staged.push((index, candidate, stage));
                    if failed { break; }
                }
                let survivors: Vec<_> = staged.iter_mut().filter_map(|(_, _, stage)| match stage {
                    Ok(Precheck::Ready(pending)) => Some(pending.as_mut()),
                    _ => None,
                }).collect();
                let warmup = survivors.iter().map(|pending| pending.checked.warmup_days).max();
                let mut context_error = warmup.and_then(|days| timed(&mut round.timing.ctx_ms, || session.prepare(&mut self.engine, store, days)).err());
                if warmup.is_some() && context_error.is_none() {
                    let warmup_days = session.context.as_ref().expect("loaded context").0;
                    let (eval, fp, gate1) = (&session.eval, &session.fp, &self.config.gate1_quality);
                    context_error = timed(&mut round.timing.eval_ms, || {
                        let ctx = prepare_batch(&mut self.engine, warmup_days, eval, survivors.iter().map(|pending| &pending.spec))?;
                        let universe_avg = ctx.avg_universe_size();
                        evaluate_batch(survivors, self.max_eval_concurrency, |pending| {
                            pending.evaluation = Some(Self::evaluate_candidate(
                                pending, &ctx, eval, fp, gate1, universe_avg,
                            ));
                        });
                        Ok::<(), LlmError>(())
                    }).err();
                }
                for (index, candidate, stage) in staged {
                    if self.stop_flag.load(Ordering::Relaxed) { break; }
                    let (outcome, item) = self.process(&mut session, candidate,
                        (run.id, round.round_no, index + offset), (stage?, &mut context_error), &mut round.timing,
                        &snapshot)?;
                    snapshot = ConversationSnapshot::default();
                    save_opening = false;
                    match outcome {
                        MiningOutcome::Accepted => {
                            round.accepted += 1;
                            run.total_accepted += 1;
                        }
                        MiningOutcome::Gate1Failed => round.gate1_failed += 1,
                        MiningOutcome::Gate2Dup => round.gate2_dup += 1,
                        MiningOutcome::HashDup => round.hash_dup += 1,
                        _ => round.rejected_syntax += 1,
                    }
                    recorded.feedback.push(item);
                }
                if round.generated > 0 && recorded.feedback.is_empty() && self.stop_flag.load(Ordering::Relaxed) {
                    return Ok("stop_requested");
                }
                messages.push(ChatMessage::assistant(assistant));
                let followup = build_followup_user_prompt(round.round_no, batch_size, &recorded.feedback);
                record_prompt(round.round_no, next_seq, MiningMessageRole::User, &followup)?;
                next_seq += 1;
                messages.push(ChatMessage::user(followup));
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
        snapshot: &'c ConversationSnapshot<'c>,
    ) -> impl Fn(MiningOutcome, Option<i64>, Option<&str>, Value, SanitizedOutcome)
        -> Result<AttemptOutcome, LlmError> + use<'a, 'c> {
        let store = self.factor_store;
        move |outcome, factor_id, expr_hash: Option<&str>, detail, feedback| {
            let feedback = RoundFeedbackItem { candidate_index: position.2, outcome: feedback };
            store.record_mining_attempt(CreateMiningAttemptInput {
                run_id: position.0, round_no: position.1, candidate_index: position.2,
                factor_id, expr_hash, hypothesis: Some(&candidate.hypothesis),
                raw_expr_toml: &candidate.expr_toml, repair_count: 0, outcome,
                diagnostic_json: &json!({
                    "detail": detail, "feedback": feedback, "conversation": snapshot,
                    "candidate_name": candidate.name,
                }).to_string(),
            })?;
            Ok((outcome, feedback))
        }
    }

    fn precheck(&self, raw: &str) -> Result<Precheck, LlmError> {
        use MiningOutcome::*;
        let mut expr_toml = raw.to_owned();
        let spec = match FactorSpec::parse_toml(raw) {
            Ok(spec) => spec,
            Err(error @ qsuite_factor::FactorError::TomlParse(_)) => {
                match normalize_expr_toml(raw).and_then(|normalized| {
                    FactorSpec::parse_toml(&normalized)
                        .ok()
                        .map(|spec| (normalized, spec))
                }) {
                    Some((normalized, spec)) => {
                        expr_toml = normalized;
                        spec
                    }
                    None => return Ok(Precheck::Rejected(RejectedCandidate::invalid(ParseError, error))),
                }
            }
            Err(error) => return Ok(Precheck::Rejected(RejectedCandidate::invalid(ParseError, error))),
        };
        let checked = match check_factor(&spec) {
            Ok(checked) => checked,
            Err(error) => return Ok(Precheck::Rejected(RejectedCandidate::invalid(TypeError, error))),
        };
        if let Err(failures) = check_gate0(&spec, &self.config.gate0_complexity) {
            let reasons: Vec<_> = failures.iter().map(|failure| format!("{failure:?}")).collect();
            return Ok(Precheck::Rejected(RejectedCandidate {
                outcome: ComplexityExceeded, factor_id: None, expr_hash: Some(checked.expr_hash),
                detail: json!(reasons), feedback: SanitizedOutcome::TooComplex { reasons },
            }));
        }
        if let Some(existing) = self.factor_store.find_factor_by_hash(&checked.expr_hash)? {
            return Ok(Precheck::Rejected(RejectedCandidate::duplicate(existing, &checked.expr_hash)));
        }
        Ok(Precheck::Ready(Box::new(PendingCandidate {
            spec, checked, expr_toml, flipped_hash: None, evaluation: None,
        })))
    }

    fn evaluate_candidate(
        pending: &mut PendingCandidate, ctx: &EvalContext, eval: &EvalConfig, fp: &FingerprintConfig,
        gate1: &Gate1Config, universe_avg: f64,
    ) -> Result<QualityEvaluation, LlmError> {
        let (mut report, mut signal) =
            ctx.evaluate_with_signal(&pending.spec, eval)?;
        if should_flip_sign(&report, gate1) {
            pending.expr_toml = negate_factor_toml(&pending.expr_toml)?;
            pending.spec = FactorSpec::parse_toml(&pending.expr_toml)?;
            let hash = check_factor(&pending.spec)?.expr_hash;
            pending.flipped_hash = Some(hash);
            for value in &mut signal {
                *value = f64::from_bits(value.to_bits() ^ (-0.0_f64).to_bits());
            }
            report = ctx.evaluate_signal_for_spec(&pending.spec, &signal, eval)?;
        }
        let verdict = evaluate_gate1(&report, universe_avg, gate1);
        let panel_and_fp = if verdict.passed {
            let panel =
                ctx.extract_neutralized_panel_from_signal(&signal, report.config.warmup_days, eval)?;
            let fingerprint = ctx.fingerprint_from_panel(&panel, eval, fp);
            Some((panel, fingerprint))
        } else { None };
        Ok((report, verdict, panel_and_fp))
    }

    fn process(
        &mut self, session: &mut MiningSession, candidate: &GeneratedCandidate,
        position: (i64, usize, usize), (stage, context_error): (Precheck, &mut Option<LlmError>), timing: &mut RoundTiming,
        snapshot: &ConversationSnapshot<'_>,
    ) -> Result<AttemptOutcome, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let audit = self.auditor(candidate, position, snapshot);
        let audit_rejection = |rejected: RejectedCandidate| {
            audit(rejected.outcome, rejected.factor_id, rejected.expr_hash.as_deref(), rejected.detail, rejected.feedback)
        };
        let PendingCandidate { checked, expr_toml, flipped_hash, evaluation, .. } = match stage {
            Precheck::Rejected(rejected) => return audit_rejection(rejected),
            Precheck::Ready(pending) => *pending,
        };
        for hash in std::iter::once(checked.expr_hash.as_str()).chain(flipped_hash.as_deref()) {
            if let Some(existing) = store.find_factor_by_hash(hash)? {
                return audit_rejection(RejectedCandidate::duplicate(existing, hash));
            }
        }
        if let Some(error) = context_error.take() { return Err(error); }
        let (report, verdict, panel_and_fp) = evaluation.expect("evaluated candidate")?;
        let gate2 = &self.config.gate2_dedup;
        let mut conflict = None;
        let dedup_start = Instant::now();
        if let Some((panel, fp)) = &panel_and_fp {
            session.sync_accepted(&mut self.engine, store, (fp.security_count, fp.sample_days))?;
            let warmup_days = session.context.as_ref().expect("loaded context").0;
            let cached: Vec<_> = session.fingerprints.iter().map(|(id, fp)| (*id, fp)).collect();
            let hits = coarse_screen(fp, &cached, gate2.max_abs_rank_corr, &session.fp)?;
            let mut resolved = Vec::with_capacity(hits.len());
            for hit in hits {
                let old = session.accepted.iter().find(|r| r.id == hit.id).expect("cached accepted factor");
                resolved.push((hit.id, FactorSpec::parse_toml(&old.expr_toml)?));
            }
            if !gate2.allow_replace {
                for (id, spec) in &resolved {
                    if let Some(other) = session.panels.get(id) {
                        let corr = exact_rank_corr(*id, panel, other)?.abs_mean_rank_corr;
                        if corr >= gate2.max_abs_rank_corr {
                            conflict = Some((*id, corr, spec.clone()));
                            break;
                        }
                    }
                }
                if conflict.is_none() && resolved.iter().any(|(id,_)| !session.panels.contains_key(id)) {
                    let missing: Vec<_> = resolved.into_iter()
                        .filter(|(id, _)| !session.panels.contains_key(id))
                        .collect();
                    let eval_cfg = &session.eval;
                    let chunk_size = session.max_eval_concurrency.max(1);
                    let ctx = prepare_batch(&mut self.engine, warmup_days, eval_cfg, missing.iter().map(|(_, spec)| spec))?;
                    for chunk in missing.chunks(chunk_size) {
                        let jobs: Vec<_> = chunk.iter().map(|(id, spec)| (*id, spec)).collect();
                        let extracted = evaluate_batch(jobs, session.max_eval_concurrency, |(id, spec)| {
                            (id, ctx.extract_neutralized_panel(spec, eval_cfg))
                        });
                        for ((id, spec), (_, other)) in chunk.iter().zip(extracted) {
                            let other = other?;
                            let corr = exact_rank_corr(*id, panel, &other)?.abs_mean_rank_corr;
                            session.panels.insert(*id, other);
                            if corr >= gate2.max_abs_rank_corr && conflict.is_none() {
                                conflict = Some((*id, corr, spec.clone()));
                            }
                        }
                        if conflict.is_some() {
                            break;
                        }
                    }
                }
            } else {
                let missing: Vec<_> = resolved.iter()
                    .filter(|(id, _)| !session.panels.contains_key(id))
                    .map(|(id, spec)| (*id, spec))
                    .collect();
                if !missing.is_empty() {
                    let eval_cfg = &session.eval;
                    let ctx = prepare_batch(&mut self.engine, warmup_days, eval_cfg, missing.iter().map(|(_, spec)| *spec))?;
                    let extracted = evaluate_batch(missing, session.max_eval_concurrency, |(id, spec)| {
                        (id, ctx.extract_neutralized_panel(spec, eval_cfg))
                    });
                    for (id, other) in extracted {
                        session.panels.insert(id, other?);
                    }
                }
                for (id, spec) in resolved {
                    let other = session.panels.get(&id).expect("extracted panel");
                    let corr = exact_rank_corr(id, panel, other)?.abs_mean_rank_corr;
                    if corr >= gate2.max_abs_rank_corr
                        && conflict.as_ref().is_none_or(|(_, best, _)| corr > *best)
                    {
                        conflict = Some((id, corr, spec));
                    }
                }
            }
        }
        timing.dedup_ms += elapsed_ms(dedup_start);
        let replace = if let Some((_, _, spec)) = conflict.as_ref().filter(|_| gate2.allow_replace) {
            let warmup_days = session.context.as_ref().expect("loaded context").0;
            let ctx = prepare_batch(&mut self.engine, warmup_days, &session.eval, [spec])?;
            let old = timed(&mut timing.eval_ms, || ctx.evaluate(spec, &session.eval))?.portfolio;
            should_replace_existing(&report, old.fitness, old.two_sided_turnover, gate2)
        } else { false };
        let description = (!candidate.hypothesis.trim().is_empty()).then_some(candidate.hypothesis.as_str());
        let created = match store.create_factor(CreateFactorInput {
            expr_toml: &expr_toml, name: None, description, parents: &[], source: FactorSource::Llm,
        }) {
            Ok(record) => record,
            Err(FactorStoreError::DuplicateExprHash { existing_id, expr_hash }) => {
                let existing = store.get_factor(&existing_id.to_string())?;
                return audit_rejection(RejectedCandidate::duplicate(existing, &expr_hash));
            }
            Err(error) => return Err(error.into()),
        };
        let id = created.id;
        store.save_factor_eval(&id.to_string(), &report)?;
        let (outcome, detail, feedback) = if let Some((panel, fp)) = panel_and_fp.filter(|_| conflict.is_none() || replace) {
            timed(&mut timing.dedup_ms, || store.upsert_fingerprint(id, &fp))?;
            let accepted = accept_factor(store, id, candidate.name.as_deref())?;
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
            (Accepted, detail, SanitizedOutcome::Accepted)
        } else if let Some((old, corr, _)) = conflict {
            set_status(store, id, FactorStatus::Rejected, Some(&format!("dup of #{old} (corr={corr:.3})")))?;
            let old_expr = &session.accepted.iter().find(|record| record.id == old).expect("accepted conflict").expr_toml;
            let feedback = SanitizedOutcome::from_gate2_dup(old_expr.clone(), corr);
            (Gate2Dup, json!({"conflict_id": old, "corr": corr}), feedback)
        } else {
            set_status(store, id, FactorStatus::Rejected, None)?;
            let detail = json!({"failures": verdict.failures, "coverage_ratio": verdict.coverage_ratio});
            (Gate1Failed, detail, SanitizedOutcome::from_gate1(&verdict))
        };
        audit(outcome, Some(id), Some(&created.expr_hash), detail, feedback)
    }
}

impl MiningSession {
    fn prepare(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        warmup: usize,
    ) -> Result<(), LlmError> {
        if self
            .context
            .as_ref()
            .is_some_and(|(loaded, _)| warmup <= *loaded)
        {
            return Ok(());
        }
        let mut max_warmup = warmup;
        let mut specs = Vec::with_capacity(self.accepted.len());
        for record in &self.accepted {
            let spec = FactorSpec::parse_toml(&record.expr_toml)?;
            max_warmup = max_warmup.max(check_factor(&spec)?.warmup_days);
            specs.push((record.id, spec));
        }
        let ctx = EvalContext::load(data, &self.eval, max_warmup)?;
        let hash = ctx.fingerprint_config_hash(&self.eval, &self.fp);
        let mut cached: std::collections::BTreeMap<_, _> = store
            .list_accepted_fingerprints(&hash)?
            .into_iter()
            .collect();
        let expected = ctx.fingerprint_dimensions(&self.fp);
        let mut results = Vec::with_capacity(specs.len());
        let mut misses = Vec::new();
        for (idx, (id, spec)) in specs.iter().enumerate() {
            let fp = cached
                .remove(id)
                .filter(|fp| (fp.security_count, fp.sample_days) == expected);
            if fp.is_none() {
                misses.push((idx, *id, spec));
            }
            results.push(fp.map(|fp| (*id, fp)));
        }
        if !misses.is_empty() {
            let ctx = prepare_batch(
                data,
                max_warmup,
                &self.eval,
                misses.iter().map(|(_, _, spec)| *spec),
            )?;
            let (eval, fp_cfg) = (&self.eval, &self.fp);
            let computed = evaluate_batch(misses, self.max_eval_concurrency, |(idx, id, spec)| {
                (idx, id, ctx.extract_fingerprint(spec, eval, fp_cfg))
            });
            for (idx, id, fp) in computed {
                let fp = fp?;
                store.upsert_fingerprint(id, &fp)?;
                results[idx] = Some((id, fp));
            }
        }
        self.fingerprints = results
            .into_iter()
            .map(|item| item.expect("filled fingerprint"))
            .collect();
        self.context = Some((max_warmup, hash));
        self.panels.clear();
        Ok(())
    }

    fn sync_accepted(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        expected: (usize, usize),
    ) -> Result<(), LlmError> {
        let query = ListFactorsQuery {
            status: Some(FactorStatus::Accepted),
            limit: usize::MAX,
            ..Default::default()
        };
        let current: Vec<FactorRecord> = store
            .list_factors(&query)?
            .into_iter()
            .map(|item| item.factor)
            .collect();
        let known: HashSet<i64> = self.accepted.iter().map(|record| record.id).collect();
        let active: HashSet<i64> = current.iter().map(|record| record.id).collect();
        if known == active {
            return Ok(());
        }
        self.accepted.retain(|record| active.contains(&record.id));
        self.fingerprints.retain(|(id, _)| active.contains(id));
        self.panels.retain(|id, _| active.contains(id));

        let mut added = Vec::new();
        let mut max_new_warmup = 0;
        for record in current {
            if known.contains(&record.id) {
                continue;
            }
            let spec = FactorSpec::parse_toml(&record.expr_toml)?;
            max_new_warmup = max_new_warmup.max(check_factor(&spec)?.warmup_days);
            added.push((record, spec));
        }
        if added.is_empty() {
            return Ok(());
        }

        let loaded_warmup = self.context.as_ref().map_or(0, |(loaded, _)| *loaded);
        if max_new_warmup > loaded_warmup {
            self.accepted
                .extend(added.into_iter().map(|(record, _)| record));
            return self.prepare(data, store, max_new_warmup);
        }

        let hash = &self.context.as_ref().expect("loaded context").1;
        let mut cached: BTreeMap<_, _> = store
            .list_accepted_fingerprints(hash)?
            .into_iter()
            .collect();
        let missing: Vec<_> = added
            .iter()
            .filter(|(record, _)| {
                !cached
                    .get(&record.id)
                    .is_some_and(|fp| (fp.security_count, fp.sample_days) == expected)
            })
            .map(|(_, spec)| spec)
            .collect();
        let ctx = if missing.is_empty() {
            None
        } else {
            Some(prepare_batch(data, loaded_warmup, &self.eval, missing)?)
        };
        for (record, spec) in added {
            let fp = match cached
                .remove(&record.id)
                .filter(|fp| (fp.security_count, fp.sample_days) == expected)
            {
                Some(fp) => fp,
                None => {
                    let fp = ctx
                        .as_ref()
                        .expect("prepared missing fingerprints")
                        .extract_fingerprint(&spec, &self.eval, &self.fp)?;
                    store.upsert_fingerprint(record.id, &fp)?;
                    fp
                }
            };
            self.fingerprints.push((record.id, fp));
            self.accepted.push(record);
        }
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

fn accept_factor(
    store: &FactorStore,
    id: i64,
    proposed_name: Option<&str>,
) -> Result<FactorRecord, LlmError> {
    let target = id.to_string();
    if let Some(name) = proposed_name.filter(|name| validate_factor_name(name).is_ok()) {
        let names = std::iter::once(name.to_owned()).chain((2..=99).map(|n| format!("{name}_{n}")));
        for name in names {
            match store.update_factor_status(UpdateStatusInput {
                target: &target,
                new_status: FactorStatus::Accepted,
                status_note: None,
                name: Some(&name),
                description: None,
            }) {
                Err(FactorStoreError::DuplicateName { .. }) => continue,
                result => return Ok(result?),
            }
        }
    }
    set_status(store, id, FactorStatus::Accepted, None)
}

#[cfg(test)]
mod batch_tests {
    use super::*;

    #[test]
    fn worker_pool_bounds_threads_and_returns_results_in_job_order() {
        let jobs: Vec<_> = (0..24).collect();
        for max_concurrency in [1, 2] {
            let threads = Mutex::new(HashSet::new());
            let results = evaluate_batch(jobs.clone(), max_concurrency, |job| {
                threads.lock().unwrap().insert(std::thread::current().id());
                job * job
            });
            assert_eq!(
                results,
                jobs.iter().map(|job| job * job).collect::<Vec<_>>()
            );
            assert!((1..=max_concurrency).contains(&threads.into_inner().unwrap().len()));
        }
    }
}
