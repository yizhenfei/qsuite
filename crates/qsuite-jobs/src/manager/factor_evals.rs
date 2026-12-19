use super::*;
use crate::cluster::WorkloadId;
use qsuite_eval::{EvalConfig, ExecPriceMode, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::FactorKind;
use qsuite_worker_proto::{ComputeRequest, ComputeResponse, EvalSingleFactorRequest};
use qsuite_worker_proto::{EvalGruRequest, EvalGruResponse, GruEvalTask};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Debug, Clone, Serialize)]
pub struct FactorEvalJobRecord {
    pub eval_id: String,
    pub study_id: i64,
    pub factor_id: i64,
    pub factor_name: String,
    pub segment_seq: i32,
    pub status: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    pub report: Option<FactorEvalReport>,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct FactorEvalOverrides {
    pub neutralize: Option<NeutralizeMode>,
    pub exec_price: Option<ExecPriceMode>,
    pub decay: Option<usize>,
    pub truncation: Option<f64>,
    pub quantiles: Option<bool>,
    pub booksize: Option<f64>,
    pub ic_horizon: Option<usize>,
    pub min_list_days: Option<i32>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitFactorEval {
    pub factor: String,
    pub segment_seq: Option<i32>,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    #[serde(default)]
    pub include_series: bool,
    #[serde(default)]
    pub overrides: FactorEvalOverrides,
}

fn f64_bits(v: f64) -> u64 {
    const NEG_ZERO_BITS: u64 = (-0.0_f64).to_bits();
    let bits = v.to_bits();
    if bits == NEG_ZERO_BITS {
        0.0_f64.to_bits()
    } else {
        bits
    }
}

fn locked_param_map(json_text: &str) -> Result<BTreeMap<String, String>> {
    let raw: BTreeMap<String, serde_json::Value> = serde_json::from_str(json_text)
        .map_err(|e| JobsError::Invalid(format!("invalid locked param_overrides_json: {e}")))?;
    Ok(raw
        .into_iter()
        .map(|(k, v)| {
            let text = match v {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            };
            (k, text)
        })
        .collect())
}

impl JobManager {
    pub fn get_factor_eval(&self, target: &str, id: &str) -> Result<FactorEvalJobRecord> {
        let study = self.factor_store().resolve_study(Some(target))?;
        self.inner
            .factor_evals
            .lock()
            .unwrap()
            .values()
            .find(|r| {
                r.study_id == study.id
                    && r.eval_id == id
                    && r.segment_seq <= study.current_segment_seq
            })
            .cloned()
            .ok_or(JobsError::NotFound("factor evaluation"))
    }
    pub fn submit_factor_eval(
        &self,
        target: &str,
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let store = self.factor_store();
        let study = store.resolve_study(Some(target))?;
        if study.status != StudyStatus::Active {
            return Err(JobsError::Conflict(format!(
                "study {} is {} and read-only",
                study.name, study.status
            )));
        }
        let study_id = study.id;
        let segment_seq = input.segment_seq.unwrap_or(study.current_segment_seq);
        if segment_seq > study.current_segment_seq {
            return Err(JobsError::Conflict(format!(
                "segment {segment_seq} is locked"
            )));
        }
        let factor = store.get_factor_in_study(Some(study_id), &input.factor)?;

        if factor.kind != FactorKind::Expr && !input.params.is_empty() {
            return Err(JobsError::Invalid(format!(
                "{} factors do not support parameter overrides",
                factor.kind
            )));
        }
        let opts = input.overrides;
        let defaults = qsuite_research::segment_template(&study, segment_seq)?;
        let (effective_params, eval_config) = if let Some(locked) =
            store.holdout_locked_eval_settings(study_id, factor.id, segment_seq)?
        {
            let locked_params = locked_param_map(&locked.param_overrides_json)?;
            if !input.params.is_empty() && input.params != locked_params {
                return Err(JobsError::Conflict(format!(
                    "holdout_audit segment {segment_seq} forbids parameter overrides (locked to {})",
                    locked.param_overrides_json
                )));
            }
            if opts
                .neutralize
                .is_some_and(|m| m.to_string() != study.neutralize)
                || opts
                    .exec_price
                    .is_some_and(|m| m.to_string() != study.exec_price)
                || opts.min_list_days.is_some_and(|d| d != study.min_list_days)
                || opts.decay.is_some_and(|d| d != locked.decay)
                || opts
                    .truncation
                    .is_some_and(|t| f64_bits(t) != f64_bits(locked.truncation))
                || opts
                    .booksize
                    .is_some_and(|b| f64_bits(b) != f64_bits(locked.booksize))
                || opts.ic_horizon.is_some_and(|h| h != locked.ic_horizon)
            {
                return Err(JobsError::Conflict(format!(
                    "holdout_audit segment {segment_seq} forbids evaluation config overrides"
                )));
            }
            let cfg = EvalConfig {
                decay: locked.decay,
                truncation: locked.truncation,
                booksize: locked.booksize,
                ic_horizon: locked.ic_horizon,
                quantiles: opts.quantiles.unwrap_or(defaults.quantiles),
                ..defaults
            };
            (locked_params, cfg)
        } else {
            let cfg = EvalConfig {
                neutralize: opts.neutralize.or(defaults.neutralize),
                exec_price: opts.exec_price.unwrap_or(defaults.exec_price),
                min_list_days: opts.min_list_days.unwrap_or(defaults.min_list_days),
                truncation: opts.truncation.unwrap_or(defaults.truncation),
                decay: opts.decay.unwrap_or(defaults.decay),
                booksize: opts.booksize.unwrap_or(defaults.booksize),
                ic_horizon: opts.ic_horizon.unwrap_or(defaults.ic_horizon),
                quantiles: opts.quantiles.unwrap_or(defaults.quantiles),
                ..defaults
            };
            (input.params, cfg)
        };
        eval_config
            .validate_mode()
            .map_err(|e| JobsError::Invalid(e.to_string()))?;
        let seq = NEXT.fetch_add(1, Ordering::Relaxed);
        let now = Utc::now();
        let factor_id = factor.id;
        let record = FactorEvalJobRecord {
            eval_id: format!("fe_{seq}_{}", now.timestamp_micros()),
            study_id,
            factor_id,
            factor_name: factor.name.unwrap_or_else(|| factor_id.to_string()),
            segment_seq,
            status: "queued".into(),
            created_at: timestamp(now),
            finished_at: None,
            error: None,
            report: None,
        };
        {
            let mut jobs = self.inner.factor_evals.lock().unwrap();
            if jobs.len() >= 256 {
                let key = jobs
                    .iter()
                    .find_map(|(&k, r)| r.finished_at.is_some().then_some(k))
                    .ok_or_else(|| JobsError::Conflict("factor evaluation queue full".into()))?;
                jobs.remove(&key);
            }
            jobs.insert(seq, record.clone());
        }
        let manager = self.clone();
        tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !manager.inner.cluster.is_serving()
                && !*manager.inner.seed_shutdown.borrow()
                && Instant::now() < deadline
            {
                sleep(Duration::from_millis(25)).await;
            }
            let result = manager
                .blocking(move |m| {
                    m.inner
                        .factor_evals
                        .lock()
                        .unwrap()
                        .get_mut(&seq)
                        .unwrap()
                        .status = "running".into();
                    let request = match factor.kind {
                        FactorKind::Gru => {
                            let detail = store.get_factor_detail_in_study(
                                Some(study_id),
                                &factor_id.to_string(),
                            )?;
                            let spec = detail.gru_spec.ok_or_else(|| {
                                JobsError::Invalid("missing GRU specification".into())
                            })?;
                            let mut blobs = Vec::new();
                            let source = qsuite_research::gru::archived_source(
                                spec,
                                factor.expr_hash,
                                &m.layout().blobs_dir(),
                                &mut blobs,
                            )?;
                            ComputeRequest::EvalGru(EvalGruRequest {
                                eval: eval_config,
                                fp: Default::default(),
                                task: GruEvalTask::Evaluate(Box::new(source)),
                                blobs,
                            })
                        }
                        FactorKind::Lgbm => {
                            let detail = store.get_factor_detail_in_study(
                                Some(study_id),
                                &factor_id.to_string(),
                            )?;
                            let spec = detail.lgbm_spec.ok_or_else(|| {
                                JobsError::Invalid("missing LightGBM specification".into())
                            })?;
                            qsuite_research::lgbm_eval_request(
                                spec,
                                factor.expr_hash,
                                eval_config,
                                &m.layout().blobs_dir(),
                            )?
                        }
                        FactorKind::Expr => {
                            ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
                                spec_toml: factor.expr_toml,
                                params: effective_params,
                                eval_config,
                                include_series: input.include_series,
                            }))
                        }
                    };
                    let mut report = m.with_backend(
                        WorkloadId::FactorEval(seq),
                        m.inner.seed_shutdown.subscribe(),
                        Arc::default(),
                        None,
                        |backend| match backend
                            .execute_request(request, &AtomicBool::new(false))
                            .map_err(|e| JobsError::External(e.to_string()))?
                        {
                            ComputeResponse::SingleFactorEvaluated(out) => Ok(out.report),
                            ComputeResponse::LgbmEvaluated(out) => Ok(out.report),
                            ComputeResponse::EvalGru(out) => match *out {
                                EvalGruResponse::Evaluated(report) => Ok(*report),
                                _ => Err(JobsError::External(
                                    "unexpected GRU evaluation response".into(),
                                )),
                            },
                            _ => Err(JobsError::External(
                                "unexpected factor evaluation response".into(),
                            )),
                        },
                    )?;
                    if !input.include_series {
                        report.daily.clear();
                        report.ic_series.clear();
                    }
                    store.save_factor_eval_in_study(
                        study_id,
                        Some(segment_seq),
                        &factor_id.to_string(),
                        &report,
                    )?;
                    Ok(report)
                })
                .await;
            let mut jobs = manager.inner.factor_evals.lock().unwrap();
            let job = jobs.get_mut(&seq).unwrap();
            job.finished_at = Some(timestamp(Utc::now()));
            match result {
                Ok(report) => {
                    job.report = Some(report);
                    job.status = "succeeded".into();
                }
                Err(e) => {
                    job.error = Some(e.to_string());
                    job.status = "failed".into();
                }
            }
        });
        Ok(record)
    }
}
