use super::*;
use crate::cluster::WorkloadId;
use qsuite_eval::{EvalConfig, ExecPriceMode, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::{BackfillTarget, FactorKind};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, EvalCryptoFactorRequest, EvalGruRequest, EvalGruResponse,
    EvalSingleFactorRequest, GruEvalTask,
};
use rusqlite::{OptionalExtension, params};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, Serialize)]
pub struct FactorEvalJobRecord {
    pub eval_id: String,
    pub task_id: i64,
    pub study_id: i64,
    pub factor_id: i64,
    pub factor_name: String,
    pub segment_seq: i32,
    pub status: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    pub report: Option<FactorEvalReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_report: Option<qsuite_factor_types::eval::TimeSeriesEvalReport>,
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
    pub backfill: Option<BackfillTarget>,
    pub factor: String,
    pub segment_seq: Option<i32>,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    #[serde(default)]
    pub include_series: bool,
    #[serde(default)]
    pub overrides: FactorEvalOverrides,
}

#[derive(Serialize, Deserialize)]
struct FactorEvalTaskSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backfill: Option<BackfillTarget>,
    factor_name: String,
    effective_params: BTreeMap<String, String>,
    #[serde(default)]
    eval_config: Option<EvalConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ts_config: Option<qsuite_factor_types::eval::TimeSeriesEvalConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    instruments: Vec<String>,
    include_series: bool,
}

fn parse_eval_task_id(id: &str) -> Option<i64> {
    let raw = id.strip_prefix("fe_").unwrap_or(id);
    raw.parse::<i64>().ok().filter(|&n| n > 0)
}

fn eval_status_str(task_status: &str) -> String {
    match task_status {
        "completed" => "succeeded".to_string(),
        other => other.to_string(),
    }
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

fn load_factor_eval_row(
    conn: &rusqlite::Connection,
    study_id: i64,
    max_segment_seq: i32,
    task_id: i64,
) -> Result<Option<FactorEvalJobRecord>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM study_factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.study_id = ?2 AND e.segment_seq <= ?3
               AND COALESCE(json_extract(e.request_json, '$.kind'), '') NOT IN ('score_export', 'factor_corr')",
            params![task_id, study_id, max_segment_seq],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i32>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, Option<String>>(9)?,
                ))
            },
        )
        .optional()?;
    let Some((
        task_id,
        study_id,
        factor_id,
        segment_seq,
        request_json,
        result_summary_json,
        status,
        created_at,
        finished_at,
        error,
    )) = row
    else {
        return Ok(None);
    };
    let spec: FactorEvalTaskSpec = serde_json::from_str(&request_json)?;
    let (report, ts_report) = if spec.ts_config.is_some() {
        (
            None,
            result_summary_json
                .as_deref()
                .map(serde_json::from_str::<qsuite_factor_types::eval::TimeSeriesEvalReport>)
                .transpose()?,
        )
    } else {
        (
            result_summary_json
                .as_deref()
                .map(serde_json::from_str::<FactorEvalReport>)
                .transpose()?,
            None,
        )
    };
    Ok(Some(FactorEvalJobRecord {
        eval_id: format!("fe_{task_id}"),
        task_id,
        study_id,
        factor_id,
        factor_name: spec.factor_name,
        segment_seq,
        status: eval_status_str(&status),
        created_at,
        finished_at,
        error,
        report,
        ts_report,
    }))
}

impl JobManager {
    pub fn get_factor_eval(&self, target: &str, id: &str) -> Result<FactorEvalJobRecord> {
        let task_id = parse_eval_task_id(id).ok_or(JobsError::NotFound("factor evaluation"))?;
        let study = self.factor_store().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        load_factor_eval_row(&conn, study.id, study.current_segment_seq, task_id)?
            .ok_or(JobsError::NotFound("factor evaluation"))
    }

    pub async fn cancel_factor_eval(
        &self,
        target: String,
        id: String,
    ) -> Result<FactorEvalJobRecord> {
        self.cancel_factor_eval_for_actor(&TaskActor::Admin, target, id)
            .await
    }

    pub async fn cancel_factor_eval_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        id: String,
    ) -> Result<FactorEvalJobRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let task_id =
                parse_eval_task_id(&id).ok_or(JobsError::NotFound("factor evaluation"))?;
            let study = m.factor_store().resolve_study(Some(&target))?;
            {
                let conn = m.db_pool().read();
                if load_factor_eval_row(&conn, study.id, study.current_segment_seq, task_id)?
                    .is_none()
                {
                    return Err(JobsError::NotFound("factor evaluation"));
                }
            }
            m.cancel_for_actor(
                &actor,
                task_id,
                None,
                Some(TaskKind::FactorEval),
                Some(study.id),
            )?;
            let conn = m.db_pool().read();
            load_factor_eval_row(&conn, study.id, study.current_segment_seq, task_id)?
                .ok_or(JobsError::NotFound("factor evaluation"))
        })
        .await
    }

    pub fn submit_factor_eval(
        &self,
        target: &str,
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        self.submit_factor_eval_for_actor(&TaskActor::Admin, target, input)
    }

    pub fn submit_factor_eval_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        mut input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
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
        if segment_seq != study.current_segment_seq {
            return Err(JobsError::Conflict(format!(
                "segment {segment_seq} is frozen or locked; current segment is {}",
                study.current_segment_seq
            )));
        }
        let factor = store.get_factor_in_study(Some(study_id), &input.factor)?;

        let mut defaults = qsuite_research::segment_template(&study, segment_seq)?;
        if let Some(target) = &input.backfill {
            let source = store.backfill_source(study_id, segment_seq, factor.id, target)?;
            let invalid = || JobsError::Invalid("invalid archived evaluation settings".into());
            defaults.start = source.start_date.parse().map_err(|_| invalid())?;
            defaults.end = Some(source.end_date.parse().map_err(|_| invalid())?);
            if defaults.universe.to_string() != source.universe
                || source.benchmark != study.benchmark
            {
                return Err(JobsError::Conflict(
                    "archived universe or benchmark differs from study".into(),
                ));
            }
            input.params = locked_param_map(&source.param_overrides_json)?;
            input.overrides = FactorEvalOverrides {
                neutralize: Some(source.neutralize.parse().map_err(|_| invalid())?),
                exec_price: Some(source.exec_price.parse().map_err(|_| invalid())?),
                min_list_days: Some(source.min_list_days.try_into().map_err(|_| invalid())?),
                decay: Some(source.decay.try_into().map_err(|_| invalid())?),
                truncation: Some(source.truncation),
                booksize: Some(source.booksize),
                ic_horizon: Some(source.ic_horizon.try_into().map_err(|_| invalid())?),
                quantiles: Some(source.top_bottom_spread_ann.is_some()),
            };
        }
        if factor.kind != FactorKind::Expr && !input.params.is_empty() {
            return Err(JobsError::Invalid(format!(
                "{} factors do not support parameter overrides",
                factor.kind
            )));
        }
        if study.market == "crypto" {
            let interval: qsuite_core::BarInterval = study
                .bar_interval
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid bar_interval: {e}")))?;
            let segment = study
                .segment(segment_seq)
                .ok_or_else(|| JobsError::Invalid("missing segment".into()))?;
            let date_ms = |s: &str| -> Result<i64> {
                if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
                    return Ok(dt.timestamp_millis());
                }
                let d: chrono::NaiveDate = s
                    .parse()
                    .map_err(|_| JobsError::Invalid(format!("invalid segment date {s:?}")))?;
                Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis())
            };
            let start_time_ms = date_ms(&segment.start_date)?;
            let end_time_ms = segment.end_date.as_deref().map(date_ms).transpose()?;
            let ts_config = qsuite_factor_types::eval::TimeSeriesEvalConfig {
                interval,
                start_time_ms,
                end_time_ms,
                fee_bps: study.fee_bps,
                exec_price: study.exec_price.parse().unwrap_or(ExecPriceMode::Open),
                param_overrides: input.params.clone().into_iter().collect(),
                ..qsuite_factor_types::eval::TimeSeriesEvalConfig::new(interval, start_time_ms)
            };
            ts_config
                .validate()
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            let factor_id = factor.id;
            let factor_name = factor.name.unwrap_or_else(|| factor_id.to_string());
            let target_kind = factor.kind.to_string();
            let spec = FactorEvalTaskSpec {
                backfill: None,
                factor_name: factor_name.clone(),
                effective_params: input.params,
                eval_config: None,
                ts_config: Some(ts_config),
                instruments: vec![study.universe.clone()],
                include_series: input.include_series,
            };
            let request_json = serde_json::to_string(&spec)?;
            let stamp = timestamp(Utc::now());
            let task_id = self.db_pool().write_tx(|tx| {
                let task_id = TaskStore::create_task_in(
                    tx,
                    TaskKind::FactorEval,
                    &format!("单因子评测 · {factor_name}"),
                    Some(study_id),
                    TaskPriority::Normal,
                    None,
                    &stamp,
                )?;
                tx.execute(
                    "INSERT INTO study_factor_eval_tasks(
                        task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                    params![
                        task_id,
                        study_id,
                        segment_seq,
                        factor_id,
                        target_kind,
                        request_json,
                        stamp
                    ],
                )?;
                Ok::<_, JobsError>(task_id)
            })?;
            self.wake_tasks();
            return Ok(FactorEvalJobRecord {
                eval_id: format!("fe_{task_id}"),
                task_id,
                study_id,
                factor_id,
                factor_name,
                segment_seq,
                status: "queued".into(),
                created_at: stamp,
                finished_at: None,
                error: None,
                report: None,
                ts_report: None,
            });
        }

        let opts = input.overrides;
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

        let factor_id = factor.id;
        let factor_name = factor.name.unwrap_or_else(|| factor_id.to_string());
        let target_kind = factor.kind.to_string();
        let spec = FactorEvalTaskSpec {
            backfill: input.backfill,
            factor_name: factor_name.clone(),
            effective_params,
            eval_config: Some(eval_config),
            ts_config: None,
            instruments: Vec::new(),
            include_series: input.include_series,
        };
        let request_json = serde_json::to_string(&spec)?;
        let stamp = timestamp(Utc::now());
        let task_id = self.db_pool().write_tx(|tx| {
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::FactorEval,
                &format!("单因子评测 · {factor_name}"),
                Some(study_id),
                TaskPriority::Normal,
                None,
                actor.submitted_by(),
                &stamp,
            )?;
            tx.execute(
                "INSERT INTO study_factor_eval_tasks(
                    task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                params![
                    task_id,
                    study_id,
                    segment_seq,
                    factor_id,
                    target_kind,
                    request_json,
                    stamp
                ],
            )?;
            Ok::<_, JobsError>(task_id)
        })?;
        self.wake_tasks();
        Ok(FactorEvalJobRecord {
            eval_id: format!("fe_{task_id}"),
            task_id,
            study_id,
            factor_id,
            factor_name,
            segment_seq,
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            report: None,
            ts_report: None,
        })
    }

    pub(super) async fn run_factor_eval(
        &self,
        task_id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let (study_id, segment_seq, factor_id, request_json) = self
            .blocking(move |m| {
                let conn = m.db_pool().read();
                let (study_id, segment_seq, factor_id, request_json): (i64, i32, i64, String) =
                    conn.query_row(
                        "SELECT study_id, segment_seq, factor_id, request_json
                         FROM study_factor_eval_tasks WHERE task_id = ?",
                        [task_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                    )
                    .optional()?
                    .ok_or(JobsError::NotFound("factor evaluation"))?;
                Ok((study_id, segment_seq, factor_id, request_json))
            })
            .await?;
        let task_kind = serde_json::from_str::<serde_json::Value>(&request_json)
            .ok()
            .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_owned));
        match task_kind.as_deref() {
            Some("score_export") => {
                return self
                    .run_factor_score_export(
                        task_id,
                        study_id,
                        segment_seq,
                        factor_id,
                        request_json,
                        ctx,
                        shutdown,
                    )
                    .await;
            }
            Some("factor_corr") => {
                return self
                    .run_factor_corr(task_id, study_id, segment_seq, request_json, ctx, shutdown)
                    .await;
            }
            _ => {}
        }
        let spec: FactorEvalTaskSpec = serde_json::from_str(&request_json)?;

        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                let store = m.factor_store();
                let factor = store.get_factor_in_study(Some(study_id), &factor_id.to_string())?;
                if let Some(ts_config) = spec.ts_config {
                    let req = ComputeRequest::EvalCryptoFactor(Box::new(EvalCryptoFactorRequest {
                        spec_toml: factor.expr_toml,
                        params: spec.effective_params,
                        instruments: spec.instruments,
                        eval_config: ts_config,
                        include_series: spec.include_series,
                    }));
                    let report = m.with_backend(
                        WorkloadId::FactorEval(task_id as u64),
                        rx,
                        drain,
                        None,
                        |backend| match backend
                            .execute_request(req, &stop)
                            .map_err(|e| JobsError::External(e.to_string()))?
                        {
                            ComputeResponse::CryptoFactorEvaluated(out) => Ok(*out),
                            _ => Err(JobsError::External(
                                "unexpected crypto factor evaluation response".into(),
                            )),
                        },
                    )?;
                    let report_json = serde_json::to_string(&report)?;
                    let stamp = timestamp(Utc::now());
                    m.db_pool().write_tx(|tx| {
                        FactorStore::save_time_series_eval_in_study_in(
                            tx,
                            study_id,
                            Some(segment_seq),
                            &factor_id.to_string(),
                            &report,
                        )?;
                        tx.execute(
                            "UPDATE study_factor_eval_tasks
                             SET result_summary_json = ?1, updated_at = ?2
                             WHERE task_id = ?3",
                            params![report_json, stamp, task_id],
                        )?;
                        Ok::<_, JobsError>(())
                    })?;
                    return Ok(());
                }
                let eval_config = spec
                    .eval_config
                    .ok_or_else(|| JobsError::Invalid("missing factor eval config".into()))?;
                let request = match factor.kind {
                    FactorKind::Gru => {
                        let detail = store
                            .get_factor_detail_in_study(Some(study_id), &factor_id.to_string())?;
                        let gru_spec = detail.gru_spec.ok_or_else(|| {
                            JobsError::Invalid("missing GRU specification".into())
                        })?;
                        let mut blobs = Vec::new();
                        let source = qsuite_research::gru::archived_source(
                            gru_spec,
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
                        let detail = store
                            .get_factor_detail_in_study(Some(study_id), &factor_id.to_string())?;
                        let lgbm_spec = detail.lgbm_spec.ok_or_else(|| {
                            JobsError::Invalid("missing LightGBM specification".into())
                        })?;
                        qsuite_research::lgbm_eval_request(
                            lgbm_spec,
                            factor.expr_hash,
                            eval_config,
                            &m.layout().blobs_dir(),
                        )?
                    }
                    FactorKind::Expr => {
                        ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
                            spec_toml: factor.expr_toml,
                            params: spec.effective_params,
                            eval_config,
                            include_series: spec.include_series,
                        }))
                    }
                };
                let mut report = m.with_backend(
                    WorkloadId::FactorEval(task_id as u64),
                    rx,
                    drain,
                    None,
                    |backend| {
                        let fe_mem_mb = match &request {
                            ComputeRequest::EvalGru(r) => ((r.blobs.len() as u64)
                                .saturating_add(64 * 1024 * 1024))
                            .div_ceil(1024 * 1024),
                            ComputeRequest::EvalLgbm(r) => ((r.blobs.len() as u64)
                                .saturating_add(64 * 1024 * 1024))
                            .div_ceil(1024 * 1024),
                            _ => 0,
                        };
                        let fe_spec = qsuite_worker_proto::ComputeDemandSpec::from_request(
                            &request, fe_mem_mb,
                        );
                        let fe_units = request.estimated_units().max(1);
                        backend.report_supply_spec("factor_eval", fe_spec.clone(), fe_units, 1);
                        let fe_res = backend.execute_request(request, &stop);
                        backend.report_supply_spec("factor_eval", fe_spec, 0, 0);
                        match fe_res.map_err(|e| JobsError::External(e.to_string()))? {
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
                        }
                    },
                )?;
                if !spec.include_series {
                    report.daily.clear();
                    report.ic_series.clear();
                }
                let report_json = serde_json::to_string(&report)?;
                let stamp = timestamp(Utc::now());
                m.db_pool().write_tx(|tx| {
                    if let Some(target) = &spec.backfill {
                        FactorStore::backfill_research_in(
                            tx,
                            study_id,
                            segment_seq,
                            factor_id,
                            target,
                            &report,
                        )?;
                    } else {
                        FactorStore::save_factor_eval_in_study_in(
                            tx,
                            study_id,
                            Some(segment_seq),
                            &factor_id.to_string(),
                            &report,
                        )?;
                    }
                    tx.execute(
                        "UPDATE study_factor_eval_tasks
                         SET result_summary_json = ?1, updated_at = ?2
                         WHERE task_id = ?3",
                        params![report_json, stamp, task_id],
                    )?;
                    Ok::<_, JobsError>(())
                })?;
                Ok(())
            }
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => result,
            _ = control_requested(&mut control) => {
                stop.store(true, Ordering::Release);
                cancel.send_replace(true);
                let _ = work.await;
                return Ok(());
            }
            _ = shutdown_requested(shutdown) => {
                drain.store(true, Ordering::Release);
                stop.store(true, Ordering::Release);
                self.inner.cluster.changed();
                let _ = work.await;
                return Ok(());
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(());
        }
        result
    }
}
