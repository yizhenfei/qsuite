use super::*;
use crate::cluster::WorkloadId;
use qsuite_eval::{EvalConfig, ExecPriceMode, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::{
    BackfillTarget, FactorKind, FactorSource, MiningRangeFactorOrigin, MiningRangeFactorStatus,
    MiningRangeStatus,
};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, EvalCryptoFactorRequest, EvalGruRequest, EvalGruResponse,
    EvalSingleFactorRequest, GruEvalTask,
};
use rusqlite::{OptionalExtension, params};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HoldoutEvalSubmitResult {
    pub study_id: i64,
    pub segment_seq: i32,
    pub segment_eval_task_id: Option<i64>,
    pub factor_eval_task_ids: Vec<i64>,
    pub enqueued_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct FactorEvalJobRecord {
    pub eval_id: String,
    pub task_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mining_range_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub study_id: Option<i64>,
    pub factor_id: i64,
    pub factor_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_seq: Option<i32>,
    pub status: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eval: Option<qsuite_factor_store::FactorEvalSummary>,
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
    pub position_mode: Option<qsuite_factor_types::eval::TimeSeriesPositionMode>,
    pub fee_bps: Option<f64>,
    pub norm_window_bars: Option<usize>,
    pub z_max: Option<f64>,
}

#[derive(Deserialize, Default)]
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
    #[serde(default)]
    pub register_in_range: bool,
    #[serde(default)]
    pub stamp_watermark: bool,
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
    #[serde(default)]
    register_in_range: bool,
    #[serde(default)]
    stamp_watermark: bool,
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

fn parse_date_ms(s: &str, inclusive_end: bool) -> Result<i64> {
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(dt.timestamp_millis());
    }
    let d: chrono::NaiveDate = s
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid date {s:?}")))?;
    if inclusive_end {
        let next = d
            .succ_opt()
            .ok_or_else(|| JobsError::Invalid(format!("date out of range {s:?}")))?;
        let next_ms = next
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| JobsError::Invalid(format!("invalid date {s:?}")))?
            .and_utc()
            .timestamp_millis();
        Ok(next_ms - 1)
    } else {
        let start_ms = d
            .and_hms_opt(0, 0, 0)
            .ok_or_else(|| JobsError::Invalid(format!("invalid date {s:?}")))?
            .and_utc()
            .timestamp_millis();
        Ok(start_ms)
    }
}

fn start_date_ms(s: &str) -> Result<i64> {
    parse_date_ms(s, false)
}

fn end_date_ms(s: &str) -> Result<i64> {
    parse_date_ms(s, true)
}

fn validate_market_overrides(market: &str, opts: &FactorEvalOverrides) -> Result<()> {
    let mut unsupported = Vec::new();
    if market == "crypto" {
        if opts.neutralize.is_some() {
            unsupported.push("neutralize");
        }
        if opts.decay.is_some() {
            unsupported.push("decay");
        }
        if opts.truncation.is_some() {
            unsupported.push("truncation");
        }
        if opts.booksize.is_some() {
            unsupported.push("booksize");
        }
        if opts.ic_horizon.is_some() {
            unsupported.push("ic_horizon");
        }
        if opts.min_list_days.is_some() {
            unsupported.push("min_list_days");
        }
        if opts.quantiles.is_some() {
            unsupported.push("quantiles");
        }
        if !unsupported.is_empty() {
            return Err(JobsError::Invalid(format!(
                "crypto factor evaluation does not support A-share override(s): {}",
                unsupported.join(", ")
            )));
        }
    } else {
        if opts.position_mode.is_some() {
            unsupported.push("position_mode");
        }
        if opts.fee_bps.is_some() {
            unsupported.push("fee_bps");
        }
        if opts.norm_window_bars.is_some() {
            unsupported.push("norm_window_bars");
        }
        if opts.z_max.is_some() {
            unsupported.push("z_max");
        }
        if !unsupported.is_empty() {
            return Err(JobsError::Invalid(format!(
                "{market} factor evaluation does not support crypto override(s): {}",
                unsupported.join(", ")
            )));
        }
    }
    Ok(())
}

fn has_conflicting_ts_overrides(
    opts: &FactorEvalOverrides,
    default_ts: &qsuite_factor_types::eval::TimeSeriesEvalConfig,
) -> bool {
    opts.position_mode
        .is_some_and(|m| m != default_ts.position_mode)
        || opts
            .fee_bps
            .is_some_and(|f| f64_bits(f) != f64_bits(default_ts.fee_bps))
        || opts.exec_price.is_some_and(|e| e != default_ts.exec_price)
        || opts
            .norm_window_bars
            .is_some_and(|w| w != default_ts.resolved_norm_window())
        || opts
            .z_max
            .is_some_and(|z| f64_bits(z) != f64_bits(default_ts.z_max))
}

fn range_factor_origin(source: FactorSource) -> MiningRangeFactorOrigin {
    match source {
        FactorSource::Llm => MiningRangeFactorOrigin::Llm,
        FactorSource::Gru => MiningRangeFactorOrigin::Gru,
        FactorSource::Gp => MiningRangeFactorOrigin::Gp,
        FactorSource::Manual => MiningRangeFactorOrigin::Manual,
    }
}

#[allow(clippy::type_complexity)]
fn decode_factor_eval_row(
    row: Option<(
        i64,
        Option<i64>,
        Option<i64>,
        i64,
        Option<i32>,
        String,
        Option<String>,
        String,
        String,
        Option<String>,
        Option<String>,
    )>,
) -> Result<Option<FactorEvalJobRecord>> {
    let Some((
        task_id,
        mining_range_id,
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
    let eval = report.as_ref().map(|r| {
        qsuite_factor_store::FactorEvalSummary::from_report(
            0,
            r,
            finished_at.clone().unwrap_or_else(|| created_at.clone()),
        )
    });
    Ok(Some(FactorEvalJobRecord {
        eval_id: format!("fe_{task_id}"),
        task_id,
        mining_range_id,
        study_id,
        factor_id,
        factor_name: spec.factor_name,
        segment_seq,
        status: eval_status_str(&status),
        created_at,
        finished_at,
        error,
        eval,
        report,
        ts_report,
    }))
}

fn load_factor_eval_row(
    conn: &rusqlite::Connection,
    study_id: i64,
    max_segment_seq: i32,
    task_id: i64,
) -> Result<Option<FactorEvalJobRecord>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.mining_range_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.study_id = ?2 AND e.segment_seq <= ?3
               AND COALESCE(json_extract(e.request_json, '$.kind'), '') NOT IN ('score_export', 'factor_corr', 'market_stats')",
            params![task_id, study_id, max_segment_seq],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                ))
            },
        )
        .optional()?;
    decode_factor_eval_row(row)
}

fn load_range_factor_eval_row(
    conn: &rusqlite::Connection,
    range_id: i64,
    task_id: i64,
) -> Result<Option<FactorEvalJobRecord>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.mining_range_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.mining_range_id = ?2",
            params![task_id, range_id],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                    r.get(6)?,
                    r.get(7)?,
                    r.get(8)?,
                    r.get(9)?,
                    r.get(10)?,
                ))
            },
        )
        .optional()?;
    decode_factor_eval_row(row)
}

impl JobManager {
    pub fn get_factor_eval(&self, target: &str, id: &str) -> Result<FactorEvalJobRecord> {
        let task_id = parse_eval_task_id(id).ok_or(JobsError::NotFound("factor evaluation"))?;
        let study = self.factor_store().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        load_factor_eval_row(&conn, study.id, study.current_segment_seq, task_id)?
            .ok_or(JobsError::NotFound("factor evaluation"))
    }

    pub fn get_range_factor_eval(
        &self,
        range_target: &str,
        id: &str,
    ) -> Result<FactorEvalJobRecord> {
        let task_id = parse_eval_task_id(id).ok_or(JobsError::NotFound("factor evaluation"))?;
        let range = self.factor_store().get_mining_range(range_target)?.range;
        let conn = self.db_pool().read();
        load_range_factor_eval_row(&conn, range.id, task_id)?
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

    pub async fn cancel_range_factor_eval(
        &self,
        range_target: String,
        id: String,
    ) -> Result<FactorEvalJobRecord> {
        self.blocking(move |m| {
            let task_id =
                parse_eval_task_id(&id).ok_or(JobsError::NotFound("factor evaluation"))?;
            let range = m.factor_store().get_mining_range(&range_target)?.range;
            {
                let conn = m.db_pool().read();
                if load_range_factor_eval_row(&conn, range.id, task_id)?.is_none() {
                    return Err(JobsError::NotFound("factor evaluation"));
                }
            }
            m.cancel_current(task_id)?;
            let conn = m.db_pool().read();
            load_range_factor_eval_row(&conn, range.id, task_id)?
                .ok_or(JobsError::NotFound("factor evaluation"))
        })
        .await
    }

    pub fn submit_range_factor_eval(
        &self,
        range_target: &str,
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        if input.backfill.is_some() {
            return Err(JobsError::Invalid(
                "backfill is only supported for study factor evaluations".into(),
            ));
        }
        if input.segment_seq.is_some() {
            return Err(JobsError::Invalid(
                "segment_seq is not supported for mining range factor evaluations".into(),
            ));
        }
        let store = self.factor_store();
        let range = store.get_mining_range(range_target)?.range;
        if range.status != MiningRangeStatus::Active {
            return Err(JobsError::Conflict(format!(
                "mining range {:?} is archived and read-only",
                range.name
            )));
        }
        let factor = store.get_global_factor(&input.factor)?;
        let factor_market: String = self.db_pool().read().query_row(
            "SELECT market FROM factors WHERE id = ?1",
            [factor.id],
            |r| r.get(0),
        )?;
        if factor_market != range.market {
            return Err(JobsError::Conflict(format!(
                "factor market {factor_market:?} does not match mining range market {:?}",
                range.market
            )));
        }
        if factor.kind != FactorKind::Expr && !input.params.is_empty() {
            return Err(JobsError::Invalid(format!(
                "{} factors do not support parameter overrides",
                factor.kind
            )));
        }
        let opts = input.overrides;
        validate_market_overrides(&range.market, &opts)?;
        let factor_id = factor.id;
        let factor_name = factor.name.unwrap_or_else(|| factor_id.to_string());
        let target_kind = factor.kind.to_string();
        let spec = if range.market == "crypto" {
            let interval: qsuite_core::BarInterval = range
                .bar_interval
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid bar_interval: {e}")))?;
            let start_time_ms = start_date_ms(&range.start_date)?;
            let end_time_ms = end_date_ms(&range.end_date)?;
            if start_time_ms > end_time_ms {
                return Err(JobsError::Invalid(format!(
                    "start_time_ms ({start_time_ms}) must not exceed end_time_ms ({end_time_ms})"
                )));
            }
            let default_exec_price: ExecPriceMode = range
                .exec_price
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid range exec_price: {e}")))?;
            let ts_config = qsuite_factor_types::eval::TimeSeriesEvalConfig {
                interval,
                start_time_ms,
                end_time_ms: Some(end_time_ms),
                fee_bps: range.fee_bps,
                exec_price: default_exec_price,
                param_overrides: input.params.clone().into_iter().collect(),
                ..qsuite_factor_types::eval::TimeSeriesEvalConfig::new(interval, start_time_ms)
            };
            if has_conflicting_ts_overrides(&opts, &ts_config) {
                return Err(JobsError::Conflict(
                    "crypto mining range forbids overriding exec_price, fee_bps, position_mode, norm_window_bars, or z_max"
                        .into(),
                ));
            }
            ts_config
                .validate()
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            FactorEvalTaskSpec {
                backfill: None,
                factor_name: factor_name.clone(),
                effective_params: input.params,
                eval_config: None,
                ts_config: Some(ts_config),
                instruments: vec![range.universe.clone()],
                include_series: input.include_series,
                register_in_range: input.register_in_range,
                stamp_watermark: input.stamp_watermark,
            }
        } else {
            if opts
                .neutralize
                .is_some_and(|m| m.to_string() != range.neutralize)
                || opts
                    .exec_price
                    .is_some_and(|m| m.to_string() != range.exec_price)
                || opts.min_list_days.is_some_and(|d| d != range.min_list_days)
            {
                return Err(JobsError::Conflict(
                    "mining range forbids overriding neutralize, exec_price, or min_list_days"
                        .into(),
                ));
            }
            let mut cfg = EvalConfig::new(
                range
                    .start_date
                    .parse()
                    .map_err(|e| JobsError::Invalid(format!("invalid range start_date: {e}")))?,
            );
            cfg.end = Some(
                range
                    .end_date
                    .parse()
                    .map_err(|e| JobsError::Invalid(format!("invalid range end_date: {e}")))?,
            );
            cfg.universe = range
                .universe
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid range universe: {e}")))?;
            cfg.benchmark = Some(
                range
                    .benchmark
                    .parse()
                    .map_err(|e| JobsError::Invalid(format!("invalid range benchmark: {e}")))?,
            );
            cfg.neutralize = Some(if range.neutralize == "none" {
                NeutralizeMode::None
            } else {
                range
                    .neutralize
                    .parse()
                    .map_err(|e| JobsError::Invalid(format!("invalid range neutralize: {e}")))?
            });
            cfg.exec_price = range
                .exec_price
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid range exec_price: {e}")))?;
            cfg.min_list_days = range.min_list_days;
            if let Some(d) = opts.decay {
                cfg.decay = d;
            }
            if let Some(t) = opts.truncation {
                cfg.truncation = t;
            }
            if let Some(b) = opts.booksize {
                cfg.booksize = b;
            }
            if let Some(h) = opts.ic_horizon {
                cfg.ic_horizon = h;
            }
            if let Some(q) = opts.quantiles {
                cfg.quantiles = q;
            }
            cfg.validate_mode()
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            FactorEvalTaskSpec {
                backfill: None,
                factor_name: factor_name.clone(),
                effective_params: input.params,
                eval_config: Some(cfg),
                ts_config: None,
                instruments: Vec::new(),
                include_series: input.include_series,
                register_in_range: input.register_in_range,
                stamp_watermark: input.stamp_watermark,
            }
        };
        let request_json = serde_json::to_string(&spec)?;
        let stamp = timestamp(Utc::now());
        let range_id = range.id;
        let task_id = self.db_pool().write_tx(|tx| {
            let task_id = TaskStore::create_task_in(
                tx,
                TaskKind::FactorEval,
                &format!("单因子评测 · {factor_name}"),
                None,
                TaskPriority::Normal,
                None,
                &stamp,
            )?;
            tx.execute(
                "INSERT INTO factor_eval_tasks(
                    task_id, mining_range_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                 ) VALUES (?1, ?2, NULL, NULL, ?3, ?4, ?5, ?6, ?6)",
                params![task_id, range_id, factor_id, target_kind, request_json, stamp],
            )?;
            Ok::<_, JobsError>(task_id)
        })?;
        self.wake_tasks();
        Ok(FactorEvalJobRecord {
            eval_id: format!("fe_{task_id}"),
            task_id,
            mining_range_id: Some(range_id),
            study_id: None,
            factor_id,
            factor_name,
            segment_seq: None,
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            eval: None,
            report: None,
            ts_report: None,
        })
    }

    pub fn submit_factor_eval(
        &self,
        target: &str,
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        self.submit_factor_eval_for_actor(&TaskActor::Admin, target, input)
    }

    pub fn submit_holdout_evals_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        role: Option<qsuite_factor_store::StudySignalRole>,
    ) -> Result<HoldoutEvalSubmitResult> {
        let store = self.factor_store();
        let study = store.resolve_study(Some(target))?;
        if study.status != StudyStatus::Active {
            return Err(JobsError::Conflict(format!(
                "study {} is {} and read-only",
                study.name, study.status
            )));
        }
        let holdout_seq = study
            .phase_segment_seq(PhaseKind::HoldoutAudit)
            .ok_or_else(|| JobsError::Invalid("该课题未启用样本外验收环节".into()))?;
        if study.current_segment_seq != holdout_seq {
            return Err(JobsError::Conflict("当前课题尚未进入样本外验收阶段".into()));
        }
        let include_models =
            role.is_none() || role == Some(qsuite_factor_store::StudySignalRole::Models);
        let include_factors =
            role.is_none() || role == Some(qsuite_factor_store::StudySignalRole::Factors);

        let mut segment_eval_task_id = None;
        let mut model_enqueued = 0usize;
        if include_models && study.phase_segment_seq(PhaseKind::FactorCombine).is_some() {
            let pending_lgbm = store
                .pending_lgbm_evaluations(study.id, holdout_seq)?
                .1
                .len();
            let pending_gru = store
                .pending_gru_evaluations(study.id, holdout_seq)?
                .1
                .len();
            let pending_models = pending_lgbm + pending_gru;
            if let Some(tid) = store.enqueue_study_segment_eval(study.id, holdout_seq)? {
                segment_eval_task_id = Some(tid);
                model_enqueued = pending_models;
                self.wake_tasks();
            }
        }

        let mut factor_eval_task_ids = Vec::new();
        if include_factors {
            let pending_factors = store.pending_accepted_single_factors(study.id, holdout_seq)?;
            let study_key = study.id.to_string();
            for factor in pending_factors {
                let job = self.submit_factor_eval_for_actor(
                    actor,
                    &study_key,
                    SubmitFactorEval {
                        factor: factor.id.to_string(),
                        segment_seq: Some(holdout_seq),
                        ..SubmitFactorEval::default()
                    },
                )?;
                factor_eval_task_ids.push(job.task_id);
            }
        }

        Ok(HoldoutEvalSubmitResult {
            study_id: study.id,
            segment_seq: holdout_seq,
            segment_eval_task_id,
            enqueued_count: model_enqueued + factor_eval_task_ids.len(),
            factor_eval_task_ids,
        })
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
        let factor_id = factor.id;
        let factor_name = factor.name.unwrap_or_else(|| factor_id.to_string());
        let target_kind = factor.kind.to_string();

        let spec = if study.market == "crypto" {
            if input.backfill.is_some() {
                return Err(JobsError::Invalid(
                    "backfill is not supported for crypto factor evaluations".into(),
                ));
            }
            if factor.kind != FactorKind::Expr && !input.params.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "{} factors do not support parameter overrides",
                    factor.kind
                )));
            }
            validate_market_overrides(&study.market, &input.overrides)?;
            let interval: qsuite_core::BarInterval = study
                .bar_interval
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid bar_interval: {e}")))?;
            let segment = study
                .segment(segment_seq)
                .ok_or_else(|| JobsError::Invalid("missing segment".into()))?;
            let start_time_ms = start_date_ms(&segment.start_date)?;
            let end_time_ms = segment.end_date.as_deref().map(end_date_ms).transpose()?;
            if let Some(end) = end_time_ms
                && start_time_ms > end
            {
                return Err(JobsError::Invalid(format!(
                    "start_time_ms ({start_time_ms}) must not exceed end_time_ms ({end})"
                )));
            }
            let default_exec_price: ExecPriceMode = study
                .exec_price
                .parse()
                .map_err(|e| JobsError::Invalid(format!("invalid study exec_price: {e}")))?;
            let default_ts = qsuite_factor_types::eval::TimeSeriesEvalConfig {
                interval,
                start_time_ms,
                end_time_ms,
                fee_bps: study.fee_bps,
                exec_price: default_exec_price,
                ..qsuite_factor_types::eval::TimeSeriesEvalConfig::new(interval, start_time_ms)
            };
            let opts = input.overrides;
            let (effective_params, ts_config) = if let Some(locked) =
                store.holdout_locked_eval_settings(study_id, factor_id, segment_seq)?
            {
                let locked_params = locked_param_map(&locked.param_overrides_json)?;
                if !input.params.is_empty() && input.params != locked_params {
                    return Err(JobsError::Conflict(format!(
                        "holdout_audit segment {segment_seq} forbids parameter overrides (locked to {})",
                        locked.param_overrides_json
                    )));
                }
                if has_conflicting_ts_overrides(&opts, &default_ts) {
                    return Err(JobsError::Conflict(format!(
                        "holdout_audit segment {segment_seq} forbids evaluation config overrides"
                    )));
                }
                let cfg = qsuite_factor_types::eval::TimeSeriesEvalConfig {
                    param_overrides: locked_params.clone().into_iter().collect(),
                    ..default_ts
                };
                (locked_params, cfg)
            } else {
                let cfg = qsuite_factor_types::eval::TimeSeriesEvalConfig {
                    position_mode: opts.position_mode.unwrap_or(default_ts.position_mode),
                    fee_bps: opts.fee_bps.unwrap_or(default_ts.fee_bps),
                    exec_price: opts.exec_price.unwrap_or(default_ts.exec_price),
                    norm_window_bars: opts.norm_window_bars.or(default_ts.norm_window_bars),
                    z_max: opts.z_max.unwrap_or(default_ts.z_max),
                    param_overrides: input.params.clone().into_iter().collect(),
                    ..default_ts
                };
                (input.params, cfg)
            };
            ts_config
                .validate()
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            FactorEvalTaskSpec {
                backfill: None,
                factor_name: factor_name.clone(),
                effective_params,
                eval_config: None,
                ts_config: Some(ts_config),
                instruments: vec![study.universe.clone()],
                include_series: input.include_series,
                register_in_range: false,
                stamp_watermark: false,
            }
        } else {
            validate_market_overrides(&study.market, &input.overrides)?;
            let mut defaults = qsuite_research::segment_template(&study, segment_seq)?;
            if let Some(target) = &input.backfill {
                let source = store.backfill_source(study_id, segment_seq, factor_id, target)?;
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
                    ..FactorEvalOverrides::default()
                };
            }
            if factor.kind != FactorKind::Expr && !input.params.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "{} factors do not support parameter overrides",
                    factor.kind
                )));
            }

            let opts = input.overrides;
            let (effective_params, eval_config) = if let Some(locked) =
                store.holdout_locked_eval_settings(study_id, factor_id, segment_seq)?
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

            FactorEvalTaskSpec {
                backfill: input.backfill,
                factor_name: factor_name.clone(),
                effective_params,
                eval_config: Some(eval_config),
                ts_config: None,
                instruments: Vec::new(),
                include_series: input.include_series,
                register_in_range: false,
                stamp_watermark: false,
            }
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
                "INSERT INTO factor_eval_tasks(
                    task_id, mining_range_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                 ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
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
            mining_range_id: None,
            study_id: Some(study_id),
            factor_id,
            factor_name,
            segment_seq: Some(segment_seq),
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            eval: None,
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
        let (mining_range_id, study_id, segment_seq, factor_id, request_json) = self
            .blocking(move |m| {
                let conn = m.db_pool().read();
                let (mining_range_id, study_id, segment_seq, factor_id, request_json): (
                    Option<i64>,
                    Option<i64>,
                    Option<i32>,
                    Option<i64>,
                    String,
                ) = conn
                    .query_row(
                        "SELECT mining_range_id, study_id, segment_seq, factor_id, request_json
                         FROM factor_eval_tasks WHERE task_id = ?",
                        [task_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                    )
                    .optional()?
                    .ok_or(JobsError::NotFound("factor evaluation"))?;
                Ok((
                    mining_range_id,
                    study_id,
                    segment_seq,
                    factor_id,
                    request_json,
                ))
            })
            .await?;
        let task_kind = serde_json::from_str::<serde_json::Value>(&request_json)
            .ok()
            .and_then(|v| v.get("kind").and_then(|k| k.as_str()).map(str::to_owned));
        match task_kind.as_deref() {
            Some("score_export") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                let seq =
                    segment_seq.ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                let fid =
                    factor_id.ok_or_else(|| JobsError::Invalid("missing factor_id".into()))?;
                return self
                    .run_factor_score_export(task_id, sid, seq, fid, request_json, ctx, shutdown)
                    .await;
            }
            Some("factor_corr") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                let seq =
                    segment_seq.ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                return self
                    .run_factor_corr(task_id, sid, seq, request_json, ctx, shutdown)
                    .await;
            }
            Some("market_stats") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                return self
                    .run_market_stats_export(task_id, sid, request_json, ctx, shutdown)
                    .await;
            }
            _ => {}
        }
        let factor_id = factor_id.ok_or_else(|| JobsError::Invalid("missing factor_id".into()))?;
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
                let factor = if mining_range_id.is_some() {
                    store.get_global_factor(&factor_id.to_string())?
                } else {
                    store.get_factor_in_study(study_id, &factor_id.to_string())?
                };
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
                        if let Some(range_id) = mining_range_id {
                            FactorStore::save_time_series_eval_in_range_in(
                                tx,
                                range_id,
                                &factor_id.to_string(),
                                &report,
                                spec.register_in_range,
                                MiningRangeFactorStatus::Accepted,
                                range_factor_origin(factor.source),
                                spec.stamp_watermark,
                            )?;
                        } else {
                            let sid = study_id
                                .ok_or_else(|| JobsError::Invalid("missing eval scope".into()))?;
                            FactorStore::save_time_series_eval_in_study_in(
                                tx,
                                sid,
                                segment_seq,
                                &factor_id.to_string(),
                                &report,
                            )?;
                        }
                        tx.execute(
                            "UPDATE factor_eval_tasks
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
                        let detail = if mining_range_id.is_some() {
                            store.get_global_factor_detail(&factor_id.to_string())?
                        } else {
                            store.get_factor_detail_in_study(study_id, &factor_id.to_string())?
                        };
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
                    FactorKind::Lgbm | FactorKind::Linear => {
                        let detail = if mining_range_id.is_some() {
                            store.get_global_factor_detail(&factor_id.to_string())?
                        } else {
                            store.get_factor_detail_in_study(study_id, &factor_id.to_string())?
                        };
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
                            ComputeRequest::EvalCombine(r) => ((r.blobs.len() as u64)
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
                            ComputeResponse::CombineEvaluated(out) => Ok(out.report),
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
                    if let Some(range_id) = mining_range_id {
                        FactorStore::save_factor_eval_in_range_in(
                            tx,
                            range_id,
                            &factor_id.to_string(),
                            &report,
                            spec.register_in_range,
                            MiningRangeFactorStatus::Accepted,
                            range_factor_origin(factor.source),
                            spec.stamp_watermark,
                        )?;
                    } else {
                        let sid = study_id
                            .ok_or_else(|| JobsError::Invalid("missing eval scope".into()))?;
                        let seq = segment_seq
                            .ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                        if let Some(target) = &spec.backfill {
                            FactorStore::backfill_research_in(
                                tx, sid, seq, factor_id, target, &report,
                            )?;
                        } else {
                            FactorStore::save_factor_eval_in_study_in(
                                tx,
                                sid,
                                Some(seq),
                                &factor_id.to_string(),
                                &report,
                            )?;
                        }
                    }
                    tx.execute(
                        "UPDATE factor_eval_tasks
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

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_factor_types::eval::TimeSeriesPositionMode;

    #[test]
    fn start_and_end_date_ms_semantics() {
        assert_eq!(
            start_date_ms("2024-12-31").unwrap(),
            chrono::DateTime::parse_from_rfc3339("2024-12-31T00:00:00.000Z")
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            end_date_ms("2024-12-31").unwrap(),
            chrono::DateTime::parse_from_rfc3339("2024-12-31T23:59:59.999Z")
                .unwrap()
                .timestamp_millis()
        );
        assert_eq!(
            end_date_ms("2024-02-29").unwrap(),
            chrono::DateTime::parse_from_rfc3339("2024-02-29T23:59:59.999Z")
                .unwrap()
                .timestamp_millis()
        );
        let exact = "2024-12-31T12:00:00Z";
        let expected = chrono::DateTime::parse_from_rfc3339(exact)
            .unwrap()
            .timestamp_millis();
        assert_eq!(start_date_ms(exact).unwrap(), expected);
        assert_eq!(end_date_ms(exact).unwrap(), expected);
        assert!(matches!(
            start_date_ms("not-a-date"),
            Err(JobsError::Invalid(_))
        ));
        assert!(matches!(
            end_date_ms("2024-13-01"),
            Err(JobsError::Invalid(_))
        ));
    }

    #[test]
    fn factor_eval_overrides_serde_backward_and_crypto_fields() {
        let legacy: FactorEvalOverrides = serde_json::from_str(r#"{"decay":3}"#).unwrap();
        assert_eq!(legacy.decay, Some(3));
        assert_eq!(legacy.position_mode, None);
        assert_eq!(legacy.fee_bps, None);
        assert_eq!(legacy.norm_window_bars, None);
        assert_eq!(legacy.z_max, None);

        let crypto: FactorEvalOverrides = serde_json::from_str(
            r#"{"position_mode":"long_only","fee_bps":7.5,"norm_window_bars":360,"z_max":2.5,"exec_price":"vwap"}"#,
        )
        .unwrap();
        assert_eq!(crypto.position_mode, Some(TimeSeriesPositionMode::LongOnly));
        assert_eq!(crypto.fee_bps, Some(7.5));
        assert_eq!(crypto.norm_window_bars, Some(360));
        assert_eq!(crypto.z_max, Some(2.5));
        assert_eq!(crypto.exec_price, Some(ExecPriceMode::Vwap));
    }
}
