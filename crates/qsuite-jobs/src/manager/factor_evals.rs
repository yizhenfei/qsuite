use super::*;
use crate::cluster::WorkloadId;
use qsuite_eval::{EvalConfig, ExecPriceMode, FactorEvalReport, NeutralizeMode};
use qsuite_factor_service::{BackfillTarget, FactorKind, MiningArenaStatus};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, EvalCryptoFactorRequest, EvalGruRequest, EvalGruResponse,
    EvalSingleFactorRequest, GruEvalTask, observe,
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
    pub mining_arena_id: Option<i64>,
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
    pub eval: Option<qsuite_factor_service::FactorEvalSummary>,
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
    pub ic_horizon: Option<RawIcHorizon>,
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

pub(super) fn locked_param_map(json_text: &str) -> Result<BTreeMap<String, String>> {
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
        mining_arena_id,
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
        qsuite_factor_service::FactorEvalSummary::from_report(
            0,
            r,
            finished_at.clone().unwrap_or_else(|| created_at.clone()),
        )
    });
    Ok(Some(FactorEvalJobRecord {
        eval_id: format!("fe_{task_id}"),
        task_id,
        mining_arena_id,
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
            "SELECT e.task_id, e.mining_arena_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.study_id = ?2 AND e.segment_seq <= ?3
               AND COALESCE(json_extract(e.request_json, '$.kind'), '') NOT IN ('score_export', 'factor_corr', 'market_stats', 'factor_cne5')",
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
    arena_id: i64,
    task_id: i64,
) -> Result<Option<FactorEvalJobRecord>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.mining_arena_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.mining_arena_id = ?2",
            params![task_id, arena_id],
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
        let study = self.factor_service().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        load_factor_eval_row(&conn, study.id, study.current_segment_seq, task_id)?
            .ok_or(JobsError::NotFound("factor evaluation"))
    }

    pub fn get_range_factor_eval(
        &self,
        arena_target: &str,
        id: &str,
    ) -> Result<FactorEvalJobRecord> {
        let task_id = parse_eval_task_id(id).ok_or(JobsError::NotFound("factor evaluation"))?;
        let range = self.factor_service().get_mining_arena(arena_target)?.arena;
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
            let study = m.factor_service().resolve_study(Some(&target))?;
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
        arena_target: String,
        id: String,
    ) -> Result<FactorEvalJobRecord> {
        self.blocking(move |m| {
            let task_id =
                parse_eval_task_id(&id).ok_or(JobsError::NotFound("factor evaluation"))?;
            let range = m.factor_service().get_mining_arena(&arena_target)?.arena;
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
        arena_target: &str,
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        let started = observe::now();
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
        let store = self.factor_service();
        let range = store.get_mining_arena(arena_target)?.arena;
        if range.status != MiningArenaStatus::Active {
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
            }
        } else {
            let explicit_horizon = opts
                .ic_horizon
                .as_ref()
                .map(RawIcHorizon::as_i64)
                .transpose()?;
            validate_arena_ic_horizon_override(&range, explicit_horizon)?;
            if opts
                .neutralize
                .is_some_and(|m| m.to_string() != range.neutralize)
                || opts
                    .exec_price
                    .is_some_and(|m| m.to_string() != range.exec_price)
                || opts.min_list_days.is_some_and(|d| d != range.min_list_days)
            {
                return Err(JobsError::Conflict(
                    "mining range forbids overriding neutralize, exec_price, min_list_days, or ic_horizon"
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
            cfg.fee_bps = qsuite_eval::normalize_fee_bps(range.fee_bps);
            cfg.min_list_days = range.min_list_days;
            cfg.ic_horizon = range.ic_horizon as usize;
            if let Some(d) = opts.decay {
                cfg.decay = d;
            }
            if let Some(t) = opts.truncation {
                cfg.truncation = t;
            }
            if let Some(b) = opts.booksize {
                cfg.booksize = b;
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
            }
        };
        let request_json = serde_json::to_string(&spec)?;
        let stamp = timestamp(Utc::now());
        let arena_id = range.id;
        let tx_start = observe::now();
        let task_id = self.db_pool().write_tx(|tx| {
            if matches!(factor.kind, FactorKind::Lgbm | FactorKind::Linear) {
                FactorService::require_combine_inputs_in(tx, factor_id)?;
            }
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
                    task_id, mining_arena_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                 ) VALUES (?1, ?2, NULL, NULL, ?3, ?4, ?5, ?6, ?6)",
                params![task_id, arena_id, factor_id, target_kind, request_json, stamp],
            )?;
            Ok::<_, JobsError>(task_id)
        })?;
        super::tasks::submitted(started, None, tx_start, [task_id]);
        self.wake_tasks();
        Ok(FactorEvalJobRecord {
            eval_id: format!("fe_{task_id}"),
            task_id,
            mining_arena_id: Some(arena_id),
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
        role: Option<qsuite_factor_service::StudySignalRole>,
    ) -> Result<HoldoutEvalSubmitResult> {
        let store = self.factor_service();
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
            role.is_none() || role == Some(qsuite_factor_service::StudySignalRole::Models);
        let include_factors =
            role.is_none() || role == Some(qsuite_factor_service::StudySignalRole::Factors);

        let mut prepared_factors = Vec::new();
        if include_factors {
            for factor in store.pending_accepted_single_factors(study.id, holdout_seq)? {
                prepared_factors.push(self.prepare_factor_eval_submission(
                    &store,
                    &study,
                    SubmitFactorEval {
                        factor: factor.id.to_string(),
                        segment_seq: Some(holdout_seq),
                        ..SubmitFactorEval::default()
                    },
                )?);
            }
        }
        self.commit_holdout_eval_submission(
            actor,
            study.id,
            holdout_seq,
            include_models,
            &prepared_factors,
        )
    }

    fn commit_holdout_eval_submission(
        &self,
        actor: &TaskActor,
        study_id: i64,
        holdout_seq: i32,
        include_models: bool,
        prepared_factors: &[PreparedFactorEval],
    ) -> Result<HoldoutEvalSubmitResult> {
        let stamp = timestamp(Utc::now());
        let tx_start = observe::now();
        let (segment_eval_task_id, model_enqueued, factor_eval_task_ids) =
            self.db_pool().write_tx(|tx| {
                let current = FactorService::resolve_study_in(tx, Some(&study_id.to_string()))?;
                if current.status != StudyStatus::Active {
                    return Err(JobsError::Conflict(format!(
                        "study {} is {} and read-only",
                        current.name, current.status
                    )));
                }
                if current.phase_segment_seq(PhaseKind::HoldoutAudit) != Some(holdout_seq)
                    || current.current_segment_seq != holdout_seq
                {
                    return Err(JobsError::Conflict("当前课题阶段已变更".into()));
                }
                let mut segment_eval_task_id = None;
                let mut model_enqueued = 0usize;
                if include_models
                    && let Some(tid) =
                        FactorService::enqueue_study_segment_eval_in(tx, current.id, holdout_seq)?
                {
                    let raw_ids: String = tx.query_row(
                        "SELECT factor_ids_json FROM study_segment_eval_tasks WHERE task_id = ?1",
                        [tid],
                        |r| r.get(0),
                    )?;
                    let ids: Vec<i64> = serde_json::from_str(&raw_ids)?;
                    segment_eval_task_id = Some(tid);
                    model_enqueued = ids.len();
                }
                let mut factor_eval_task_ids = Vec::with_capacity(prepared_factors.len());
                for prep in prepared_factors {
                    let already_active: bool = tx
                        .prepare_cached(
                            "SELECT 1 FROM factor_eval_tasks fe
                             INNER JOIN tasks tk ON tk.task_id = fe.task_id
                             WHERE fe.study_id = ?1 AND fe.segment_seq = ?2 AND fe.factor_id = ?3
                               AND COALESCE(json_extract(fe.request_json, '$.kind'), '') NOT IN ('score_export','factor_corr','market_stats','factor_cne5')
                               AND tk.status IN ('queued','running','pausing','paused','cancelling')",
                        )?
                        .exists(params![current.id, holdout_seq, prep.factor_id])?;
                    if !already_active {
                        factor_eval_task_ids.push(insert_factor_eval_task_in(
                            tx, actor, prep, &stamp,
                        )?);
                    }
                }
                Ok::<_, JobsError>((segment_eval_task_id, model_enqueued, factor_eval_task_ids))
            })?;
        super::tasks::submitted(None, None, tx_start, factor_eval_task_ids.iter().copied());
        if segment_eval_task_id.is_some() || !factor_eval_task_ids.is_empty() {
            self.wake_tasks();
        }
        Ok(HoldoutEvalSubmitResult {
            study_id,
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
        input: SubmitFactorEval,
    ) -> Result<FactorEvalJobRecord> {
        let started = observe::now();
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        let prep = self.prepare_factor_eval_submission(&store, &study, input)?;
        self.commit_factor_eval_submission(actor, prep, started)
    }

    fn commit_factor_eval_submission(
        &self,
        actor: &TaskActor,
        prep: PreparedFactorEval,
        started: Option<u64>,
    ) -> Result<FactorEvalJobRecord> {
        let stamp = timestamp(Utc::now());
        let tx_start = observe::now();
        let task_id = self.db_pool().write_tx(|tx| {
            let current = FactorService::resolve_study_in(tx, Some(&prep.study_id.to_string()))?;
            if current.status != StudyStatus::Active {
                return Err(JobsError::Conflict(format!(
                    "study {} is {} and read-only",
                    current.name, current.status
                )));
            }
            if prep.segment_seq != current.current_segment_seq {
                return Err(JobsError::Conflict(format!(
                    "segment {} is frozen or locked; current segment is {}",
                    prep.segment_seq, current.current_segment_seq
                )));
            }
            insert_factor_eval_task_in(tx, actor, &prep, &stamp)
        })?;
        super::tasks::submitted(started, None, tx_start, [task_id]);
        self.wake_tasks();
        Ok(FactorEvalJobRecord {
            eval_id: format!("fe_{task_id}"),
            task_id,
            mining_arena_id: None,
            study_id: Some(prep.study_id),
            factor_id: prep.factor_id,
            factor_name: prep.factor_name,
            segment_seq: Some(prep.segment_seq),
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            eval: None,
            report: None,
            ts_report: None,
        })
    }

    fn prepare_factor_eval_submission(
        &self,
        store: &FactorService,
        study: &StudyRecord,
        mut input: SubmitFactorEval,
    ) -> Result<PreparedFactorEval> {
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
            }
        } else {
            validate_market_overrides(&study.market, &input.overrides)?;
            let mut defaults = qsuite_research::segment_template(study, segment_seq)?;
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
                    ic_horizon: Some(RawIcHorizon::from_usize(
                        source.ic_horizon.try_into().map_err(|_| invalid())?,
                    )),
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
            let requested_ic_horizon = opts
                .ic_horizon
                .as_ref()
                .map(RawIcHorizon::as_positive_usize)
                .transpose()?;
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
                    || opts
                        .fee_bps
                        .is_some_and(|f| f64_bits(f) != f64_bits(study.fee_bps))
                    || opts.min_list_days.is_some_and(|d| d != study.min_list_days)
                    || opts.decay.is_some_and(|d| d != locked.decay)
                    || opts
                        .truncation
                        .is_some_and(|t| f64_bits(t) != f64_bits(locked.truncation))
                    || opts
                        .booksize
                        .is_some_and(|b| f64_bits(b) != f64_bits(locked.booksize))
                    || requested_ic_horizon.is_some_and(|h| h != locked.ic_horizon)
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
                    ic_horizon: requested_ic_horizon.unwrap_or(defaults.ic_horizon),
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
            }
        };
        let request_json = serde_json::to_string(&spec)?;
        Ok(PreparedFactorEval {
            study_id,
            segment_seq,
            factor_id,
            factor_name,
            target_kind,
            request_json,
        })
    }

    pub(super) async fn run_factor_eval(
        &self,
        task_id: i64,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<TaskOutcome> {
        let scope = qsuite_worker_proto::observe::Scope::task(task_id, ctx.task.run_epoch);
        scope.mark("eval_read_queue");
        let (mining_arena_id, study_id, segment_seq, factor_id, request_json) = self
            .blocking(move |m| {
                scope.mark("eval_read");
                let conn = m.db_pool().read();
                let (mining_arena_id, study_id, segment_seq, factor_id, request_json): (
                    Option<i64>,
                    Option<i64>,
                    Option<i32>,
                    Option<i64>,
                    String,
                ) = conn
                    .query_row(
                        "SELECT mining_arena_id, study_id, segment_seq, factor_id, request_json
                         FROM factor_eval_tasks WHERE task_id = ?",
                        [task_id],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                    )
                    .optional()?
                    .ok_or(JobsError::NotFound("factor evaluation"))?;
                Ok((
                    mining_arena_id,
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
            Some("factor_cne5") => {
                let (Some(sid), Some(seq), Some(fid)) = (study_id, segment_seq, factor_id) else {
                    return Err(JobsError::Invalid(
                        "missing CNE5 study, segment or factor".into(),
                    ));
                };
                return self
                    .run_factor_cne5((sid, seq, fid), &request_json, ctx, shutdown)
                    .await;
            }
            Some("score_export") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                let seq =
                    segment_seq.ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                let fid =
                    factor_id.ok_or_else(|| JobsError::Invalid("missing factor_id".into()))?;
                return self
                    .run_factor_score_export(task_id, sid, seq, fid, request_json, ctx, shutdown)
                    .await
                    .map(|()| TaskOutcome::Completed);
            }
            Some("factor_corr") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                let seq =
                    segment_seq.ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                return self
                    .run_factor_corr(task_id, sid, seq, request_json, ctx, shutdown)
                    .await
                    .map(|()| TaskOutcome::Completed);
            }
            Some("market_stats") => {
                let sid = study_id.ok_or_else(|| JobsError::Invalid("missing study_id".into()))?;
                return self
                    .run_market_stats_export(task_id, sid, request_json, ctx, shutdown)
                    .await
                    .map(|()| TaskOutcome::Completed);
            }
            _ => {}
        }
        let factor_id = factor_id.ok_or_else(|| JobsError::Invalid("missing factor_id".into()))?;
        let spec: FactorEvalTaskSpec = serde_json::from_str(&request_json)?;

        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        scope.mark("eval_queue");
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                scope.mark("construct");
                let store = m.factor_service();
                let factor = if mining_arena_id.is_some() {
                    store.get_global_factor(&factor_id.to_string())?
                } else {
                    store.get_factor_in_study(study_id, &factor_id.to_string())?
                };
                if let Some(ts_config) = spec.ts_config {
                    let expr_toml = factor.expr_toml.ok_or_else(|| {
                        JobsError::Invalid("expression factor missing expr_toml".into())
                    })?;
                    let req = ComputeRequest::EvalCryptoFactor(Box::new(EvalCryptoFactorRequest {
                        spec_toml: expr_toml,
                        params: spec.effective_params,
                        instruments: spec.instruments,
                        eval_config: ts_config,
                        include_series: spec.include_series,
                    }));
                    scope.mark("constructed");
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
                    scope.mark("serialize");
                    let report_json = serde_json::to_string(&report)?;
                    let stamp = timestamp(Utc::now());
                    let mut tx_span = scope.span("result_tx");
                    m.db_pool().write_tx(|tx| {
                        if let Some(arena_id) = mining_arena_id {
                            FactorService::save_time_series_eval_in_arena_in(
                                tx,
                                arena_id,
                                &factor_id.to_string(),
                                &report,
                            )?;
                        } else {
                            let sid = study_id
                                .ok_or_else(|| JobsError::Invalid("missing eval scope".into()))?;
                            FactorService::save_time_series_eval_in_study_in(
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
                    tx_span.status = "committed";
                    return Ok(());
                }
                let eval_config = spec
                    .eval_config
                    .ok_or_else(|| JobsError::Invalid("missing factor eval config".into()))?;
                let expected_fee_bps = eval_config.fee_bps;
                let request = build_factor_eval_request(
                    &store,
                    &m.layout().blobs_dir(),
                    &factor,
                    factor_id,
                    study_id,
                    segment_seq,
                    mining_arena_id,
                    eval_config,
                    spec.effective_params,
                    spec.include_series,
                )?;
                scope.mark("constructed");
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
                        scope.mark("eval_compute_return");
                        backend.report_supply_spec("factor_eval", fe_spec, 0, 0);
                        scope.mark("verify_report");
                        let report = match fe_res.map_err(|e| JobsError::External(e.to_string()))? {
                            ComputeResponse::SingleFactorEvaluated(out) => out.report,
                            ComputeResponse::CombineEvaluated(out) => out.report,
                            ComputeResponse::EvalGru(out) => match *out {
                                EvalGruResponse::Evaluated(report) => *report,
                                _ => {
                                    return Err(JobsError::External(
                                        "unexpected GRU evaluation response".into(),
                                    ));
                                }
                            },
                            _ => {
                                return Err(JobsError::External(
                                    "unexpected factor evaluation response".into(),
                                ));
                            }
                        };
                        qsuite_worker_proto::gate::verify_eval_report_fee_bps(
                            &report,
                            expected_fee_bps,
                        )
                        .map_err(|e| JobsError::External(e.to_string()))?;
                        Ok(report)
                    },
                )?;
                if !spec.include_series {
                    report.daily.clear();
                    report.ic_series.clear();
                }
                scope.mark("serialize");
                let report_json = serde_json::to_string(&report)?;
                let stamp = timestamp(Utc::now());
                let mut tx_span = scope.span("result_tx");
                m.db_pool().write_tx(|tx| {
                    if let Some(arena_id) = mining_arena_id {
                        let range =
                            FactorService::resolve_mining_arena_in(tx, &arena_id.to_string())?;
                        let is_legacy_horizon =
                            report.config.ic_horizon != range.ic_horizon as usize;
                        if is_legacy_horizon {
                            FactorService::save_legacy_factor_eval_in_arena_in(
                                tx,
                                arena_id,
                                &factor_id.to_string(),
                                &report,
                            )?;
                        } else {
                            FactorService::save_factor_eval_in_arena_in(
                                tx,
                                arena_id,
                                &factor_id.to_string(),
                                &report,
                            )?;
                        }
                    } else {
                        let sid = study_id
                            .ok_or_else(|| JobsError::Invalid("missing eval scope".into()))?;
                        let seq = segment_seq
                            .ok_or_else(|| JobsError::Invalid("missing segment_seq".into()))?;
                        if let Some(target) = &spec.backfill {
                            FactorService::backfill_research_in(
                                tx, sid, seq, factor_id, target, &report,
                            )?;
                        } else {
                            FactorService::save_factor_eval_in_study_in(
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
                tx_span.status = "committed";
                drop(tx_span);
                scope.mark("eval_save_return");
                Ok(())
            }
        });
        tokio::pin!(work);
        let result = tokio::select! {
            result = &mut work => {
                scope.mark("eval_save_resumed");
                result
            },
            _ = control_requested(&mut control) => {
                stop.store(true, Ordering::Release);
                cancel.send_replace(true);
                let _ = work.await;
                return Ok(TaskOutcome::Interrupted);
            }
            _ = shutdown_requested(shutdown) => {
                drain.store(true, Ordering::Release);
                stop.store(true, Ordering::Release);
                self.inner.cluster.changed();
                let _ = work.await;
                return Ok(TaskOutcome::Interrupted);
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(TaskOutcome::Interrupted);
        }
        result.map(|()| TaskOutcome::Completed)
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds segment-aware ComputeRequest for single-factor, combine, and GRU evaluations"
)]
fn build_factor_eval_request(
    store: &FactorService,
    blobs_dir: &std::path::Path,
    factor: &qsuite_factor_service::FactorRecord,
    factor_id: i64,
    study_id: Option<i64>,
    segment_seq: Option<i32>,
    mining_arena_id: Option<i64>,
    eval_config: EvalConfig,
    effective_params: BTreeMap<String, String>,
    include_series: bool,
) -> Result<ComputeRequest> {
    match factor.kind {
        FactorKind::Gru => {
            let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
            let source_spec = if let (Some(sid), Some(seq)) = (study_id, segment_seq) {
                store
                    .sync_export()
                    .get_factor_source_spec_for_study_segment(factor_id, sid, seq)?
            } else {
                store.sync_export().get_factor_source_spec(factor_id)?
            };
            let source =
                qsuite_worker_proto::pack_wire_factor_source(source_spec, blobs_dir, &mut builder)
                    .map_err(|e| JobsError::Invalid(e.to_string()))?;
            Ok(ComputeRequest::EvalGru(EvalGruRequest {
                eval: eval_config,
                fp: Default::default(),
                task: GruEvalTask::Evaluate(Box::new(source)),
                blobs: builder.into_bytes(),
            }))
        }
        FactorKind::Lgbm | FactorKind::Linear => {
            let source_spec = if let (Some(sid), Some(seq)) = (study_id, segment_seq) {
                store
                    .sync_export()
                    .get_factor_source_spec_for_study_segment(factor_id, sid, seq)?
            } else if mining_arena_id.is_some() {
                let detail = store.get_global_factor_detail(&factor_id.to_string())?;
                let lgbm_spec = detail
                    .lgbm_spec
                    .ok_or_else(|| JobsError::Invalid("missing LightGBM specification".into()))?;
                return Ok(qsuite_research::lgbm_eval_request(
                    lgbm_spec,
                    factor.expr_hash.clone(),
                    eval_config,
                    blobs_dir,
                )?);
            } else {
                store.sync_export().get_factor_source_spec(factor_id)?
            };
            let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
            let source =
                qsuite_worker_proto::pack_wire_factor_source(source_spec, blobs_dir, &mut builder)
                    .map_err(|e| JobsError::Invalid(e.to_string()))?;
            let qsuite_worker_proto::WireFactorSource::Combine {
                train_benchmark,
                train_min_list_days,
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                feature_neutralize,
                winsor_clip_sigma,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                leg_sources,
                model_sha256,
                model_blob,
                ..
            } = source
            else {
                return Err(JobsError::Invalid(
                    "expected Combine source specification".into(),
                ));
            };
            let to_wire = |expr_toml: String| qsuite_worker_proto::WireCombineInputFactor {
                id: None,
                name: String::new(),
                expr_toml,
            };
            Ok(ComputeRequest::EvalCombine(
                qsuite_worker_proto::EvalCombineRequest {
                    diagnose_cne5: false,
                    scope_parent: sampling
                        .as_ref()
                        .and_then(|s| s.scope_universe.as_ref())
                        .map(|_| (train_benchmark, train_min_list_days)),
                    segment_start: eval_config.start,
                    segment_end: eval_config.end,
                    eval_template: eval_config,
                    factor_expr_hash: factor.expr_hash.clone(),
                    model_kind,
                    preprocess,
                    sampling,
                    signal_ema_halflife,
                    post_neutralize,
                    feature_neutralize,
                    winsor_clip_sigma,
                    ts_norm_window,
                    ts_zscore_col_indices,
                    inputs: input_exprs.into_iter().map(to_wire).collect(),
                    extra_inputs: extra_exprs.into_iter().map(to_wire).collect(),
                    leg_sources,
                    fold_count: None,
                    model_sha256,
                    model_blob,
                    blobs: builder.into_bytes(),
                },
            ))
        }
        FactorKind::Expr => {
            let expr_toml = factor
                .expr_toml
                .clone()
                .ok_or_else(|| JobsError::Invalid("expression factor missing expr_toml".into()))?;
            Ok(ComputeRequest::EvalSingleFactor(Box::new(
                EvalSingleFactorRequest {
                    spec_toml: expr_toml,
                    params: effective_params,
                    eval_config,
                    include_series,
                },
            )))
        }
    }
}

struct PreparedFactorEval {
    study_id: i64,
    segment_seq: i32,
    factor_id: i64,
    factor_name: String,
    target_kind: String,
    request_json: String,
}

fn insert_factor_eval_task_in(
    tx: &rusqlite::Transaction<'_>,
    actor: &TaskActor,
    prep: &PreparedFactorEval,
    stamp: &str,
) -> Result<i64> {
    if matches!(prep.target_kind.as_str(), "lgbm" | "linear") {
        FactorService::require_combine_inputs_in(tx, prep.factor_id)?;
    }
    let task_id = TaskStore::create_task_with_submitter_in(
        tx,
        TaskKind::FactorEval,
        &format!("单因子评测 · {}", prep.factor_name),
        Some(prep.study_id),
        TaskPriority::Normal,
        None,
        actor.submitted_by(),
        stamp,
    )?;
    tx.execute(
        "INSERT INTO factor_eval_tasks(
            task_id, mining_arena_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
         ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
        params![
            task_id,
            prep.study_id,
            prep.segment_seq,
            prep.factor_id,
            prep.target_kind,
            prep.request_json,
            stamp
        ],
    )?;
    Ok(task_id)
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

    #[test]
    fn build_factor_eval_request_resolves_segment_gru_and_lgbm_continuation() {
        use qsuite_factor_service::{
            CreateStudyInput, HoldoutCombinePolicy, PhaseKind, SegmentCombineModelRecord,
            SegmentGruModelRecord, StudyPhaseBinding, StudySegmentInput,
        };
        use qsuite_factor_types::combine::CombineConfig;
        use qsuite_factor_types::gru::GruTrainConfig;
        use qsuite_storage::{PathSource, StorageLayout};

        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        let manager = JobManager::new(crate::JobsConfig::new(layout.clone())).unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "fe_seg_study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[
                    StudySegmentInput {
                        name: "s1".into(),
                        start_date: "2024-01-02".into(),
                        end_date: Some("2024-12-31".into()),
                    },
                    StudySegmentInput {
                        name: "s2".into(),
                        start_date: "2025-01-02".into(),
                        end_date: Some("2025-12-31".into()),
                    },
                ],
                phases: &[
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::FactorScreening,
                        segment_seq: 1,
                    },
                    StudyPhaseBinding {
                        phase_kind: PhaseKind::HoldoutAudit,
                        segment_seq: 2,
                    },
                ],
                ignore_discovery_watermark: false,
                holdout_policy: HoldoutCombinePolicy::RollingContinuation,
                set_default: true,
            })
            .unwrap();
        let blobs_dir = layout.blobs_dir();
        let g_base = qsuite_storage::blobs::put_blob(&blobs_dir, b"g1").unwrap();
        let g_seg2 = qsuite_storage::blobs::put_blob(&blobs_dir, b"g2").unwrap();
        let l_base = qsuite_storage::blobs::put_blob(&blobs_dir, b"l1").unwrap();
        let l_seg2 = qsuite_storage::blobs::put_blob(&blobs_dir, b"l2").unwrap();
        let g_cfg = serde_json::to_string(&GruTrainConfig::default()).unwrap();
        let l_cfg = serde_json::to_string(&CombineConfig::default()).unwrap();
        let (gru_id, lgbm_id) = (801_i64, 802_i64);
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'fe_gru', 'gru', NULL, 'fe_gru_h', NULL, NULL, 'gru', '2024-01-01', '2024-01-01')",
                    [gru_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-01-02', '2024-12-31', ?2, '[]', ?3, '[]', 2, NULL)",
                    rusqlite::params![gru_id, g_cfg, g_base],
                )?;
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'fe_lgbm', 'lgbm', NULL, 'fe_lgbm_h', NULL, NULL, 'combine', '2024-01-01', '2024-01-01')",
                    [lgbm_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, combine_config_json, input_factors_json, extra_factors_json, model_blob_sha256, folds_json, feature_importance_json, oos_predicted_cells)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-01-02', '2024-12-31', ?2, '[]', '[]', ?3, json_array(json_object('fold_index',0,'train_start','2024-12-31','train_end','2024-12-31',
                            'pred_start','2024-12-31','pred_end','2024-12-31','train_samples',0,'valid_samples',0,
                            'pred_samples',1,'iterations_run',0,'best_iteration',0)),'[]', 2)",
                    rusqlite::params![lgbm_id, l_cfg, l_base],
                )?;
                for fid in [gru_id, lgbm_id] {
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         VALUES(?1, ?2, 'accepted', 'seeded', '2024-01-01', '2024-01-01')",
                        rusqlite::params![study.id, fid],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let eval_cfg = EvalConfig::new("2025-01-02".parse().unwrap());
        let gru_rec = fstore
            .get_factor_in_study(Some(study.id), &gru_id.to_string())
            .unwrap();
        let lgbm_rec = fstore
            .get_factor_in_study(Some(study.id), &lgbm_id.to_string())
            .unwrap();

        // Missing continuation returns Conflict on seg 2.
        assert!(matches!(
            build_factor_eval_request(
                &fstore,
                &blobs_dir,
                &gru_rec,
                gru_id,
                Some(study.id),
                Some(2),
                None,
                eval_cfg.clone(),
                BTreeMap::new(),
                false,
            ),
            Err(JobsError::Conflict(_))
        ));

        fstore.advance_study(&study.id.to_string()).unwrap();
        fstore
            .save_segment_gru_model(&SegmentGruModelRecord {
                factor_id: gru_id,
                study_id: study.id,
                segment_seq: 2,
                extra_factors: vec![],
                model_blob_sha256: g_seg2.clone(),
                folds: vec![],
                oos_predicted_cells: 2,
                created_at: String::new(),
            })
            .unwrap();
        fstore
            .save_segment_combine_model(&SegmentCombineModelRecord {
                factor_id: lgbm_id,
                study_id: study.id,
                segment_seq: 2,
                input_factors: vec![],
                extra_factors: vec![],
                model_blob_sha256: l_seg2.clone(),
                folds: vec![],
                oos_predicted_cells: 2,
                created_at: String::new(),
            })
            .unwrap();

        let g_req = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &gru_rec,
            gru_id,
            Some(study.id),
            Some(2),
            None,
            eval_cfg.clone(),
            BTreeMap::new(),
            false,
        )
        .unwrap();
        match g_req {
            ComputeRequest::EvalGru(r) => match r.task {
                GruEvalTask::Evaluate(src) => match *src {
                    qsuite_worker_proto::WireFactorSource::Gru { model_sha256, .. } => {
                        assert_eq!(model_sha256, g_seg2);
                    }
                    _ => panic!("expected Gru"),
                },
                _ => panic!("expected Evaluate"),
            },
            _ => panic!("expected EvalGru"),
        }
        // Global (no study/segment) GRU path uses base spec.
        let g_global = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &gru_rec,
            gru_id,
            None,
            None,
            None,
            eval_cfg.clone(),
            BTreeMap::new(),
            false,
        )
        .unwrap();
        assert!(matches!(g_global, ComputeRequest::EvalGru(_)));

        let l_req = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &lgbm_rec,
            lgbm_id,
            Some(study.id),
            Some(2),
            None,
            eval_cfg.clone(),
            BTreeMap::new(),
            false,
        )
        .unwrap();
        match l_req {
            ComputeRequest::EvalCombine(r) => assert_eq!(r.model_sha256, l_seg2),
            _ => panic!("expected EvalCombine"),
        }

        // Global LGBM fallback path (also with Expr factor + arena scope).
        let l_global = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &lgbm_rec,
            lgbm_id,
            None,
            None,
            None,
            eval_cfg.clone(),
            BTreeMap::new(),
            false,
        );
        match l_global {
            Ok(ComputeRequest::EvalCombine(r)) => assert_eq!(r.model_sha256, l_base),
            other => panic!("expected Ok(EvalCombine) for global lgbm, got {other:?}"),
        }
        let l_arena = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &lgbm_rec,
            lgbm_id,
            None,
            None,
            Some(99),
            eval_cfg.clone(),
            BTreeMap::new(),
            false,
        );
        assert!(matches!(
            l_arena,
            Err(JobsError::Invalid(msg)) if msg == "missing LightGBM specification"
        ));
        let expr_id = 803_i64;
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'fe_expr', 'expr', '[steps]\noutput = ''close''', 'fe_expr_h', 'fe_expr_h', 'fe_expr_h', 'manual', '2024-01-01', '2024-01-01')",
                    [expr_id],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'manual', '2024-01-01', '2024-01-01')",
                    rusqlite::params![study.id, expr_id],
                )?;
                Ok(())
            })
            .unwrap();
        let expr_rec = fstore
            .get_factor_in_study(Some(study.id), &expr_id.to_string())
            .unwrap();
        let e_req = build_factor_eval_request(
            &fstore,
            &blobs_dir,
            &expr_rec,
            expr_id,
            Some(study.id),
            Some(1),
            None,
            eval_cfg,
            BTreeMap::new(),
            true,
        )
        .unwrap();
        assert!(matches!(e_req, ComputeRequest::EvalSingleFactor(_)));
    }

    #[test]
    fn cn_a_arena_factor_eval_inherits_fee_bps_and_backfill_rejects_fee_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_path_buf(), qsuite_storage::PathSource::Cli);
        let manager = TaskManager::new(crate::JobsConfig::new(layout)).unwrap();
        let fstore = manager.factor_service();
        let arena = fstore
            .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 12.0,
                name: "fe-arena-fee",
                description: "",
                start_date: "2024-01-02",
                end_date: "2024-06-28",
                universe: "all-stock",
                benchmark: "000300.SH",
                neutralize: "market",
                exec_price: "open",
                min_list_days: 0,
                ..Default::default()
            })
            .unwrap();
        let checked = qsuite_factor::check_factor(
            &qsuite_factor::FactorSpec::parse_toml("[steps]\noutput='close'").unwrap(),
        )
        .unwrap();
        let factor = match fstore
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: Some("fe_arena_expr"),
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &checked,
                    parents: &[],
                },
                origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        {
            qsuite_factor_service::CreateFactorOutcome::Created { factor }
            | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor,
        };
        let job = manager
            .submit_range_factor_eval(
                &arena.id.to_string(),
                SubmitFactorEval {
                    factor: factor.id.to_string(),
                    ..Default::default()
                },
            )
            .unwrap();
        let req_json: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [job.task_id],
                |r| r.get(0),
            )
            .unwrap();
        let spec: FactorEvalTaskSpec = serde_json::from_str(&req_json).unwrap();
        assert_eq!(spec.eval_config.unwrap().fee_bps, 12.0);

        let study = fstore
            .create_study(qsuite_factor_service::CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 15.0,
                name: "fe-backfill-fee-study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "market",
                exec_price: "open",
                segments: &[qsuite_factor_service::StudySegmentInput {
                    name: "Train".into(),
                    start_date: "2024-01-02".into(),
                    end_date: Some("2024-06-28".into()),
                }],
                phases: &[qsuite_factor_service::StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                }],
                ignore_discovery_watermark: true,
                holdout_policy: qsuite_factor_service::HoldoutCombinePolicy::default(),
                set_default: false,
            })
            .unwrap();
        fstore
            .attach_factor_to_study(
                study.id,
                factor.id,
                qsuite_factor_service::StudyFactorOrigin::Manual,
            )
            .unwrap();
        let eval_id: i64 = manager
            .db_pool()
            .write_tx(|tx| -> Result<i64> {
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'legacy_zero_fee_h','cn_a','1d',0.0,'2024-06-28','2024-01-02','2024-06-28',10,'all-stock','000300.SH',0,'market','open',0.08,0,10000000.0,1,'{}',10,0.0,0.0,0.0,0.0,0.0,0,0.5,10.0,20.0,0,0.0,0,0,'{\"yearly_breakdown\":[]}','2024-06-29T00:00:00Z')",
                    [factor.id],
                )?;
                let eid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                    rusqlite::params![study.id, factor.id, eid],
                )?;
                Ok(eid)
            })
            .unwrap();
        let backfill_job = manager
            .submit_factor_eval(
                &study.id.to_string(),
                SubmitFactorEval {
                    factor: factor.id.to_string(),
                    segment_seq: Some(1),
                    backfill: Some(BackfillTarget {
                        eval_id,
                        evaluated_at: "2024-06-29T00:00:00Z".into(),
                        eval_config_hash: "legacy_zero_fee_h".into(),
                    }),
                    ..Default::default()
                },
            )
            .expect("fee_bps backfill should succeed using study.fee_bps");
        let backfill_req_json: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [backfill_job.task_id],
                |r| r.get(0),
            )
            .unwrap();
        let backfill_spec: FactorEvalTaskSpec = serde_json::from_str(&backfill_req_json).unwrap();
        assert_eq!(backfill_spec.eval_config.unwrap().fee_bps, 15.0);

        // Universe mismatch on backfill must still return Conflict.
        let bad_universe_eval_id: i64 = manager
            .db_pool()
            .write_tx(|tx| -> Result<i64> {
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'legacy_bad_univ_h','cn_a','1d',15.0,'2024-06-28','2024-01-02','2024-06-28',10,'csi300','000300.SH',0,'market','open',0.08,0,10000000.0,1,'{}',10,0.0,0.0,0.0,0.0,0.0,0,0.5,10.0,20.0,0,0.0,0,0,'{\"yearly_breakdown\":[]}','2024-06-29T00:00:00Z')",
                    [factor.id],
                )?;
                let eid = tx.last_insert_rowid();
                tx.execute(
                    "UPDATE study_segment_evals SET eval_id=?1 WHERE study_id=?2 AND factor_id=?3 AND segment_seq=1",
                    rusqlite::params![eid, study.id, factor.id],
                )?;
                Ok(eid)
            })
            .unwrap();
        let err = manager
            .submit_factor_eval(
                &study.id.to_string(),
                SubmitFactorEval {
                    factor: factor.id.to_string(),
                    segment_seq: Some(1),
                    backfill: Some(BackfillTarget {
                        eval_id: bad_universe_eval_id,
                        evaluated_at: "2024-06-29T00:00:00Z".into(),
                        eval_config_hash: "legacy_bad_univ_h".into(),
                    }),
                    ..Default::default()
                },
            )
            .unwrap_err();
        assert!(
            matches!(err, JobsError::Conflict(ref msg) if msg.contains("universe")),
            "expected universe backfill conflict, got {err:?}"
        );
    }

    #[test]
    fn factor_eval_and_holdout_eval_enqueue_atomically_reject_toctou_seal_and_advance() {
        use qsuite_factor_service::{
            CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding,
            StudySegmentInput, UpdateStudyInput,
        };
        use qsuite_storage::{PathSource, StorageLayout};
        use std::sync::{Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        let mut cfg = crate::JobsConfig::new(layout);
        cfg.worker.local_enabled = false;
        let manager = JobManager::new(cfg).unwrap();
        manager.disable_auto_dispatch();
        let fstore = manager.factor_service();
        let segments = [
            StudySegmentInput {
                name: "s1".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-06-28".into()),
            },
            StudySegmentInput {
                name: "s2".into(),
                start_date: "2024-07-01".into(),
                end_date: Some("2024-12-31".into()),
            },
        ];
        let phases = [
            StudyPhaseBinding {
                phase_kind: PhaseKind::FactorScreening,
                segment_seq: 1,
            },
            StudyPhaseBinding {
                phase_kind: PhaseKind::HoldoutAudit,
                segment_seq: 2,
            },
        ];
        let mk_study = |name: &str| {
            fstore
                .create_study(CreateStudyInput {
                    market: "cn_a",
                    bar_interval: "1d",
                    fee_bps: 0.0,
                    name,
                    description: "",
                    universe: "all-stock",
                    benchmark: "000300.SH",
                    min_list_days: 0,
                    neutralize: "none",
                    exec_price: "open",
                    segments: &segments,
                    phases: &phases,
                    ignore_discovery_watermark: true,
                    holdout_policy: HoldoutCombinePolicy::RollingContinuation,
                    set_default: false,
                })
                .unwrap()
        };
        let attach_expr_and_lgbm = |study_id: i64, expr_id: i64, lgbm_id: i64| {
            manager
                .db_pool()
                .write_tx(|tx| -> Result<()> {
                    tx.execute(
                        "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                         VALUES(?1, 'cn_a', ?2, 'expr', '[steps]\noutput = ''close''', ?3, ?3, ?3, 'manual', '2024-01-01', '2024-01-01')",
                        rusqlite::params![expr_id, format!("toctou_e_{expr_id}"), format!("toctou_eh_{expr_id}")],
                    )?;
                    tx.execute(
                        "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                         VALUES(?1, 'cn_a', ?2, 'lgbm', NULL, ?3, NULL, NULL, 'combine', '2024-01-01', '2024-01-01')",
                        rusqlite::params![lgbm_id, format!("toctou_l_{lgbm_id}"), format!("toctou_lh_{lgbm_id}")],
                    )?;
                    for fid in [expr_id, lgbm_id] {
                        tx.execute(
                            "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                             VALUES(?1, ?2, 'accepted', 'manual', '2024-01-01', '2024-01-01')",
                            rusqlite::params![study_id, fid],
                        )?;
                    }
                    Ok(())
                })
                .unwrap();
        };
        let count_write_tasks = |study_id: i64| -> (i64, i64, i64) {
            let conn = manager.db_pool().read();
            let tasks: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM tasks WHERE study_id = ?1",
                    [study_id],
                    |r| r.get(0),
                )
                .unwrap();
            let fe: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM factor_eval_tasks WHERE study_id = ?1",
                    [study_id],
                    |r| r.get(0),
                )
                .unwrap();
            let se: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM study_segment_eval_tasks WHERE study_id = ?1",
                    [study_id],
                    |r| r.get(0),
                )
                .unwrap();
            (tasks, fe, se)
        };

        // 1. Deterministic TOCTOU for factor-evals: prepare while active -> advance segment OR void study -> commit fails 409 with zero rows!
        let s_fe = mk_study("toctou_fe");
        attach_expr_and_lgbm(s_fe.id, 9101, 9102);
        let prep_seg1 = manager
            .prepare_factor_eval_submission(
                &fstore,
                &s_fe,
                SubmitFactorEval {
                    factor: "9101".into(),
                    segment_seq: Some(1),
                    ..SubmitFactorEval::default()
                },
            )
            .unwrap();
        // Advance study to segment 2 before commit -> Conflict, zero new writes (advance_study auto-enqueues only the model SegmentEval).
        fstore.advance_study(&s_fe.id.to_string()).unwrap();
        let before_fe_commit = count_write_tasks(s_fe.id);
        let err_adv = manager
            .commit_factor_eval_submission(&TaskActor::Admin, prep_seg1, None)
            .unwrap_err();
        assert!(matches!(err_adv, JobsError::Conflict(_)), "{err_adv}");
        assert_eq!(count_write_tasks(s_fe.id), before_fe_commit);

        // Prepare on seg 2 while active, then seal study to Completed before commit -> Conflict, zero new writes.
        let s_fe_seg2 = fstore.resolve_study(Some(&s_fe.id.to_string())).unwrap();
        let prep_seg2 = manager
            .prepare_factor_eval_submission(
                &fstore,
                &s_fe_seg2,
                SubmitFactorEval {
                    factor: "9101".into(),
                    segment_seq: Some(2),
                    ..SubmitFactorEval::default()
                },
            )
            .unwrap();
        fstore
            .update_study(
                &s_fe.id.to_string(),
                UpdateStudyInput {
                    status: Some(StudyStatus::Completed),
                    ..Default::default()
                },
            )
            .unwrap();
        let err_seal = manager
            .commit_factor_eval_submission(&TaskActor::Admin, prep_seg2, None)
            .unwrap_err();
        assert!(matches!(err_seal, JobsError::Conflict(_)), "{err_seal}");
        assert_eq!(count_write_tasks(s_fe.id), before_fe_commit);

        // 2. Deterministic TOCTOU + happy path + dedup for holdout-evals.
        let s_ho = mk_study("toctou_holdout");
        fstore.advance_study(&s_ho.id.to_string()).unwrap();
        attach_expr_and_lgbm(s_ho.id, 9103, 9104);
        let s_ho_seg2 = fstore.resolve_study(Some(&s_ho.id.to_string())).unwrap();
        let prep_ho = manager
            .prepare_factor_eval_submission(
                &fstore,
                &s_ho_seg2,
                SubmitFactorEval {
                    factor: "9103".into(),
                    segment_seq: Some(2),
                    ..SubmitFactorEval::default()
                },
            )
            .unwrap();
        // Wrong holdout_seq inside commit_holdout_eval_submission -> Conflict ("当前课题阶段已变更").
        let err_phase = manager
            .commit_holdout_eval_submission(&TaskActor::Admin, s_ho.id, 1, true, &[prep_ho])
            .unwrap_err();
        assert!(matches!(err_phase, JobsError::Conflict(_)), "{err_phase}");
        assert_eq!(count_write_tasks(s_ho.id), (0, 0, 0));

        // Happy path via submit_holdout_evals_for_actor enqueues both model segment_eval + single factor eval.
        let ok_ho = manager
            .submit_holdout_evals_for_actor(&TaskActor::Admin, &s_ho.id.to_string(), None)
            .unwrap();
        assert!(ok_ho.segment_eval_task_id.is_some());
        assert_eq!(ok_ho.factor_eval_task_ids.len(), 1);
        assert_eq!(ok_ho.enqueued_count, 2);
        assert_eq!(count_write_tasks(s_ho.id), (2, 1, 1));
        // Second call deduplicates active factor eval inside the write_tx (no duplicate factor_eval_tasks row).
        let dedup_ho = manager
            .submit_holdout_evals_for_actor(&TaskActor::Admin, &s_ho.id.to_string(), None)
            .unwrap();
        assert!(dedup_ho.factor_eval_task_ids.is_empty());
        assert_eq!(count_write_tasks(s_ho.id), (2, 1, 1));

        // Now prepare another holdout study, seal it to Completed BEFORE commit_holdout_eval_submission -> 409 & zero rows!
        let s_ho_closed = mk_study("toctou_holdout_closed");
        fstore.advance_study(&s_ho_closed.id.to_string()).unwrap();
        attach_expr_and_lgbm(s_ho_closed.id, 9105, 9106);
        let s_hc_seg2 = fstore
            .resolve_study(Some(&s_ho_closed.id.to_string()))
            .unwrap();
        let prep_hc = manager
            .prepare_factor_eval_submission(
                &fstore,
                &s_hc_seg2,
                SubmitFactorEval {
                    factor: "9105".into(),
                    segment_seq: Some(2),
                    ..SubmitFactorEval::default()
                },
            )
            .unwrap();
        fstore
            .update_study(
                &s_ho_closed.id.to_string(),
                UpdateStudyInput {
                    status: Some(StudyStatus::Completed),
                    ..Default::default()
                },
            )
            .unwrap();
        let err_hc = manager
            .commit_holdout_eval_submission(&TaskActor::Admin, s_ho_closed.id, 2, true, &[prep_hc])
            .unwrap_err();
        assert!(matches!(err_hc, JobsError::Conflict(_)), "{err_hc}");
        assert_eq!(count_write_tasks(s_ho_closed.id), (0, 0, 0));

        // 3. Multi-threaded race: concurrent seal vs submit_factor_eval_for_actor + submit_holdout_evals_for_actor.
        // After sealing completes, ZERO active ('queued'/'running') tasks may survive for the closed study.
        for round in 0..4 {
            let s_race = mk_study(&format!("toctou_race_{round}"));
            let expr_id = 9200 + round * 2;
            let lgbm_id = expr_id + 1;
            attach_expr_and_lgbm(s_race.id, expr_id, lgbm_id);
            fstore.advance_study(&s_race.id.to_string()).unwrap();
            let barrier = Arc::new(Barrier::new(3));
            let sid_str = s_race.id.to_string();
            let t_seal = {
                let m = manager.clone();
                let b = barrier.clone();
                let target = sid_str.clone();
                std::thread::spawn(move || {
                    b.wait();
                    m.factor_service()
                        .update_study(
                            &target,
                            UpdateStudyInput {
                                status: Some(StudyStatus::Completed),
                                ..Default::default()
                            },
                        )
                        .unwrap();
                })
            };
            let t_fe = {
                let m = manager.clone();
                let b = barrier.clone();
                let target = sid_str.clone();
                std::thread::spawn(move || {
                    b.wait();
                    let _ = m.submit_factor_eval_for_actor(
                        &TaskActor::Admin,
                        &target,
                        SubmitFactorEval {
                            factor: expr_id.to_string(),
                            segment_seq: Some(2),
                            ..SubmitFactorEval::default()
                        },
                    );
                })
            };
            let t_ho = {
                let m = manager.clone();
                let b = barrier.clone();
                let target = sid_str.clone();
                std::thread::spawn(move || {
                    b.wait();
                    let _ = m.submit_holdout_evals_for_actor(&TaskActor::Admin, &target, None);
                })
            };
            t_seal.join().unwrap();
            t_fe.join().unwrap();
            t_ho.join().unwrap();
            let surviving_active: i64 = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT COUNT(*) FROM tasks
                     WHERE study_id = ?1 AND status IN ('queued','running','pausing','paused','cancelling')",
                    [s_race.id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                surviving_active, 0,
                "round {round}: sealed study must have zero surviving active tasks"
            );
        }
    }
}
