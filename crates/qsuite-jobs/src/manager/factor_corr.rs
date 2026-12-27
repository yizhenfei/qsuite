use super::{factor_score_exports::parse_iso_date, *};
use crate::cluster::WorkloadId;
use qsuite_eval::{EvalConfig, FingerprintConfig};
use qsuite_factor_service::{FactorDetail, FactorKind, FactorSetStatus};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
use qsuite_worker_proto::{
    BlobRef, ComputeRequest, ComputeResponse, EvalGruRequest, EvalGruResponse, GruEvalTask,
    SignedCorrPair, WireFactorSource,
};
use rusqlite::{OptionalExtension, params};
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

const FACTOR_CORR_KIND: &str = "factor_corr";
const MAX_CORR_FACTORS: usize = 200;
const BLOCK_MAX_SOURCES: usize = 16;
const BLOCK_MAX_BLOB_BYTES: usize = 24 * 1024 * 1024;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitFactorCorr {
    pub factor_ids: Vec<i64>,
    pub segment_seq: Option<i32>,
    pub against_set_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorCorrNeighbor {
    pub factor_id: i64,
    pub factor_name: String,
    pub nearest_factor_id: Option<i64>,
    pub nearest_factor_name: Option<String>,
    pub max_abs_corr: Option<f64>,
    pub mean_rank_corr: Option<f64>,
    pub overlap_days: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorCorrResult {
    pub mode: String,
    pub segment_seq: i32,
    pub date_range: [String; 2],
    pub factor_ids: Vec<i64>,
    pub factor_names: Vec<String>,
    pub against_set_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub corr: Option<Vec<Vec<Option<f64>>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overlap_days: Option<Vec<Vec<usize>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub neighbors: Option<Vec<FactorCorrNeighbor>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FactorCorrRecord {
    pub corr_id: String,
    pub task_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub against_set_id: Option<i64>,
    pub factor_ids: Vec<i64>,
    pub status: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    pub result: Option<FactorCorrResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FactorCorrSpec {
    kind: String,
    eval_config: EvalConfig,
    date_range: [String; 2],
    factor_ids: Vec<i64>,
    factor_names: Vec<String>,
    factor_hashes: BTreeMap<i64, String>,
    against_set_id: Option<i64>,
    target_ids: Vec<i64>,
    target_names: Vec<String>,
}

fn parse_corr_task_id(id: &str) -> Option<i64> {
    let raw = id.strip_prefix("fc_").unwrap_or(id);
    raw.parse::<i64>().ok().filter(|&n| n > 0)
}

fn corr_status_str(task_status: &str) -> String {
    match task_status {
        "completed" => "succeeded".to_owned(),
        other => other.to_owned(),
    }
}

fn factor_display_name(detail: &FactorDetail) -> String {
    detail
        .factor
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| detail.factor.id.to_string(), str::to_owned)
}

fn validate_factor_ids(ids: &[i64]) -> Result<()> {
    if ids.is_empty() || ids.len() > MAX_CORR_FACTORS {
        return Err(JobsError::Invalid(format!(
            "factor_ids must contain between 1 and {MAX_CORR_FACTORS} factors"
        )));
    }
    let mut seen = HashSet::with_capacity(ids.len());
    for &id in ids {
        if id <= 0 {
            return Err(JobsError::Invalid(
                "factor_ids must contain positive integers".into(),
            ));
        }
        if !seen.insert(id) {
            return Err(JobsError::Invalid(format!(
                "duplicate factor id {id} in factor_ids"
            )));
        }
    }
    Ok(())
}

fn validate_model_bounds(
    detail: &FactorDetail,
    segment_seq: i32,
    seg_max: TradeDate,
) -> Result<()> {
    match detail.factor.kind {
        FactorKind::Expr => Ok(()),
        FactorKind::Lgbm | FactorKind::Linear => {
            let spec = detail
                .lgbm_spec
                .as_ref()
                .ok_or_else(|| JobsError::Invalid("missing LightGBM specification".into()))?;
            let train_end = parse_iso_date("lgbm.train_end_date", &spec.train_end_date)?;
            if spec.folds.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "LightGBM factor #{} has no verifiable folds",
                    detail.factor.id
                )));
            }
            if train_end > seg_max {
                return Err(JobsError::Conflict(format!(
                    "LightGBM factor #{} trained through {train_end}, exceeding segment {segment_seq} end {seg_max}",
                    detail.factor.id
                )));
            }
            for fold in &spec.folds {
                if fold.train_end > seg_max || fold.valid_end.is_some_and(|d| d > seg_max) {
                    return Err(JobsError::Conflict(format!(
                        "LightGBM factor #{} fold {} exceeds segment {segment_seq} end {seg_max}",
                        detail.factor.id, fold.fold_index
                    )));
                }
            }
            Ok(())
        }
        FactorKind::Gru => {
            let spec = detail
                .gru_spec
                .as_ref()
                .ok_or_else(|| JobsError::Invalid("missing GRU specification".into()))?;
            let train_end = parse_iso_date("gru.train_end_date", &spec.train_end_date)?;
            if spec.folds.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "GRU factor #{} has no verifiable folds",
                    detail.factor.id
                )));
            }
            if train_end > seg_max {
                return Err(JobsError::Conflict(format!(
                    "GRU factor #{} trained through {train_end}, exceeding segment {segment_seq} end {seg_max}",
                    detail.factor.id
                )));
            }
            for fold in &spec.folds {
                if fold.train_end > seg_max || fold.valid_end.is_some_and(|d| d > seg_max) {
                    return Err(JobsError::Conflict(format!(
                        "GRU factor #{} fold {} exceeds segment {segment_seq} end {seg_max}",
                        detail.factor.id, fold.fold_index
                    )));
                }
            }
            Ok(())
        }
    }
}

fn load_corr_row(
    conn: &rusqlite::Connection,
    study_id: i64,
    max_segment_seq: i32,
    task_id: i64,
) -> Result<Option<FactorCorrRecord>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.study_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1
               AND e.study_id = ?2
               AND e.segment_seq <= ?3
               AND json_extract(e.request_json, '$.kind') = ?4",
            params![task_id, study_id, max_segment_seq, FACTOR_CORR_KIND],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i32>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((
        task_id,
        study_id,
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
    let spec: FactorCorrSpec = serde_json::from_str(&request_json)?;
    let result = result_summary_json
        .as_deref()
        .map(serde_json::from_str::<FactorCorrResult>)
        .transpose()?;
    Ok(Some(FactorCorrRecord {
        corr_id: format!("fc_{task_id}"),
        task_id,
        study_id,
        segment_seq,
        against_set_id: spec.against_set_id,
        factor_ids: spec.factor_ids,
        status: corr_status_str(&status),
        created_at,
        finished_at,
        error,
        result,
    }))
}

type CorrBlock = (Vec<(i64, WireFactorSource)>, Vec<u8>);

fn pack_blocks(
    ids: &[i64],
    specs: &std::collections::BTreeMap<i64, qsuite_factor_types::FactorSourceSpec>,
    blobs_dir: &Path,
) -> Result<Vec<CorrBlock>> {
    let mut blocks = Vec::new();
    let mut cur_sources: Vec<(i64, WireFactorSource)> = Vec::new();
    let mut cur_builder =
        qsuite_worker_proto::BlobAttachmentBuilder::with_max_bytes(BLOCK_MAX_BLOB_BYTES);
    for &id in ids {
        let spec = specs
            .get(&id)
            .ok_or_else(|| JobsError::Invalid(format!("missing factor source spec #{id}")))?;
        let mut tmp_builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
        let probe =
            qsuite_worker_proto::pack_wire_factor_source(spec.clone(), blobs_dir, &mut tmp_builder)
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
        let projected_bytes = cur_builder.len().saturating_add(tmp_builder.len());
        if !cur_sources.is_empty()
            && (cur_sources.len() >= BLOCK_MAX_SOURCES || projected_bytes > BLOCK_MAX_BLOB_BYTES)
        {
            blocks.push((
                std::mem::take(&mut cur_sources),
                std::mem::take(&mut cur_builder).into_bytes(),
            ));
        }
        let source = if cur_sources.is_empty() {
            cur_builder = tmp_builder;
            probe
        } else {
            qsuite_worker_proto::pack_wire_factor_source(spec.clone(), blobs_dir, &mut cur_builder)
                .map_err(|e| JobsError::Invalid(e.to_string()))?
        };
        cur_sources.push((id, source));
    }
    if !cur_sources.is_empty() {
        blocks.push((cur_sources, cur_builder.into_bytes()));
    }
    Ok(blocks)
}

fn rebase_source_blobs(
    sources: &[(i64, WireFactorSource)],
    src_blobs: &[u8],
    dst_blobs: &mut Vec<u8>,
    dst_index: &mut HashMap<String, BlobRef>,
) -> Result<Vec<(i64, WireFactorSource)>> {
    let mut out = Vec::with_capacity(sources.len());
    for (id, source) in sources {
        let cloned = match source {
            WireFactorSource::Expr { expr_toml } => WireFactorSource::Expr {
                expr_toml: expr_toml.clone(),
            },
            WireFactorSource::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                model_sha256,
                model_blob,
            } => {
                let bytes = model_blob
                    .bytes(src_blobs)
                    .map_err(|e| JobsError::Invalid(e.to_string()))?;
                let new_ref = qsuite_worker_proto::attach_dedup_blob(
                    dst_blobs,
                    dst_index,
                    model_sha256,
                    bytes,
                )
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
                WireFactorSource::Combine {
                    model_kind: *model_kind,
                    preprocess: *preprocess,
                    sampling: sampling.clone(),
                    signal_ema_halflife: *signal_ema_halflife,
                    post_neutralize: post_neutralize.clone(),
                    winsor_clip_sigma: *winsor_clip_sigma,
                    train_universe: train_universe.clone(),
                    train_benchmark: *train_benchmark,
                    train_min_list_days: *train_min_list_days,
                    input_exprs: input_exprs.clone(),
                    extra_exprs: extra_exprs.clone(),
                    ts_norm_window: *ts_norm_window,
                    ts_zscore_col_indices: ts_zscore_col_indices.clone(),
                    model_sha256: model_sha256.clone(),
                    model_blob: new_ref,
                }
            }
            WireFactorSource::Gru {
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
                model_blob,
            } => {
                let bytes = model_blob
                    .bytes(src_blobs)
                    .map_err(|e| JobsError::Invalid(e.to_string()))?;
                let new_ref = qsuite_worker_proto::attach_dedup_blob(
                    dst_blobs,
                    dst_index,
                    model_sha256,
                    bytes,
                )
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
                WireFactorSource::Gru {
                    spec_hash: spec_hash.clone(),
                    train_universe: train_universe.clone(),
                    train_benchmark: *train_benchmark,
                    train_min_list_days: *train_min_list_days,
                    gru_config: gru_config.clone(),
                    extra_factors: extra_factors.clone(),
                    model_sha256: model_sha256.clone(),
                    model_blob: new_ref,
                }
            }
        };
        out.push((*id, cloned));
    }
    Ok(out)
}

fn pair_key(a: i64, b: i64) -> (i64, i64) {
    (a.min(b), a.max(b))
}

fn combine_block_pair(
    q_src: &[(i64, WireFactorSource)],
    q_blobs: &[u8],
    t_src: &[(i64, WireFactorSource)],
    t_blobs: &[u8],
) -> Result<CorrBlock> {
    let mut combined = q_blobs.to_vec();
    let mut idx = HashMap::new();
    for (_, s) in q_src {
        match s {
            WireFactorSource::Combine {
                model_sha256,
                model_blob,
                ..
            }
            | WireFactorSource::Gru {
                model_sha256,
                model_blob,
                ..
            } => {
                idx.entry(model_sha256.clone()).or_insert(*model_blob);
            }
            WireFactorSource::Expr { .. } => {}
        }
    }
    let rebased_t = rebase_source_blobs(t_src, t_blobs, &mut combined, &mut idx)?;
    Ok((rebased_t, combined))
}

impl JobManager {
    pub fn submit_factor_corr(
        &self,
        target: &str,
        input: SubmitFactorCorr,
    ) -> Result<FactorCorrRecord> {
        self.submit_factor_corr_for_actor(&TaskActor::Admin, target, input)
    }

    pub fn submit_factor_corr_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        input: SubmitFactorCorr,
    ) -> Result<FactorCorrRecord> {
        validate_factor_ids(&input.factor_ids)?;
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        if study.status == StudyStatus::Voided {
            return Err(JobsError::Conflict(format!(
                "study {} is voided and read-only",
                study.name
            )));
        }
        let segment_seq = input.segment_seq.unwrap_or(study.current_segment_seq);
        if segment_seq < 1 || segment_seq > study.current_segment_seq {
            return Err(JobsError::Conflict(format!(
                "segment {segment_seq} is not unlocked; current segment is {}",
                study.current_segment_seq
            )));
        }
        let mut eval_config = qsuite_research::segment_template(&study, segment_seq)?;
        let calendar = self
            .inner
            .market_data
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let data_latest = calendar.last();
        let seg_start = eval_config.start;
        let seg_max_date = eval_config.end.map_or(data_latest, |d| d.min(data_latest));
        if seg_start > seg_max_date {
            return Err(JobsError::Invalid(format!(
                "segment {segment_seq} start {seg_start} exceeds available data date {seg_max_date}"
            )));
        }
        let dates = calendar.dates();
        let a = dates.partition_point(|&d| d < seg_start);
        let b = dates.partition_point(|&d| d <= seg_max_date);
        if b <= a {
            return Err(JobsError::Invalid(format!(
                "no trading days in segment {segment_seq} range {seg_start}..={seg_max_date}"
            )));
        }
        eval_config.end = Some(seg_max_date);

        let target_ids: Vec<i64> = if let Some(set_id) = input.against_set_id {
            let set_detail = store.get_study_factor_set(Some(&study.id.to_string()), set_id)?;
            if set_detail.set.status != FactorSetStatus::Ready {
                return Err(JobsError::Conflict(format!(
                    "factor set #{set_id} is not ready"
                )));
            }
            if set_detail.factor_ids.is_empty() {
                return Err(JobsError::Invalid(format!(
                    "factor set #{set_id} has no members"
                )));
            }
            set_detail.factor_ids
        } else {
            Vec::new()
        };

        let mut unique_ids = Vec::new();
        let mut seen = HashSet::new();
        for &id in input.factor_ids.iter().chain(target_ids.iter()) {
            if seen.insert(id) {
                unique_ids.push(id);
            }
        }
        let mut details = HashMap::with_capacity(unique_ids.len());
        let mut factor_hashes = BTreeMap::new();
        for id in unique_ids {
            let detail = store.get_factor_detail_in_study(Some(study.id), &id.to_string())?;
            let source_spec = store
                .sync_export()
                .get_factor_source_spec_for_study_segment(id, study.id, segment_seq)?;
            let is_rolling = study.holdout_policy
                == qsuite_factor_service::HoldoutCombinePolicy::RollingContinuation;
            let skip_base_bounds = match detail.factor.kind {
                FactorKind::Lgbm | FactorKind::Linear => {
                    is_rolling
                        && segment_seq
                            > store
                                .factor_combine_train_segment_seq(study.id, id)?
                                .unwrap_or(1)
                }
                FactorKind::Gru => {
                    is_rolling
                        && segment_seq
                            > store
                                .factor_gru_train_segment_seq(study.id, id)?
                                .unwrap_or(1)
                }
                FactorKind::Expr => false,
            };
            if !skip_base_bounds {
                validate_model_bounds(&detail, segment_seq, seg_max_date)?;
            }
            factor_hashes.insert(
                id,
                super::factor_score_exports::source_spec_version_hash(
                    &source_spec,
                    &detail.factor.expr_hash,
                ),
            );
            details.insert(id, detail);
        }
        let first_detail = &details[&input.factor_ids[0]];
        let first_kind = first_detail.factor.kind.to_string();
        let factor_names: Vec<String> = input
            .factor_ids
            .iter()
            .map(|id| factor_display_name(&details[id]))
            .collect();
        let target_names: Vec<String> = target_ids
            .iter()
            .map(|id| factor_display_name(&details[id]))
            .collect();
        let date_range = [seg_start.to_string(), seg_max_date.to_string()];
        let spec = FactorCorrSpec {
            kind: FACTOR_CORR_KIND.to_owned(),
            eval_config,
            date_range,
            factor_ids: input.factor_ids.clone(),
            factor_names,
            factor_hashes,
            against_set_id: input.against_set_id,
            target_ids,
            target_names,
        };
        let request_json = serde_json::to_string(&spec)?;
        let stamp = timestamp(Utc::now());
        let title = if let Some(set_id) = input.against_set_id {
            format!(
                "因子相关性对照 · {} 项 vs 集合 #{set_id}",
                input.factor_ids.len()
            )
        } else {
            format!("因子相关性矩阵 · {} 项", input.factor_ids.len())
        };
        let anchor_id = input.factor_ids[0];
        let task_id = self.db_pool().write_tx(|tx| {
            let current = FactorService::resolve_study_in(tx, Some(&study.id.to_string()))?;
            if segment_seq > current.current_segment_seq {
                return Err(JobsError::Conflict("segment is not unlocked".into()));
            }
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::FactorEval,
                &title,
                Some(study.id),
                TaskPriority::Normal,
                None,
                actor.submitted_by(),
                &stamp,
            )?;
            tx.execute(
                "INSERT INTO factor_eval_tasks(
                    task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                params![
                    task_id,
                    study.id,
                    segment_seq,
                    anchor_id,
                    first_kind,
                    request_json,
                    stamp
                ],
            )?;
            Ok::<_, JobsError>(task_id)
        })?;
        self.wake_tasks();
        Ok(FactorCorrRecord {
            corr_id: format!("fc_{task_id}"),
            task_id,
            study_id: study.id,
            segment_seq,
            against_set_id: input.against_set_id,
            factor_ids: input.factor_ids,
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            result: None,
        })
    }

    pub fn get_factor_corr(&self, target: &str, id: &str) -> Result<FactorCorrRecord> {
        let task_id = parse_corr_task_id(id).ok_or(JobsError::NotFound("factor correlation"))?;
        let study = self.factor_service().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        load_corr_row(&conn, study.id, study.current_segment_seq, task_id)?
            .ok_or(JobsError::NotFound("factor correlation"))
    }

    pub async fn cancel_factor_corr(&self, target: String, id: String) -> Result<FactorCorrRecord> {
        self.cancel_factor_corr_for_actor(&TaskActor::Admin, target, id)
            .await
    }

    pub async fn cancel_factor_corr_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        id: String,
    ) -> Result<FactorCorrRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let task_id =
                parse_corr_task_id(&id).ok_or(JobsError::NotFound("factor correlation"))?;
            let study = m.factor_service().resolve_study(Some(&target))?;
            {
                let conn = m.db_pool().read();
                if load_corr_row(&conn, study.id, study.current_segment_seq, task_id)?.is_none() {
                    return Err(JobsError::NotFound("factor correlation"));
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
            load_corr_row(&conn, study.id, study.current_segment_seq, task_id)?
                .ok_or(JobsError::NotFound("factor correlation"))
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_factor_corr(
        &self,
        task_id: i64,
        study_id: i64,
        segment_seq: i32,
        request_json: String,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let spec: FactorCorrSpec = serde_json::from_str(&request_json)?;
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                let store = m.factor_service();
                let study = store.resolve_study(Some(&study_id.to_string()))?;
                if segment_seq > study.current_segment_seq {
                    return Err(JobsError::Conflict("segment is not unlocked".into()));
                }
                let spec_ids: Vec<i64> = spec.factor_hashes.keys().copied().collect();
                let source_specs = store
                    .sync_export()
                    .list_factor_source_specs_for_study_segment(&spec_ids, study_id, segment_seq)?;
                for (&id, expected_hash) in &spec.factor_hashes {
                    let detail =
                        store.get_factor_detail_in_study(Some(study_id), &id.to_string())?;
                    let actual_hash = source_specs
                        .get(&id)
                        .map(|s| {
                            super::factor_score_exports::source_spec_version_hash(
                                s,
                                &detail.factor.expr_hash,
                            )
                        })
                        .unwrap_or_else(|| detail.factor.expr_hash.clone());
                    if &actual_hash != expected_hash {
                        return Err(JobsError::Conflict(format!(
                            "factor #{id} version changed after correlation query was queued"
                        )));
                    }
                }
                let blobs_dir = m.layout().blobs_dir();
                let q_blocks = pack_blocks(&spec.factor_ids, &source_specs, &blobs_dir)?;
                let t_blocks = if spec.target_ids.is_empty() {
                    Vec::new()
                } else {
                    pack_blocks(&spec.target_ids, &source_specs, &blobs_dir)?
                };
                let pairs_map: HashMap<(i64, i64), (Option<f64>, usize)> = m.with_backend(
                    WorkloadId::FactorEval(task_id as u64),
                    rx,
                    drain,
                    None,
                    |backend| {
                        let mut map = HashMap::new();
                        let mut exec = |queries: Vec<(i64, WireFactorSource)>,
                                        targets: Vec<(i64, WireFactorSource)>,
                                        blobs: Vec<u8>|
                         -> Result<Vec<SignedCorrPair>> {
                            let req = ComputeRequest::EvalGru(EvalGruRequest {
                                eval: spec.eval_config.clone(),
                                fp: FingerprintConfig::default(),
                                task: GruEvalTask::CorrMatrix { queries, targets },
                                blobs,
                            });
                            let mem_mb = if let ComputeRequest::EvalGru(ref r) = req {
                                ((r.blobs.len() as u64).saturating_add(64 * 1024 * 1024))
                                    .div_ceil(1024 * 1024)
                            } else {
                                64
                            };
                            let demand =
                                qsuite_worker_proto::ComputeDemandSpec::from_request(&req, mem_mb);
                            let units = req.estimated_units().max(1);
                            backend.report_supply_spec("factor_corr", demand.clone(), units, 1);
                            let res = backend.execute_request(req, &stop);
                            backend.report_supply_spec("factor_corr", demand, 0, 0);
                            match res.map_err(|e| JobsError::External(e.to_string()))? {
                                ComputeResponse::EvalGru(out) => match *out {
                                    EvalGruResponse::CorrPairs(pairs) => Ok(pairs),
                                    _ => Err(JobsError::External(
                                        "unexpected EvalGru response for CorrMatrix".into(),
                                    )),
                                },
                                _ => Err(JobsError::External(
                                    "unexpected response for factor correlation".into(),
                                )),
                            }
                        };
                        if spec.against_set_id.is_none() {
                            for (i, (q_src, q_blobs)) in q_blocks.iter().enumerate() {
                                let pairs = exec(q_src.clone(), Vec::new(), q_blobs.clone())?;
                                for p in pairs {
                                    map.insert(
                                        pair_key(p.left_id, p.right_id),
                                        (p.mean_rank_corr, p.overlap_days),
                                    );
                                }
                                for (t_src, t_blobs) in &q_blocks[i + 1..] {
                                    let (rebased_t, combined) =
                                        combine_block_pair(q_src, q_blobs, t_src, t_blobs)?;
                                    let pairs = exec(q_src.clone(), rebased_t, combined)?;
                                    for p in pairs {
                                        map.insert(
                                            pair_key(p.left_id, p.right_id),
                                            (p.mean_rank_corr, p.overlap_days),
                                        );
                                    }
                                }
                            }
                        } else {
                            for (q_src, q_blobs) in &q_blocks {
                                for (t_src, t_blobs) in &t_blocks {
                                    let (rebased_t, combined) =
                                        combine_block_pair(q_src, q_blobs, t_src, t_blobs)?;
                                    let pairs = exec(q_src.clone(), rebased_t, combined)?;
                                    for p in pairs {
                                        map.insert(
                                            pair_key(p.left_id, p.right_id),
                                            (p.mean_rank_corr, p.overlap_days),
                                        );
                                    }
                                }
                            }
                        }
                        Ok(map)
                    },
                )?;
                let result = if spec.against_set_id.is_none() {
                    let n = spec.factor_ids.len();
                    let mut corr = vec![vec![None; n]; n];
                    let mut overlap_days = vec![vec![0usize; n]; n];
                    for (i, &left_id) in spec.factor_ids.iter().enumerate() {
                        for (j, &right_id) in spec.factor_ids.iter().enumerate().skip(i) {
                            let &(c, days) =
                                pairs_map.get(&pair_key(left_id, right_id)).ok_or_else(|| {
                                    JobsError::External("missing correlation matrix pair".into())
                                })?;
                            let c = if i == j {
                                (days > 0).then_some(1.0)
                            } else {
                                c.filter(|v| v.is_finite())
                            };
                            corr[i][j] = c;
                            corr[j][i] = c;
                            overlap_days[i][j] = days;
                            overlap_days[j][i] = days;
                        }
                    }
                    FactorCorrResult {
                        mode: "matrix".into(),
                        segment_seq,
                        date_range: spec.date_range,
                        factor_ids: spec.factor_ids,
                        factor_names: spec.factor_names,
                        against_set_id: None,
                        corr: Some(corr),
                        overlap_days: Some(overlap_days),
                        neighbors: None,
                    }
                } else {
                    let mut neighbors = Vec::with_capacity(spec.factor_ids.len());
                    for (qi, &q_id) in spec.factor_ids.iter().enumerate() {
                        let mut best: Option<(f64, i64, String, f64, usize)> = None;
                        for (ti, &t_id) in spec.target_ids.iter().enumerate() {
                            if t_id == q_id {
                                continue;
                            }
                            let Some(&(Some(c), days)) = pairs_map.get(&pair_key(q_id, t_id))
                            else {
                                continue;
                            };
                            if days == 0 || !c.is_finite() {
                                continue;
                            }
                            let abs_c = c.abs();
                            let replace = match &best {
                                None => true,
                                Some((best_abs, best_id, _, _, _)) => {
                                    match abs_c.total_cmp(best_abs) {
                                        std::cmp::Ordering::Greater => true,
                                        std::cmp::Ordering::Equal => t_id < *best_id,
                                        std::cmp::Ordering::Less => false,
                                    }
                                }
                            };
                            if replace {
                                best = Some((abs_c, t_id, spec.target_names[ti].clone(), c, days));
                            }
                        }
                        let (nearest_id, nearest_name, max_abs, mean_corr, days) = match best {
                            Some((abs_c, t_id, t_name, c, days)) => {
                                (Some(t_id), Some(t_name), Some(abs_c), Some(c), days)
                            }
                            None => (None, None, None, None, 0),
                        };
                        neighbors.push(FactorCorrNeighbor {
                            factor_id: q_id,
                            factor_name: spec.factor_names[qi].clone(),
                            nearest_factor_id: nearest_id,
                            nearest_factor_name: nearest_name,
                            max_abs_corr: max_abs,
                            mean_rank_corr: mean_corr,
                            overlap_days: days,
                        });
                    }
                    FactorCorrResult {
                        mode: "against_set".into(),
                        segment_seq,
                        date_range: spec.date_range,
                        factor_ids: spec.factor_ids,
                        factor_names: spec.factor_names,
                        against_set_id: spec.against_set_id,
                        corr: None,
                        overlap_days: None,
                        neighbors: Some(neighbors),
                    }
                };
                let result_json = serde_json::to_string(&result)?;
                let stamp = timestamp(Utc::now());
                m.db_pool().write_tx(|tx| {
                    tx.execute(
                        "UPDATE factor_eval_tasks
                         SET result_summary_json = ?1, updated_at = ?2
                         WHERE task_id = ?3",
                        params![result_json, stamp, task_id],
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
    use qsuite_core::{
        Board, DailyBar, Decimal, RiskStatus, SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
    };
    use qsuite_factor_service::{
        CreateStudyInput, HoldoutCombinePolicy, PhaseKind, SegmentGruModelRecord,
        StudyPhaseBinding, StudySegmentInput,
    };
    use qsuite_factor_types::gru::{GruFoldSummary, GruTrainConfig};
    use qsuite_storage::PathSource;

    #[test]
    fn factor_corr_requires_and_pins_gru_continuation_on_segment_2() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
        layout.ensure_dirs().unwrap();
        let market = qsuite_store::DataStore::new(layout.market_dir());
        let dates = [
            "2024-12-30".parse::<TradeDate>().unwrap(),
            "2024-12-31".parse().unwrap(),
            "2025-01-02".parse().unwrap(),
            "2025-01-03".parse().unwrap(),
        ];
        let id = "600000.SH".parse().unwrap();
        market
            .publish_trading_calendar(
                &TradingCalendar::new(
                    std::iter::once(qsuite_core::CALENDAR_START_DATE)
                        .chain(dates.iter().copied())
                        .collect(),
                )
                .unwrap(),
            )
            .unwrap();
        market
            .publish_security_info(&[
                SecurityInfo::index("000300.SH".parse().unwrap(), "Idx", dates[0], None).unwrap(),
                SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap(),
            ])
            .unwrap();
        let mut bars = BTreeMap::<i32, Vec<DailyBar>>::new();
        for &d in &dates {
            bars.entry(d.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: d,
                open: Decimal::from(10),
                high: Decimal::from(11),
                low: Decimal::from(9),
                close: Decimal::from(10),
                pre_close: Decimal::from(10),
                volume: 100,
                amount: Decimal::from(1000),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
        market.publish_market_tables(&[], &bars, true).unwrap();

        let manager = JobManager::new(crate::JobsConfig::new(layout)).unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gru_corr_study",
                description: "",
                universe: "all-stock",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                segments: &[
                    StudySegmentInput {
                        name: "s1".into(),
                        start_date: "2024-12-30".into(),
                        end_date: Some("2024-12-31".into()),
                    },
                    StudySegmentInput {
                        name: "s2".into(),
                        start_date: "2025-01-02".into(),
                        end_date: Some("2025-01-03".into()),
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
        let base_sha = "1".repeat(64);
        let cont_sha = "2".repeat(64);
        let gru_cfg = serde_json::to_string(&GruTrainConfig::default()).unwrap();
        let (g1, g2) = (901_i64, 902_i64);
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                for (fid, name, hash) in [(g1, "gc1", "gc_h1"), (g2, "gc2", "gc_h2")] {
                    tx.execute(
                        "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                         VALUES(?1, 'cn_a', ?2, 'gru', NULL, ?3, NULL, NULL, 'gru', '2024-12-30', '2024-12-30')",
                        rusqlite::params![fid, name, hash],
                    )?;
                    tx.execute(
                        "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                         VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2024-12-31', ?2, '[]', ?3, '[]', 2, NULL)",
                        rusqlite::params![fid, gru_cfg, base_sha],
                    )?;
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                        rusqlite::params![study.id, fid],
                    )?;
                }
                Ok(())
            })
            .unwrap();
        fstore.advance_study(&study.id.to_string()).unwrap();

        let submit = || {
            manager.submit_factor_corr(
                &study.id.to_string(),
                SubmitFactorCorr {
                    factor_ids: vec![g1, g2],
                    segment_seq: Some(2),
                    against_set_id: None,
                },
            )
        };
        assert!(matches!(submit(), Err(JobsError::Conflict(_))));
        for fid in [g1, g2] {
            fstore
                .save_segment_gru_model(&SegmentGruModelRecord {
                    factor_id: fid,
                    study_id: study.id,
                    segment_seq: 2,
                    extra_factors: vec![],
                    model_blob_sha256: cont_sha.clone(),
                    folds: vec![GruFoldSummary {
                        fold_index: 0,
                        slice_seq: None,
                        train_start: dates[0],
                        train_end: dates[1],
                        valid_start: None,
                        valid_end: None,
                        pred_start: dates[2],
                        pred_end: dates[3],
                        train_samples: 1,
                        valid_samples: 0,
                        pred_samples: 2,
                        pool: None,
                        seeds: vec![],
                    }],
                    oos_predicted_cells: 2,
                    created_at: String::new(),
                })
                .unwrap();
        }
        let rec = submit().unwrap();
        let req_json: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [rec.task_id],
                |r| r.get(0),
            )
            .unwrap();
        let parsed: FactorCorrSpec = serde_json::from_str(&req_json).unwrap();
        assert_eq!(parsed.factor_hashes[&g1], cont_sha);
        assert_eq!(parsed.factor_hashes[&g2], cont_sha);

        // Also cover LGBM continuation skip_base_bounds path in submit_factor_corr.
        let l1 = 903_i64;
        let l_cfg =
            serde_json::to_string(&qsuite_factor_types::combine::CombineConfig::default()).unwrap();
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'lc1', 'lgbm', NULL, 'lc_h1', NULL, NULL, 'combine', '2024-12-30', '2024-12-30')",
                    [l1],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, combine_config_json, input_factors_json, extra_factors_json, model_blob_sha256, folds_json, feature_importance_json, oos_predicted_cells)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2024-12-31', ?2, '[]', '[]', ?3, '[]', '[]', 2)",
                    rusqlite::params![l1, l_cfg, base_sha],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                    rusqlite::params![study.id, l1],
                )?;
                Ok(())
            })
            .unwrap();
        fstore
            .save_segment_combine_model(&qsuite_factor_service::SegmentCombineModelRecord {
                factor_id: l1,
                study_id: study.id,
                segment_seq: 2,
                input_factors: vec![],
                extra_factors: vec![],
                model_blob_sha256: cont_sha.clone(),
                folds: vec![],
                oos_predicted_cells: 2,
                created_at: String::new(),
            })
            .unwrap();
        let lrec = manager
            .submit_factor_corr(
                &study.id.to_string(),
                SubmitFactorCorr {
                    factor_ids: vec![g1, l1],
                    segment_seq: Some(2),
                    against_set_id: None,
                },
            )
            .unwrap();
        let lreq_json: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [lrec.task_id],
                |r| r.get(0),
            )
            .unwrap();
        let lparsed: FactorCorrSpec = serde_json::from_str(&lreq_json).unwrap();
        assert_eq!(lparsed.factor_hashes[&l1], cont_sha);
    }
}
