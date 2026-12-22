use super::*;
use crate::cluster::WorkloadId;
use chrono::TimeDelta;
use qsuite_factor_store::{FactorDetail, FactorKind};
use qsuite_storage::{
    blobs::{put_blob, read_blob},
    tasks::{TaskKind, TaskPriority, TaskStore},
};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, ExportFactorScoresRequest, ExportScoreFormat,
    MAX_SCORE_EXPORT_CELLS, WireBacktestFactorSource, attach_dedup_blob, verify_blob_sha256,
};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};

const SCORE_EXPORT_TARGET_KIND: &str = "score_export";
const SCORE_EXPORT_TTL_HOURS: i64 = 24;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitFactorScoreExport {
    pub factor: String,
    pub segment_seq: Option<i32>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    #[serde(default = "default_top_k")]
    pub top_k: u32,
    #[serde(default)]
    pub bottom_k: u32,
    #[serde(default = "default_export_format")]
    pub format: ExportScoreFormat,
}

fn default_top_k() -> u32 {
    200
}

fn default_export_format() -> ExportScoreFormat {
    ExportScoreFormat::Parquet
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScoreExportChunkRef {
    pub part: usize,
    pub size: u32,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorScoreExportResult {
    pub format: ExportScoreFormat,
    pub row_count: u64,
    pub day_count: u32,
    pub total_bytes: u64,
    pub file_sha256: String,
    pub chunks: Vec<ScoreExportChunkRef>,
    pub expires_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FactorScoreExportSpec {
    kind: String,
    factor_name: String,
    factor_kind: String,
    factor_version_hash: String,
    market_manifest: String,
    study_universe: qsuite_eval::UniverseSpec,
    #[serde(default, with = "qsuite_eval::optional_display")]
    study_benchmark: Option<qsuite_core::SecurityId>,
    study_min_list_days: i32,
    window_start: String,
    window_end: String,
    export_start: String,
    export_end: String,
    top_k: u32,
    bottom_k: u32,
    format: ExportScoreFormat,
}

#[derive(Debug, Clone, Serialize)]
pub struct FactorScoreExportRecord {
    pub export_id: String,
    pub task_id: i64,
    pub study_id: i64,
    pub factor_id: i64,
    pub factor_name: String,
    pub factor_kind: String,
    pub segment_seq: i32,
    pub start_date: String,
    pub end_date: String,
    pub top_k: u32,
    pub bottom_k: u32,
    pub format: ExportScoreFormat,
    pub status: String,
    pub created_at: String,
    pub finished_at: Option<String>,
    pub error: Option<String>,
    pub row_count: Option<u64>,
    pub day_count: Option<u32>,
    pub total_bytes: Option<u64>,
    pub file_sha256: Option<String>,
    pub chunk_count: Option<usize>,
    pub expires_at: Option<String>,
}

pub enum ScoreExportChunkRead {
    Ok { bytes: Vec<u8>, sha256: String },
    Expired(String),
}

fn parse_export_task_id(id: &str) -> Option<i64> {
    let raw = id.strip_prefix("fse_").unwrap_or(id);
    raw.parse::<i64>().ok().filter(|&n| n > 0)
}

fn export_status_str(task_status: &str) -> String {
    match task_status {
        "completed" => "succeeded".to_owned(),
        other => other.to_owned(),
    }
}

pub(super) fn parse_iso_date(field: &str, raw: &str) -> Result<TradeDate> {
    raw.trim()
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid {field}: {raw:?}")))
}

fn is_expired(expires_at: &str) -> bool {
    DateTime::parse_from_rfc3339(expires_at)
        .map(|dt| Utc::now() > dt.with_timezone(&Utc))
        .unwrap_or(true)
}

pub(super) fn factor_version_hash(detail: &FactorDetail) -> Result<String> {
    match detail.factor.kind {
        FactorKind::Expr => Ok(detail.factor.expr_hash.clone()),
        FactorKind::Lgbm | FactorKind::Linear => detail
            .lgbm_spec
            .as_ref()
            .map(|s| s.model_blob_sha256.to_ascii_lowercase())
            .ok_or_else(|| JobsError::Invalid("missing combine specification".into())),
        FactorKind::Gru => detail
            .gru_spec
            .as_ref()
            .map(|s| s.model_blob_sha256.to_ascii_lowercase())
            .ok_or_else(|| JobsError::Invalid("missing GRU specification".into())),
    }
}

fn build_wire_source(
    detail: FactorDetail,
    blobs_dir: &Path,
    blobs: &mut Vec<u8>,
) -> Result<WireBacktestFactorSource> {
    let mut blob_index = HashMap::new();
    build_wire_source_with_index(detail, blobs_dir, blobs, &mut blob_index)
}

pub(super) fn build_wire_source_with_index(
    detail: FactorDetail,
    blobs_dir: &Path,
    blobs: &mut Vec<u8>,
    blob_index: &mut HashMap<String, qsuite_worker_proto::BlobRef>,
) -> Result<WireBacktestFactorSource> {
    match detail.factor.kind {
        FactorKind::Expr => Ok(WireBacktestFactorSource::Expr {
            expr_toml: detail.factor.expr_toml.ok_or_else(|| {
                JobsError::Invalid(format!(
                    "expression factor #{} missing expr_toml",
                    detail.factor.id
                ))
            })?,
        }),
        FactorKind::Lgbm | FactorKind::Linear => {
            let spec = detail
                .lgbm_spec
                .ok_or_else(|| JobsError::Invalid("missing combine specification".into()))?;
            let blob = read_blob(blobs_dir, &spec.model_blob_sha256)?;
            let model_sha256 = spec.model_blob_sha256.to_ascii_lowercase();
            verify_blob_sha256(&blob, &model_sha256)
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            let model_blob = attach_dedup_blob(blobs, blob_index, &model_sha256, &blob)
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            let ts_zscore_col_indices = spec.ts_zscore_col_indices();
            let ts_norm_window = (!ts_zscore_col_indices.is_empty())
                .then(|| spec.combine_config.resolved_ts_norm_window());
            let seen_input_ids: std::collections::BTreeSet<i64> =
                spec.input_factors.iter().filter_map(|i| i.id).collect();
            let input_exprs = spec
                .input_factors
                .into_iter()
                .map(|i| i.expr_toml)
                .collect();
            let extra_exprs = spec
                .extra_factors
                .into_iter()
                .filter(|i| i.id.is_none_or(|fid| !seen_input_ids.contains(&fid)))
                .map(|i| i.expr_toml)
                .collect();
            Ok(WireBacktestFactorSource::Combine {
                model_kind: spec.combine_config.model_kind(),
                preprocess: spec.combine_config.effective_preprocess(),
                sampling: spec.combine_config.sampling(),
                signal_ema_halflife: spec.combine_config.signal_ema_halflife,
                winsor_clip_sigma: spec.combine_config.effective_winsor_clip_sigma(),
                train_universe: spec
                    .train_universe
                    .parse()
                    .map_err(|_| JobsError::Invalid("invalid train_universe".into()))?,
                train_benchmark: spec
                    .train_benchmark
                    .parse()
                    .map_err(|_| JobsError::Invalid("invalid train_benchmark".into()))?,
                train_min_list_days: spec.train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                model_sha256,
                model_blob,
            })
        }
        FactorKind::Gru => {
            let spec = detail
                .gru_spec
                .ok_or_else(|| JobsError::Invalid("missing GRU specification".into()))?;
            let blob = read_blob(blobs_dir, &spec.model_blob_sha256)?;
            let model_sha256 = spec.model_blob_sha256.to_ascii_lowercase();
            verify_blob_sha256(&blob, &model_sha256)
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            let model_blob = attach_dedup_blob(blobs, blob_index, &model_sha256, &blob)
                .map_err(|e| JobsError::Invalid(e.to_string()))?;
            Ok(WireBacktestFactorSource::Gru {
                spec_hash: detail.factor.expr_hash,
                train_universe: spec
                    .train_universe
                    .parse()
                    .map_err(|_| JobsError::Invalid("invalid train_universe".into()))?,
                train_benchmark: spec
                    .train_benchmark
                    .parse()
                    .map_err(|_| JobsError::Invalid("invalid train_benchmark".into()))?,
                train_min_list_days: spec.train_min_list_days,
                gru_config: spec.gru_config,
                extra_factors: spec
                    .extra_factors
                    .into_iter()
                    .map(|f| qsuite_worker_proto::WireCombineInputFactor {
                        id: f.id,
                        name: f.name,
                        expr_toml: f.expr_toml,
                    })
                    .collect(),
                model_sha256,
                model_blob,
            })
        }
    }
}

fn load_score_export_row(
    conn: &rusqlite::Connection,
    study_id: i64,
    max_segment_seq: i32,
    task_id: i64,
) -> Result<Option<(FactorScoreExportRecord, Option<FactorScoreExportResult>)>> {
    let row = conn
        .query_row(
            "SELECT e.task_id, e.study_id, e.factor_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1
               AND e.study_id = ?2
               AND e.segment_seq <= ?3
               AND json_extract(e.request_json, '$.kind') = ?4",
            params![task_id, study_id, max_segment_seq, SCORE_EXPORT_TARGET_KIND],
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
    let spec: FactorScoreExportSpec = serde_json::from_str(&request_json)?;
    let res = result_summary_json
        .as_deref()
        .map(serde_json::from_str::<FactorScoreExportResult>)
        .transpose()?;
    let record = FactorScoreExportRecord {
        export_id: format!("fse_{task_id}"),
        task_id,
        study_id,
        factor_id,
        factor_name: spec.factor_name,
        factor_kind: spec.factor_kind,
        segment_seq,
        start_date: spec.export_start,
        end_date: spec.export_end,
        top_k: spec.top_k,
        bottom_k: spec.bottom_k,
        format: spec.format,
        status: export_status_str(&status),
        created_at,
        finished_at,
        error,
        row_count: res.as_ref().map(|r| r.row_count),
        day_count: res.as_ref().map(|r| r.day_count),
        total_bytes: res.as_ref().map(|r| r.total_bytes),
        file_sha256: res.as_ref().map(|r| r.file_sha256.clone()),
        chunk_count: res.as_ref().map(|r| r.chunks.len()),
        expires_at: res.as_ref().map(|r| r.expires_at.clone()),
    };
    Ok(Some((record, res)))
}

pub(crate) fn active_score_export_blob_hashes_in(
    db: &rusqlite::Connection,
) -> Result<std::collections::BTreeSet<String>> {
    let mut keep = std::collections::BTreeSet::new();
    let exists: bool = db
        .prepare_cached(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_eval_tasks'",
        )?
        .exists([])?;
    if !exists {
        return Ok(keep);
    }
    let mut stmt = db.prepare(
        "SELECT result_summary_json FROM factor_eval_tasks
         WHERE json_extract(request_json, '$.kind') = ?1 AND result_summary_json IS NOT NULL",
    )?;
    let rows = stmt.query_map([SCORE_EXPORT_TARGET_KIND], |r| r.get::<_, String>(0))?;
    for row in rows {
        let json = row?;
        if let Ok(res) = serde_json::from_str::<FactorScoreExportResult>(&json)
            && !is_expired(&res.expires_at)
        {
            for chunk in res.chunks {
                keep.insert(chunk.sha256);
            }
        }
    }
    Ok(keep)
}

impl JobManager {
    pub fn submit_factor_score_export(
        &self,
        target: &str,
        input: SubmitFactorScoreExport,
    ) -> Result<FactorScoreExportRecord> {
        self.submit_factor_score_export_for_actor(&TaskActor::Admin, target, input)
    }

    pub fn submit_factor_score_export_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        input: SubmitFactorScoreExport,
    ) -> Result<FactorScoreExportRecord> {
        if !(1..=500).contains(&input.top_k) {
            return Err(JobsError::Invalid("top_k must be between 1 and 500".into()));
        }
        if input.bottom_k > 500 {
            return Err(JobsError::Invalid(
                "bottom_k must be between 0 and 500".into(),
            ));
        }
        let store = self.factor_store();
        let study = store.resolve_study(Some(target))?;
        let segment_seq = input.segment_seq.unwrap_or(study.current_segment_seq);
        if segment_seq < 1 || segment_seq > study.current_segment_seq {
            return Err(JobsError::Conflict(format!(
                "segment {segment_seq} is not unlocked (current_segment_seq={})",
                study.current_segment_seq
            )));
        }
        let seg = study
            .segments
            .iter()
            .find(|s| s.seq == segment_seq)
            .ok_or_else(|| JobsError::Invalid(format!("segment {segment_seq} not found")))?;
        let detail = store.get_factor_detail_in_study(Some(study.id), &input.factor)?;
        let version_hash = factor_version_hash(&detail)?;

        // Freeze market manifest and trading calendar
        let market_store = &self.inner.market_data;
        let market_manifest = format!(
            "{:x}",
            Sha256::digest(std::fs::read(market_store.manifest_path())?)
        );
        let calendar = market_store
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let seg_start = parse_iso_date("segment.start_date", &seg.start_date)?;
        let seg_end_opt = seg
            .end_date
            .as_deref()
            .map(|d| parse_iso_date("segment.end_date", d))
            .transpose()?;
        let seg_max_date = seg_end_opt
            .unwrap_or_else(|| calendar.last())
            .min(calendar.last());
        let export_start = match input
            .start_date
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(s) => parse_iso_date("start_date", s)?,
            None => seg_start,
        };
        let export_end = match input
            .end_date
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(s) => parse_iso_date("end_date", s)?,
            None => seg_max_date,
        };
        if export_start < seg_start {
            return Err(JobsError::Invalid(format!(
                "start_date {export_start} precedes segment {segment_seq} start {seg_start}"
            )));
        }
        if export_end > seg_max_date {
            return Err(JobsError::Invalid(format!(
                "end_date {export_end} exceeds unlocked segment {segment_seq} end {seg_max_date}"
            )));
        }
        if export_start > export_end {
            return Err(JobsError::Invalid(format!(
                "start_date {export_start} exceeds end_date {export_end}"
            )));
        }
        let all_dates = calendar.dates();
        let a = all_dates.partition_point(|&d| d < export_start);
        let b = all_dates.partition_point(|&d| d <= export_end);
        let trading_days = b.saturating_sub(a);
        if trading_days == 0 {
            return Err(JobsError::Invalid(
                "no trading days in requested export range".into(),
            ));
        }
        let max_cells = (trading_days as u64)
            .saturating_mul(u64::from(input.top_k).saturating_add(u64::from(input.bottom_k)));
        if max_cells > MAX_SCORE_EXPORT_CELLS {
            return Err(JobsError::Invalid(format!(
                "export cells {max_cells} exceed limit {MAX_SCORE_EXPORT_CELLS}; shorten date range or reduce top_k/bottom_k"
            )));
        }

        // Validate trained model temporal bounds against unlocked segment
        match detail.factor.kind {
            FactorKind::Expr => {}
            FactorKind::Lgbm | FactorKind::Linear => {
                let spec = detail
                    .lgbm_spec
                    .as_ref()
                    .ok_or_else(|| JobsError::Invalid("missing LightGBM specification".into()))?;
                let train_end = parse_iso_date("lgbm.train_end_date", &spec.train_end_date)?;
                if spec.folds.is_empty() {
                    return Err(JobsError::Invalid(
                        "LightGBM model has no verifiable folds".into(),
                    ));
                }
                if train_end > seg_max_date {
                    return Err(JobsError::Conflict(format!(
                        "LightGBM model trained through {train_end}, exceeding segment {segment_seq} end {seg_max_date}"
                    )));
                }
                for fold in &spec.folds {
                    if fold.train_end > seg_max_date
                        || fold.valid_end.is_some_and(|d| d > seg_max_date)
                    {
                        return Err(JobsError::Conflict(format!(
                            "LightGBM fold {} exceeds segment {segment_seq} end {seg_max_date}",
                            fold.fold_index
                        )));
                    }
                }
                let earliest_pred = spec
                    .folds
                    .iter()
                    .map(|f| f.pred_start)
                    .min()
                    .ok_or_else(|| JobsError::Invalid("LightGBM model has no folds".into()))?;
                if export_start < earliest_pred {
                    return Err(JobsError::Invalid(format!(
                        "export start_date {export_start} precedes LightGBM first fold pred_start {earliest_pred} (backfill forbidden)"
                    )));
                }
            }
            FactorKind::Gru => {
                let spec = detail
                    .gru_spec
                    .as_ref()
                    .ok_or_else(|| JobsError::Invalid("missing GRU specification".into()))?;
                let train_end = parse_iso_date("gru.train_end_date", &spec.train_end_date)?;
                if spec.folds.is_empty() {
                    return Err(JobsError::Invalid(
                        "GRU model has no verifiable folds".into(),
                    ));
                }
                if train_end > seg_max_date {
                    return Err(JobsError::Conflict(format!(
                        "GRU model trained through {train_end}, exceeding segment {segment_seq} end {seg_max_date}"
                    )));
                }
                for fold in &spec.folds {
                    if fold.train_end > seg_max_date
                        || fold.valid_end.is_some_and(|d| d > seg_max_date)
                    {
                        return Err(JobsError::Conflict(format!(
                            "GRU fold {} exceeds segment {segment_seq} end {seg_max_date}",
                            fold.fold_index
                        )));
                    }
                }
            }
        }

        let study_universe: qsuite_eval::UniverseSpec = study
            .universe
            .parse()
            .map_err(|_| JobsError::Invalid("invalid study universe".into()))?;
        let study_benchmark = if study.benchmark.trim().is_empty() {
            None
        } else {
            Some(
                study
                    .benchmark
                    .parse()
                    .map_err(|_| JobsError::Invalid("invalid study benchmark".into()))?,
            )
        };
        let factor_id = detail.factor.id;
        let factor_name = detail.factor.name.unwrap_or_else(|| factor_id.to_string());
        let factor_kind = detail.factor.kind.to_string();
        let spec = FactorScoreExportSpec {
            kind: SCORE_EXPORT_TARGET_KIND.to_owned(),
            factor_name: factor_name.clone(),
            factor_kind: factor_kind.clone(),
            factor_version_hash: version_hash,
            market_manifest,
            study_universe,
            study_benchmark,
            study_min_list_days: study.min_list_days,
            window_start: seg_start.to_string(),
            window_end: seg_max_date.to_string(),
            export_start: export_start.to_string(),
            export_end: export_end.to_string(),
            top_k: input.top_k,
            bottom_k: input.bottom_k,
            format: input.format,
        };
        let request_json = serde_json::to_string(&spec)?;
        let stamp = timestamp(Utc::now());
        let task_id = self.db_pool().write_tx(|tx| {
            let current = FactorStore::resolve_study_in(tx, Some(&study.id.to_string()))?;
            if segment_seq > current.current_segment_seq {
                return Err(JobsError::Conflict("segment is not unlocked".into()));
            }
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::FactorEval,
                &format!("因子得分导出 · {factor_name}"),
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
                    factor_id,
                    factor_kind,
                    request_json,
                    stamp
                ],
            )?;
            Ok::<_, JobsError>(task_id)
        })?;
        self.wake_tasks();
        Ok(FactorScoreExportRecord {
            export_id: format!("fse_{task_id}"),
            task_id,
            study_id: study.id,
            factor_id,
            factor_name,
            factor_kind,
            segment_seq,
            start_date: spec.export_start,
            end_date: spec.export_end,
            top_k: input.top_k,
            bottom_k: input.bottom_k,
            format: input.format,
            status: "queued".into(),
            created_at: stamp,
            finished_at: None,
            error: None,
            row_count: None,
            day_count: None,
            total_bytes: None,
            file_sha256: None,
            chunk_count: None,
            expires_at: None,
        })
    }

    pub fn get_factor_score_export(
        &self,
        target: &str,
        id: &str,
    ) -> Result<FactorScoreExportRecord> {
        let task_id = parse_export_task_id(id).ok_or(JobsError::NotFound("factor score export"))?;
        let study = self.factor_store().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        load_score_export_row(&conn, study.id, study.current_segment_seq, task_id)?
            .map(|(record, _)| record)
            .ok_or(JobsError::NotFound("factor score export"))
    }

    pub async fn cancel_factor_score_export(
        &self,
        target: String,
        id: String,
    ) -> Result<FactorScoreExportRecord> {
        self.cancel_factor_score_export_for_actor(&TaskActor::Admin, target, id)
            .await
    }

    pub async fn cancel_factor_score_export_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        id: String,
    ) -> Result<FactorScoreExportRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let task_id =
                parse_export_task_id(&id).ok_or(JobsError::NotFound("factor score export"))?;
            let study = m.factor_store().resolve_study(Some(&target))?;
            {
                let conn = m.db_pool().read();
                if load_score_export_row(&conn, study.id, study.current_segment_seq, task_id)?
                    .is_none()
                {
                    return Err(JobsError::NotFound("factor score export"));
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
            load_score_export_row(&conn, study.id, study.current_segment_seq, task_id)?
                .map(|(record, _)| record)
                .ok_or(JobsError::NotFound("factor score export"))
        })
        .await
    }

    pub fn read_factor_score_export_chunk(
        &self,
        target: &str,
        id: &str,
        part: usize,
    ) -> Result<ScoreExportChunkRead> {
        let task_id = parse_export_task_id(id).ok_or(JobsError::NotFound("factor score export"))?;
        let study = self.factor_store().resolve_study(Some(target))?;
        let conn = self.db_pool().read();
        let Some((record, result)) =
            load_score_export_row(&conn, study.id, study.current_segment_seq, task_id)?
        else {
            return Err(JobsError::NotFound("factor score export"));
        };
        drop(conn);
        if record.status != "succeeded" {
            return Err(JobsError::Conflict(format!(
                "factor score export {} is not completed (status={})",
                record.export_id, record.status
            )));
        }
        let result = result.ok_or(JobsError::NotFound("factor score export result"))?;
        if is_expired(&result.expires_at) {
            return Ok(ScoreExportChunkRead::Expired(format!(
                "factor score export {} expired at {}",
                record.export_id, result.expires_at
            )));
        }
        let chunk = result
            .chunks
            .get(part)
            .ok_or(JobsError::NotFound("factor score export chunk"))?;
        let bytes = read_blob(&self.layout().blobs_dir(), &chunk.sha256)?;
        verify_blob_sha256(&bytes, &chunk.sha256)
            .map_err(|e| JobsError::External(format!("corrupt export chunk {part}: {e}")))?;
        if bytes.len() != chunk.size as usize {
            return Err(JobsError::External(format!(
                "export chunk {part} size mismatch: expected {}, got {}",
                chunk.size,
                bytes.len()
            )));
        }
        Ok(ScoreExportChunkRead::Ok {
            bytes,
            sha256: chunk.sha256.clone(),
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_factor_score_export(
        &self,
        task_id: i64,
        study_id: i64,
        segment_seq: i32,
        factor_id: i64,
        request_json: String,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let spec: FactorScoreExportSpec = serde_json::from_str(&request_json)?;
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                let store = m.factor_store();
                let study = store.resolve_study(Some(&study_id.to_string()))?;
                if segment_seq > study.current_segment_seq {
                    return Err(JobsError::Conflict("segment is not unlocked".into()));
                }
                let mut detail =
                    store.get_factor_detail_in_study(Some(study_id), &factor_id.to_string())?;
                let actual_hash = factor_version_hash(&detail)?;
                if actual_hash != spec.factor_version_hash {
                    return Err(JobsError::Conflict(
                        "factor version changed after export was queued".into(),
                    ));
                }
                if matches!(detail.factor.kind, FactorKind::Lgbm | FactorKind::Linear)
                    && study.holdout_policy
                        == qsuite_factor_store::HoldoutCombinePolicy::RollingContinuation
                {
                    let train_seg = store
                        .factor_combine_train_segment_seq(study.id, detail.factor.id)?
                        .unwrap_or(1);
                    if segment_seq > train_seg {
                        let seg_model = store
                            .get_segment_combine_model(detail.factor.id, study.id, segment_seq)?
                            .ok_or_else(|| {
                                JobsError::Conflict(
                                    "模型尚未完成该样本段的因果续滚评估，请先等待 SegmentEval 完成"
                                        .into(),
                                )
                            })?;
                        if let Some(ref mut lgbm_spec) = detail.lgbm_spec {
                            lgbm_spec.input_factors = seg_model.input_factors;
                            lgbm_spec.extra_factors = seg_model.extra_factors;
                            lgbm_spec.model_blob_sha256 = seg_model.model_blob_sha256;
                        }
                    }
                }
                let mut blobs = Vec::new();
                let source = build_wire_source(detail, &m.layout().blobs_dir(), &mut blobs)?;
                let req = ComputeRequest::ExportFactorScores(Box::new(ExportFactorScoresRequest {
                    blobs,
                    market_manifest: spec.market_manifest.clone(),
                    window_start: parse_iso_date("window_start", &spec.window_start)?,
                    window_end: parse_iso_date("window_end", &spec.window_end)?,
                    export_start: parse_iso_date("export_start", &spec.export_start)?,
                    export_end: parse_iso_date("export_end", &spec.export_end)?,
                    study_universe: spec.study_universe,
                    study_benchmark: spec.study_benchmark,
                    study_min_list_days: spec.study_min_list_days,
                    source,
                    top_k: spec.top_k,
                    bottom_k: spec.bottom_k,
                    format: spec.format,
                }));
                let out = m.with_backend(
                    WorkloadId::FactorEval(task_id as u64),
                    rx,
                    drain,
                    None,
                    |backend| {
                        let mem_mb = if let ComputeRequest::ExportFactorScores(ref r) = req {
                            ((r.blobs.len() as u64).saturating_add(64 * 1024 * 1024))
                                .div_ceil(1024 * 1024)
                        } else {
                            64
                        };
                        let demand =
                            qsuite_worker_proto::ComputeDemandSpec::from_request(&req, mem_mb);
                        let units = req.estimated_units().max(1);
                        backend.report_supply_spec("factor_score_export", demand.clone(), units, 1);
                        let res = backend.execute_request(req, &stop);
                        backend.report_supply_spec("factor_score_export", demand, 0, 0);
                        match res.map_err(|e| JobsError::External(e.to_string()))? {
                            ComputeResponse::FactorScoresExported(out) => Ok(*out),
                            _ => Err(JobsError::External(
                                "unexpected factor score export response".into(),
                            )),
                        }
                    },
                )?;
                if out.payload.len() as u64 != out.total_bytes {
                    return Err(JobsError::External("export payload length mismatch".into()));
                }
                let actual_sha = format!("{:x}", Sha256::digest(&out.payload));
                if actual_sha != out.file_sha256 {
                    return Err(JobsError::External("export file SHA-256 mismatch".into()));
                }
                let sum_sizes: u64 = out.chunk_sizes.iter().map(|&s| u64::from(s)).sum();
                if sum_sizes != out.total_bytes {
                    return Err(JobsError::External("export chunk sizes mismatch".into()));
                }
                let blobs_dir = m.layout().blobs_dir();
                let mut chunks = Vec::with_capacity(out.chunk_sizes.len());
                let mut offset = 0usize;
                for (part, &size) in out.chunk_sizes.iter().enumerate() {
                    let take = size as usize;
                    let slice = &out.payload[offset..offset + take];
                    let sha256 = put_blob(&blobs_dir, slice)?;
                    chunks.push(ScoreExportChunkRef { part, size, sha256 });
                    offset += take;
                }
                let now = Utc::now();
                let expires_at = timestamp(now + TimeDelta::hours(SCORE_EXPORT_TTL_HOURS));
                let result = FactorScoreExportResult {
                    format: out.format,
                    row_count: out.row_count,
                    day_count: out.day_count,
                    total_bytes: out.total_bytes,
                    file_sha256: out.file_sha256,
                    chunks,
                    expires_at,
                };
                let result_json = serde_json::to_string(&result)?;
                let stamp = timestamp(now);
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
