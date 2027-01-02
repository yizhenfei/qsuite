#[cfg(test)]
mod scope_tests;
use super::*;
use crate::cluster::WorkloadId;
use chrono::TimeDelta;
use qsuite_factor_service::FactorKind;
use qsuite_storage::{
    blobs::{put_blob, read_blob},
    tasks::{TaskKind, TaskPriority, TaskStore},
};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, ComputeRequest, ComputeResponse, ExportFactorScoresRequest,
    ExportScoreFormat, MAX_SCORE_EXPORT_CELLS, pack_wire_factor_source, verify_blob_sha256,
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
    #[serde(default)]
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

fn feed_source_spec_version_hash(h: &mut Sha256, spec: &qsuite_factor_types::FactorSourceSpec) {
    let feed = |h: &mut Sha256, bytes: &[u8]| {
        h.update((bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    };
    if has_scope(spec) {
        // A fitted model may have identical bytes for distinct output domains.
        // Hash the frozen contract, including nested legs, without reading CAS.
        feed(h, b"scoped_model_v1");
        let mut identity = Sha256::new();
        serde_json::to_writer(&mut identity, spec).expect("serializable model source");
        feed(h, &identity.finalize());
        return;
    }
    match spec {
        qsuite_factor_types::FactorSourceSpec::Expr { expr_toml, .. } => {
            feed(h, b"expr");
            feed(h, expr_toml.as_bytes());
        }
        qsuite_factor_types::FactorSourceSpec::Gru {
            model_blob_sha256, ..
        } => {
            feed(h, b"gru");
            feed(
                h,
                model_blob_sha256.as_str().to_ascii_lowercase().as_bytes(),
            );
        }
        qsuite_factor_types::FactorSourceSpec::Combine {
            model_blob_sha256,
            leg_sources,
            ..
        } => {
            feed(h, b"combine");
            feed(
                h,
                model_blob_sha256.as_str().to_ascii_lowercase().as_bytes(),
            );
            h.update((leg_sources.len() as u64).to_le_bytes());
            for leg in leg_sources {
                feed_source_spec_version_hash(h, leg);
            }
        }
    }
}

fn has_scope(spec: &qsuite_factor_types::FactorSourceSpec) -> bool {
    use qsuite_factor_types::FactorSourceSpec::*;
    match spec {
        Expr { .. } => false,
        Gru { gru_config, .. } => gru_config.scope_universe.is_some(),
        Combine { sampling, .. } => sampling
            .as_ref()
            .is_some_and(|s| s.scope_universe.is_some()),
    }
}

pub(super) fn source_spec_version_hash(
    spec: &qsuite_factor_types::FactorSourceSpec,
    expr_hash: &str,
) -> String {
    match spec {
        qsuite_factor_types::FactorSourceSpec::Expr { .. } => expr_hash.to_owned(),
        qsuite_factor_types::FactorSourceSpec::Gru {
            model_blob_sha256, ..
        } if !has_scope(spec) => model_blob_sha256.as_str().to_ascii_lowercase(),
        qsuite_factor_types::FactorSourceSpec::Combine {
            model_blob_sha256,
            leg_sources,
            ..
        } if leg_sources.is_empty() && !has_scope(spec) => {
            model_blob_sha256.as_str().to_ascii_lowercase()
        }
        qsuite_factor_types::FactorSourceSpec::Combine { .. }
        | qsuite_factor_types::FactorSourceSpec::Gru { .. } => {
            let mut h = Sha256::new();
            h.update(b"meta_combine_version:v1");
            feed_source_spec_version_hash(&mut h, spec);
            format!("{:x}", h.finalize())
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
        let store = self.factor_service();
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
        let source_spec = store
            .sync_export()
            .get_factor_source_spec_for_study_segment(detail.factor.id, study.id, segment_seq)?;
        let version_hash = source_spec_version_hash(&source_spec, &detail.factor.expr_hash);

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
        let is_rolling = study.holdout_policy
            == qsuite_factor_service::HoldoutCombinePolicy::RollingContinuation;
        match detail.factor.kind {
            FactorKind::Expr => {}
            FactorKind::Lgbm | FactorKind::Linear => {
                let spec = detail
                    .lgbm_spec
                    .as_ref()
                    .ok_or_else(|| JobsError::Invalid("missing LightGBM specification".into()))?;
                let train_seg = store
                    .factor_combine_train_segment_seq(study.id, detail.factor.id)?
                    .unwrap_or(1);
                let folds = if is_rolling && segment_seq > train_seg {
                    store
                        .get_segment_combine_model(detail.factor.id, study.id, segment_seq)?
                        .map(|m| m.folds)
                        .ok_or_else(|| {
                            JobsError::Conflict(
                                "模型尚未完成该样本段的因果续滚评估，请先等待 SegmentEval 完成"
                                    .into(),
                            )
                        })?
                } else {
                    let train_end = parse_iso_date("lgbm.train_end_date", &spec.train_end_date)?;
                    if train_end > seg_max_date {
                        return Err(JobsError::Conflict(format!(
                            "LightGBM model trained through {train_end}, exceeding segment {segment_seq} end {seg_max_date}"
                        )));
                    }
                    spec.folds.clone()
                };
                if folds.is_empty() {
                    return Err(JobsError::Invalid(
                        "LightGBM model has no verifiable folds".into(),
                    ));
                }
                for fold in &folds {
                    if fold.train_end > seg_max_date
                        || fold.valid_end.is_some_and(|d| d > seg_max_date)
                    {
                        return Err(JobsError::Conflict(format!(
                            "LightGBM fold {} exceeds segment {segment_seq} end {seg_max_date}",
                            fold.fold_index
                        )));
                    }
                }
                let earliest_pred = folds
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
                let train_seg = store
                    .factor_gru_train_segment_seq(study.id, detail.factor.id)?
                    .unwrap_or(1);
                let folds = if is_rolling && segment_seq > train_seg {
                    store
                        .get_segment_gru_model(detail.factor.id, study.id, segment_seq)?
                        .map(|m| m.folds)
                        .ok_or_else(|| {
                            JobsError::Conflict(
                                "模型尚未完成该样本段的因果续滚评估，请先等待 SegmentEval 完成"
                                    .into(),
                            )
                        })?
                } else {
                    let train_end = parse_iso_date("gru.train_end_date", &spec.train_end_date)?;
                    if train_end > seg_max_date {
                        return Err(JobsError::Conflict(format!(
                            "GRU model trained through {train_end}, exceeding segment {segment_seq} end {seg_max_date}"
                        )));
                    }
                    spec.folds.clone()
                };
                if folds.is_empty() {
                    return Err(JobsError::Invalid(
                        "GRU model has no verifiable folds".into(),
                    ));
                }
                for fold in &folds {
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
            let current = FactorService::resolve_study_in(tx, Some(&study.id.to_string()))?;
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
        let study = self.factor_service().resolve_study(Some(target))?;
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
            let study = m.factor_service().resolve_study(Some(&target))?;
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
        let study = self.factor_service().resolve_study(Some(target))?;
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
                let store = m.factor_service();
                let study = store.resolve_study(Some(&study_id.to_string()))?;
                if segment_seq > study.current_segment_seq {
                    return Err(JobsError::Conflict("segment is not unlocked".into()));
                }
                let detail =
                    store.get_factor_detail_in_study(Some(study_id), &factor_id.to_string())?;
                let source_spec = store
                    .sync_export()
                    .get_factor_source_spec_for_study_segment(factor_id, study_id, segment_seq)?;
                let actual_hash = source_spec_version_hash(&source_spec, &detail.factor.expr_hash);
                if actual_hash != spec.factor_version_hash {
                    return Err(JobsError::Conflict(
                        "factor version changed after export was queued".into(),
                    ));
                }
                let mut builder = BlobAttachmentBuilder::new();
                let source =
                    pack_wire_factor_source(source_spec, &m.layout().blobs_dir(), &mut builder)
                        .map_err(|e| JobsError::Invalid(e.to_string()))?;
                let blobs = builder.into_bytes();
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

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        Board, DailyBar, Decimal, RiskStatus, SecurityInfo, TradeStatus, TradingCalendar,
    };
    use qsuite_factor_service::{
        CreateStudyInput, HoldoutCombinePolicy, PhaseKind, SegmentGruModelRecord,
        StudyPhaseBinding, StudySegmentInput,
    };
    use qsuite_factor_types::gru::{GruFoldSummary, GruTrainConfig};
    use qsuite_storage::PathSource;

    #[test]
    fn score_export_requires_and_pins_gru_continuation_model_on_segment_2() {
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

        let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
        let fstore = manager.factor_service();
        let study = fstore
            .create_study(CreateStudyInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gru_export_study",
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
        let base_sha = "a".repeat(64);
        let cont_sha = "b".repeat(64);
        let gru_cfg = serde_json::to_string(&GruTrainConfig::default()).unwrap();
        let gru_id = 701_i64;
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'gru_exp', 'gru', NULL, 'gru_hash_701', NULL, NULL, 'gru', '2024-12-30', '2024-12-30')",
                    [gru_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2024-12-31', ?2, '[]', ?3, '[]', 2, NULL)",
                    rusqlite::params![gru_id, gru_cfg, base_sha],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                    rusqlite::params![study.id, gru_id],
                )?;
                Ok(())
            })
            .unwrap();
        fstore.advance_study(&study.id.to_string()).unwrap();

        let submit = || {
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: gru_id.to_string(),
                    segment_seq: Some(2),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            )
        };
        assert!(matches!(submit(), Err(JobsError::Conflict(_))));

        fstore
            .save_segment_gru_model(&SegmentGruModelRecord {
                factor_id: gru_id,
                study_id: study.id,
                segment_seq: 2,
                extra_factors: vec![],
                model_blob_sha256: cont_sha.clone(),
                folds: vec![GruFoldSummary {
                    feature_neutralize: None,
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
        let parsed: FactorScoreExportSpec = serde_json::from_str(&req_json).unwrap();
        assert_eq!(parsed.factor_version_hash, cont_sha);

        // Also cover LGBM continuation Conflict + pinned export on segment 2.
        let lgbm_id = 702_i64;
        let lgbm_base = "c".repeat(64);
        let lgbm_cont = "d".repeat(64);
        let lgbm_cfg =
            serde_json::to_string(&qsuite_factor_types::combine::CombineConfig::default()).unwrap();
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'lgbm_exp', 'lgbm', NULL, 'lgbm_hash_702', NULL, NULL, 'combine', '2024-12-30', '2024-12-30')",
                    [lgbm_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, combine_config_json, input_factors_json, extra_factors_json, model_blob_sha256, folds_json, feature_importance_json, oos_predicted_cells)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2024-12-31', ?2, '[]', '[]', ?3, '[]', '[]', 2)",
                    rusqlite::params![lgbm_id, lgbm_cfg, lgbm_base],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                    rusqlite::params![study.id, lgbm_id],
                )?;
                Ok(())
            })
            .unwrap();
        let submit_lgbm = || {
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: lgbm_id.to_string(),
                    segment_seq: Some(2),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            )
        };
        assert!(matches!(submit_lgbm(), Err(JobsError::Conflict(_))));
        fstore
            .save_segment_combine_model(&qsuite_factor_service::SegmentCombineModelRecord {
                factor_id: lgbm_id,
                study_id: study.id,
                segment_seq: 2,
                input_factors: vec![],
                extra_factors: vec![],
                model_blob_sha256: lgbm_cont.clone(),
                folds: vec![qsuite_factor_types::combine::FoldSummary {
                    feature_neutralize: None,
                    fold_index: 0,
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
                    iterations_run: 1,
                    best_iteration: 1,
                    best_valid_loss: None,
                    neutralize_fallbacks: 0,
                    member_best_iterations: vec![],
                    selected_alpha: None,
                    active_features: None,
                    slice_seq: None,
                }],
                oos_predicted_cells: 2,
                created_at: String::new(),
            })
            .unwrap();
        let lgbm_rec = submit_lgbm().unwrap();
        let lgbm_req_json: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
                [lgbm_rec.task_id],
                |r| r.get(0),
            )
            .unwrap();
        let parsed_lgbm: FactorScoreExportSpec = serde_json::from_str(&lgbm_req_json).unwrap();
        assert_eq!(parsed_lgbm.factor_version_hash, lgbm_cont);

        // Segment 1 (non-continuation) rejects LGBM/GRU models whose train_end_date exceeds segment 1 end,
        // and Segment 2 accepts a valid non-rolling GRU or rejects empty folds.
        let lgbm_future_id = 704_i64;
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'lgbm_future', 'lgbm', NULL, 'lgbm_hash_704', NULL, NULL, 'combine', '2024-12-30', '2024-12-30')",
                    [lgbm_future_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_combine_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, combine_config_json, input_factors_json, extra_factors_json, model_blob_sha256, folds_json, feature_importance_json, oos_predicted_cells)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2025-01-03', ?2, '[]', '[]', ?3, '[]', '[]', 2)",
                    rusqlite::params![lgbm_future_id, lgbm_cfg, lgbm_base],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                    rusqlite::params![study.id, lgbm_future_id],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: lgbm_future_id.to_string(),
                    segment_seq: Some(1),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            ),
            Err(JobsError::Conflict(_))
        ));
        let gru_future_id = 703_i64;
        let gru_seg1_folds = serde_json::to_string(&vec![GruFoldSummary {
            feature_neutralize: None,
            fold_index: 0,
            slice_seq: None,
            train_start: dates[0],
            train_end: dates[1],
            valid_start: None,
            valid_end: None,
            pred_start: dates[0],
            pred_end: dates[1],
            train_samples: 1,
            valid_samples: 0,
            pred_samples: 1,
            pool: None,
            seeds: vec![],
        }])
        .unwrap();
        manager
            .db_pool()
            .write_tx(|tx| -> Result<()> {
                tx.execute(
                    "INSERT INTO factors(id, market, name, kind, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash, source, created_at, updated_at)
                     VALUES(?1, 'cn_a', 'gru_future', 'gru', NULL, 'gru_hash_703', NULL, NULL, 'gru', '2024-12-30', '2024-12-30')",
                    [gru_future_id],
                )?;
                tx.execute(
                    "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date, train_end_date, gru_config_json, extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells, factor_set_id)
                     VALUES(?1, 'all-stock', '000300.SH', 0, '2024-12-30', '2025-01-03', ?2, '[]', ?3, ?4, 2, NULL)",
                    rusqlite::params![gru_future_id, gru_cfg, base_sha, gru_seg1_folds],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                     VALUES(?1, ?2, 'accepted', 'seeded', '2024-12-30', '2024-12-30')",
                    rusqlite::params![study.id, gru_future_id],
                )?;
                Ok(())
            })
            .unwrap();
        assert!(matches!(
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: gru_future_id.to_string(),
                    segment_seq: Some(1),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            ),
            Err(JobsError::Conflict(_))
        ));
        // Empty folds on segment 1 (non-continuation) returns Invalid.
        assert!(matches!(
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: gru_id.to_string(),
                    segment_seq: Some(1),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            ),
            Err(JobsError::Invalid(_))
        ));
        // Segment 1 valid LGBM with empty folds returns Invalid (exercises lines 389-402).
        assert!(matches!(
            manager.submit_factor_score_export(
                &study.id.to_string(),
                SubmitFactorScoreExport {
                    factor: lgbm_id.to_string(),
                    segment_seq: Some(1),
                    start_date: None,
                    end_date: None,
                    top_k: 1,
                    bottom_k: 0,
                    format: ExportScoreFormat::Csv,
                },
            ),
            Err(JobsError::Invalid(_))
        ));
    }

    #[test]
    fn meta_combine_source_spec_version_hash_changes_when_child_sha_changes() {
        use qsuite_factor_types::combine::{CombineModelKind, FeaturePreprocess};
        use qsuite_factor_types::{BlobSha256, FactorSourceSpec};

        let make_spec = |child_sha: &str| FactorSourceSpec::Combine {
            factor_id: 100,
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsZscore,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: Some(3.0),
            train_universe: qsuite_eval::UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![
                FactorSourceSpec::Combine {
                    factor_id: 10,
                    model_kind: CombineModelKind::Linear,
                    preprocess: FeaturePreprocess::CsZscore,
                    sampling: None,
                    signal_ema_halflife: None,
                    post_neutralize: None,
                    feature_neutralize: None,
                    winsor_clip_sigma: Some(3.0),
                    train_universe: qsuite_eval::UniverseSpec::AllStock,
                    train_benchmark: "000300.SH".parse().unwrap(),
                    train_min_list_days: 0,
                    input_exprs: vec!["[steps]\noutput = 'close / open - 1'".into()],
                    extra_exprs: vec![],
                    ts_norm_window: None,
                    ts_zscore_col_indices: vec![],
                    leg_sources: vec![],
                    model_blob_sha256: BlobSha256::new(child_sha).unwrap(),
                },
                FactorSourceSpec::Expr {
                    factor_id: 2,
                    expr_toml: "[steps]\noutput = '(high - low) / close'".into(),
                },
                FactorSourceSpec::Gru {
                    factor_id: 3,
                    spec_hash: "gru_spec".into(),
                    train_universe: qsuite_eval::UniverseSpec::AllStock,
                    train_benchmark: "000300.SH".parse().unwrap(),
                    train_min_list_days: 0,
                    gru_config: Default::default(),
                    extra_factors: vec![],
                    model_blob_sha256: BlobSha256::new("c".repeat(64)).unwrap(),
                },
            ],
            model_blob_sha256: BlobSha256::new("f".repeat(64)).unwrap(),
        };
        let parent_sha = "f".repeat(64);
        let h1 = source_spec_version_hash(&make_spec(&"a".repeat(64)), "expr_h");
        let h2 = source_spec_version_hash(&make_spec(&"b".repeat(64)), "expr_h");
        assert_ne!(
            h1, parent_sha,
            "meta-combine version hash must fold child SHAs"
        );
        assert_ne!(
            h1, h2,
            "changing child leg SHA must change frozen source_spec_version_hash"
        );
    }
}
