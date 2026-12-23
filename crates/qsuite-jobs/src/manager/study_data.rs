use super::*;
use crate::cluster::WorkloadId;
use chrono::TimeDelta;
use qsuite_core::{SecurityId, TradeDate};
use qsuite_storage::{
    blobs::{put_blob, read_blob},
    tasks::{TaskKind, TaskPriority, TaskStore},
};
use qsuite_store::{encode_index_daily_bar_export_csv, encode_index_daily_bar_export_parquet};
use qsuite_worker_proto::{
    ComputeMarketStatsRequest, ComputeRequest, ComputeResponse, ExportScoreFormat,
    verify_blob_sha256,
};
use rusqlite::{OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

const MARKET_STATS_TARGET_KIND: &str = "market_stats";
const MARKET_STATS_TTL_HOURS: i64 = 24;
const MAX_INDEX_QUERY_SYMBOLS: usize = 50;

#[derive(Debug, Clone)]
pub struct StudyDataBounds {
    pub study_id: i64,
    pub segment_seq: i32,
    pub requested_start: TradeDate,
    pub requested_end: Option<TradeDate>,
    pub effective_end: TradeDate,
    pub unlocked_end_date: TradeDate,
    pub truncated_by_firewall: bool,
    pub day_count: u32,
}

#[derive(Debug, Clone)]
pub struct IndexDataExport {
    pub study_id: i64,
    pub symbols: Vec<String>,
    pub requested_start: TradeDate,
    pub requested_end: Option<TradeDate>,
    pub effective_end: TradeDate,
    pub unlocked_end_date: TradeDate,
    pub truncated_by_firewall: bool,
    pub format: ExportScoreFormat,
    pub row_count: u64,
    pub day_count: u32,
    pub file_sha256: String,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubmitMarketStatsExport {
    pub start_date: String,
    pub end_date: Option<String>,
    #[serde(default = "default_market_stats_format")]
    pub format: ExportScoreFormat,
}

fn default_market_stats_format() -> ExportScoreFormat {
    ExportScoreFormat::Parquet
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MarketStatsExportSpec {
    kind: String,
    market_manifest: String,
    start_date: String,
    requested_end: Option<String>,
    effective_end: String,
    unlocked_end_date: String,
    truncated_by_firewall: bool,
    format: ExportScoreFormat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MarketStatsExportResult {
    format: ExportScoreFormat,
    row_count: u64,
    day_count: u32,
    total_bytes: u64,
    file_sha256: String,
    chunks: Vec<ScoreExportChunkRef>,
    expires_at: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketStatsExportRecord {
    pub job_id: String,
    pub task_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub start_date: String,
    pub requested_end: Option<String>,
    pub effective_end: String,
    pub unlocked_end_date: String,
    pub truncated_by_firewall: bool,
    pub format: ExportScoreFormat,
    pub status: String,
    pub cache_hit: bool,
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

fn parse_market_stats_task_id(id: &str) -> Option<i64> {
    let raw = id.strip_prefix("ms_").unwrap_or(id);
    raw.parse::<i64>().ok().filter(|&n| n > 0)
}

fn export_status_str(task_status: &str) -> String {
    match task_status {
        "completed" => "succeeded".to_owned(),
        other => other.to_owned(),
    }
}

fn is_expired(expires_at: &str) -> bool {
    DateTime::parse_from_rfc3339(expires_at)
        .map(|dt| Utc::now() > dt.with_timezone(&Utc))
        .unwrap_or(true)
}

pub(super) fn resolve_unlocked_end(
    study: &qsuite_factor_service::StudyRecord,
    calendar_last: TradeDate,
) -> Result<(i32, TradeDate)> {
    let seg_seq = study.current_segment_seq;
    let seg = study
        .segments
        .iter()
        .find(|s| s.seq == seg_seq)
        .ok_or_else(|| JobsError::Invalid(format!("current segment {seg_seq} not found")))?;
    let seg_end = seg
        .end_date
        .as_deref()
        .map(|d| parse_iso_date("segment.end_date", d))
        .transpose()?;
    Ok((seg_seq, seg_end.unwrap_or(calendar_last).min(calendar_last)))
}

fn load_market_stats_row(
    conn: &rusqlite::Connection,
    task_id: i64,
    study_id: i64,
    max_segment_seq: i32,
) -> Result<Option<(MarketStatsExportRecord, Option<MarketStatsExportResult>)>> {
    type RowTuple = (
        i64,
        i64,
        i32,
        String,
        Option<String>,
        String,
        String,
        Option<String>,
        Option<String>,
    );
    let row: Option<RowTuple> = conn
        .query_row(
            "SELECT e.task_id, e.study_id, e.segment_seq, e.request_json,
                    e.result_summary_json, t.status, t.created_at, t.finished_at, t.error_message
             FROM factor_eval_tasks e
             JOIN tasks t USING(task_id)
             WHERE e.task_id = ?1 AND e.study_id = ?2 AND e.segment_seq <= ?3
               AND json_extract(e.request_json, '$.kind') = ?4",
            params![task_id, study_id, max_segment_seq, MARKET_STATS_TARGET_KIND],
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
                ))
            },
        )
        .optional()?;
    let Some((
        tid,
        sid,
        seg_seq,
        request_json,
        result_json,
        status,
        created_at,
        finished_at,
        error,
    )) = row
    else {
        return Ok(None);
    };
    let spec: MarketStatsExportSpec = serde_json::from_str(&request_json)?;
    let parsed_res = result_json
        .as_deref()
        .map(serde_json::from_str::<MarketStatsExportResult>)
        .transpose()?;
    let record = MarketStatsExportRecord {
        job_id: format!("ms_{tid}"),
        task_id: tid,
        study_id: sid,
        segment_seq: seg_seq,
        start_date: spec.start_date,
        requested_end: spec.requested_end,
        effective_end: spec.effective_end,
        unlocked_end_date: spec.unlocked_end_date,
        truncated_by_firewall: spec.truncated_by_firewall,
        format: spec.format,
        status: export_status_str(&status),
        cache_hit: false,
        created_at,
        finished_at,
        error,
        row_count: parsed_res.as_ref().map(|r| r.row_count),
        day_count: parsed_res.as_ref().map(|r| r.day_count),
        total_bytes: parsed_res.as_ref().map(|r| r.total_bytes),
        file_sha256: parsed_res.as_ref().map(|r| r.file_sha256.clone()),
        chunk_count: parsed_res.as_ref().map(|r| r.chunks.len()),
        expires_at: parsed_res.as_ref().map(|r| r.expires_at.clone()),
    };
    Ok(Some((record, parsed_res)))
}

fn find_cached_market_stats(
    conn: &rusqlite::Connection,
    blobs_dir: &Path,
    market_manifest: &str,
    start_date: &str,
    effective_end: &str,
    format: ExportScoreFormat,
) -> Result<Option<MarketStatsExportResult>> {
    let fmt = match format {
        ExportScoreFormat::Parquet => "parquet",
        ExportScoreFormat::Csv => "csv",
    };
    let mut stmt = conn.prepare(
        "SELECT e.result_summary_json
         FROM factor_eval_tasks e
         JOIN tasks t USING(task_id)
         WHERE t.status = 'completed'
           AND json_extract(e.request_json, '$.kind') = ?1
           AND json_extract(e.request_json, '$.market_manifest') = ?2
           AND json_extract(e.request_json, '$.start_date') = ?3
           AND json_extract(e.request_json, '$.effective_end') = ?4
           AND json_extract(e.request_json, '$.format') = ?5
           AND e.result_summary_json IS NOT NULL
         ORDER BY e.task_id DESC
         LIMIT 5",
    )?;
    let rows = stmt.query_map(
        params![
            MARKET_STATS_TARGET_KIND,
            market_manifest,
            start_date,
            effective_end,
            fmt
        ],
        |r| r.get::<_, String>(0),
    )?;
    for row in rows {
        let json = row?;
        if let Ok(res) = serde_json::from_str::<MarketStatsExportResult>(&json)
            && !is_expired(&res.expires_at)
            && res.chunks.iter().all(|c| {
                qsuite_storage::blobs::blob_path(blobs_dir, &c.sha256).is_ok_and(|p| p.is_file())
            })
        {
            return Ok(Some(res));
        }
    }
    Ok(None)
}

pub(crate) fn active_market_stats_blob_hashes_in(
    db: &rusqlite::Connection,
) -> Result<std::collections::BTreeSet<String>> {
    let mut keep = std::collections::BTreeSet::new();
    let has_table: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_eval_tasks')",
        [],
        |r| r.get(0),
    )?;
    if !has_table {
        return Ok(keep);
    }
    let mut stmt = db.prepare(
        "SELECT result_summary_json FROM factor_eval_tasks
         WHERE json_extract(request_json, '$.kind') = ?1
           AND result_summary_json IS NOT NULL",
    )?;
    let rows = stmt.query_map([MARKET_STATS_TARGET_KIND], |r| r.get::<_, String>(0))?;
    for row in rows {
        let json = row?;
        if let Ok(res) = serde_json::from_str::<MarketStatsExportResult>(&json)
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
    pub fn resolve_study_data_bounds(
        &self,
        study_target: &str,
        start_date: &str,
        end_date: Option<&str>,
    ) -> Result<StudyDataBounds> {
        let study = self.factor_service().resolve_study(Some(study_target))?;
        if study.market != "cn_a" {
            return Err(JobsError::Invalid(format!(
                "study data queries support cn_a studies only (got {:?})",
                study.market
            )));
        }
        let calendar = self
            .inner
            .market_data
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let (segment_seq, unlocked_end_date) = resolve_unlocked_end(&study, calendar.last())?;
        let requested_start = parse_iso_date("start_date", start_date)?;
        let requested_end = end_date
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| parse_iso_date("end_date", s))
            .transpose()?;
        let truncated_by_firewall = requested_end.is_some_and(|e| e > unlocked_end_date);
        let effective_end = requested_end.map_or(unlocked_end_date, |e| e.min(unlocked_end_date));
        if requested_start > effective_end {
            return Err(JobsError::Invalid(if truncated_by_firewall {
                format!(
                    "start_date {requested_start} exceeds unlocked segment end_date {unlocked_end_date} after firewall truncation"
                )
            } else {
                format!("start_date {requested_start} exceeds end_date {effective_end}")
            }));
        }
        let all_dates = calendar.dates();
        let a = all_dates.partition_point(|&d| d < requested_start);
        let b = all_dates.partition_point(|&d| d <= effective_end);
        let day_count = b.saturating_sub(a) as u32;
        if day_count == 0 {
            return Err(JobsError::Invalid(
                "no trading days in requested date range".into(),
            ));
        }
        Ok(StudyDataBounds {
            study_id: study.id,
            segment_seq,
            requested_start,
            requested_end,
            effective_end,
            unlocked_end_date,
            truncated_by_firewall,
            day_count,
        })
    }

    pub fn query_study_index_data(
        &self,
        study_target: &str,
        symbols: &[String],
        start_date: &str,
        end_date: Option<&str>,
        format: ExportScoreFormat,
    ) -> Result<IndexDataExport> {
        let bounds = self.resolve_study_data_bounds(study_target, start_date, end_date)?;
        let mut requested = BTreeSet::new();
        for raw in symbols {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                continue;
            }
            let id: SecurityId = trimmed
                .parse()
                .map_err(|_| JobsError::Invalid(format!("invalid index symbol: {trimmed:?}")))?;
            requested.insert(id);
        }
        if requested.is_empty() || requested.len() > MAX_INDEX_QUERY_SYMBOLS {
            return Err(JobsError::Invalid(format!(
                "symbols must contain between 1 and {MAX_INDEX_QUERY_SYMBOLS} index IDs"
            )));
        }
        let store = &self.inner.market_data;
        let all_bars = store
            .read_index_daily_bar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let available: BTreeSet<SecurityId> = all_bars.iter().map(|b| b.index_id).collect();
        let missing: Vec<String> = requested
            .iter()
            .filter(|id| !available.contains(id))
            .map(ToString::to_string)
            .collect();
        if !missing.is_empty() {
            let avail_list: Vec<String> = available.iter().map(ToString::to_string).collect();
            return Err(JobsError::Invalid(format!(
                "unknown index symbol(s): {} (available: {})",
                missing.join(", "),
                avail_list.join(", ")
            )));
        }
        let mut filtered: Vec<_> = all_bars
            .into_iter()
            .filter(|b| {
                requested.contains(&b.index_id)
                    && b.trade_date >= bounds.requested_start
                    && b.trade_date <= bounds.effective_end
            })
            .collect();
        filtered.sort_by_key(|b| (b.index_id, b.trade_date));
        let unique_days: BTreeSet<_> = filtered.iter().map(|b| b.trade_date).collect();
        let bytes = match format {
            ExportScoreFormat::Parquet => encode_index_daily_bar_export_parquet(&filtered)
                .map_err(|e| JobsError::External(e.to_string()))?,
            ExportScoreFormat::Csv => encode_index_daily_bar_export_csv(&filtered)
                .map_err(|e| JobsError::External(e.to_string()))?,
        };
        let file_sha256 = format!("{:x}", Sha256::digest(&bytes));
        Ok(IndexDataExport {
            study_id: bounds.study_id,
            symbols: requested.iter().map(ToString::to_string).collect(),
            requested_start: bounds.requested_start,
            requested_end: bounds.requested_end,
            effective_end: bounds.effective_end,
            unlocked_end_date: bounds.unlocked_end_date,
            truncated_by_firewall: bounds.truncated_by_firewall,
            format,
            row_count: filtered.len() as u64,
            day_count: unique_days.len() as u32,
            file_sha256,
            bytes,
        })
    }

    pub fn submit_market_stats_export_for_actor(
        &self,
        actor: &TaskActor,
        study_target: &str,
        input: SubmitMarketStatsExport,
    ) -> Result<MarketStatsExportRecord> {
        let bounds = self.resolve_study_data_bounds(
            study_target,
            &input.start_date,
            input.end_date.as_deref(),
        )?;
        let market_manifest = format!(
            "{:x}",
            Sha256::digest(std::fs::read(self.inner.market_data.manifest_path())?)
        );
        let start_str = bounds.requested_start.to_string();
        let requested_end_str = bounds.requested_end.map(|d| d.to_string());
        let effective_end_str = bounds.effective_end.to_string();
        let unlocked_end_str = bounds.unlocked_end_date.to_string();
        let spec = MarketStatsExportSpec {
            kind: MARKET_STATS_TARGET_KIND.to_owned(),
            market_manifest: market_manifest.clone(),
            start_date: start_str.clone(),
            requested_end: requested_end_str.clone(),
            effective_end: effective_end_str.clone(),
            unlocked_end_date: unlocked_end_str.clone(),
            truncated_by_firewall: bounds.truncated_by_firewall,
            format: input.format,
        };
        let request_json = serde_json::to_string(&spec)?;
        let blobs_dir = self.layout().blobs_dir();
        let now_dt = Utc::now();
        let now = timestamp(now_dt);
        let refreshed_expiry = timestamp(now_dt + TimeDelta::hours(MARKET_STATS_TTL_HOURS));

        let (task_id, cached_res) = self.db_pool().write_tx(|tx| {
            let current = FactorService::resolve_study_in(tx, Some(&bounds.study_id.to_string()))?;
            let (_, cur_unlocked) = resolve_unlocked_end(&current, bounds.unlocked_end_date)?;
            if bounds.effective_end > cur_unlocked {
                return Err(JobsError::Conflict(
                    "effective_end exceeds current unlocked segment".into(),
                ));
            }
            let cached = find_cached_market_stats(
                tx,
                &blobs_dir,
                &market_manifest,
                &start_str,
                &effective_end_str,
                input.format,
            )?;
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::FactorEval,
                &format!("Market stats {start_str}..{effective_end_str}"),
                Some(bounds.study_id),
                TaskPriority::Normal,
                None,
                actor.submitted_by(),
                &now,
            )?;
            if let Some(mut res) = cached {
                res.expires_at = refreshed_expiry.clone();
                let res_json = serde_json::to_string(&res)?;
                tx.execute(
                    "INSERT INTO factor_eval_tasks(
                        task_id, mining_arena_id, study_id, segment_seq, factor_id,
                        target_kind, request_json, result_summary_json, created_at, updated_at
                    ) VALUES (?1, NULL, ?2, ?3, NULL, 'expr', ?4, ?5, ?6, ?6)",
                    params![
                        task_id,
                        bounds.study_id,
                        bounds.segment_seq,
                        request_json,
                        res_json,
                        now
                    ],
                )?;
                tx.execute(
                    "UPDATE tasks
                     SET status = 'completed', stage = 'completed',
                         started_at = ?1, finished_at = ?1, updated_at = ?1
                     WHERE task_id = ?2",
                    params![now, task_id],
                )?;
                Ok::<_, JobsError>((task_id, Some(res)))
            } else {
                tx.execute(
                    "INSERT INTO factor_eval_tasks(
                        task_id, mining_arena_id, study_id, segment_seq, factor_id,
                        target_kind, request_json, created_at, updated_at
                    ) VALUES (?1, NULL, ?2, ?3, NULL, 'expr', ?4, ?5, ?5)",
                    params![
                        task_id,
                        bounds.study_id,
                        bounds.segment_seq,
                        request_json,
                        now
                    ],
                )?;
                Ok::<_, JobsError>((task_id, None))
            }
        })?;
        if cached_res.is_none() {
            self.wake_tasks();
        }
        let cache_hit = cached_res.is_some();
        Ok(MarketStatsExportRecord {
            job_id: format!("ms_{task_id}"),
            task_id,
            study_id: bounds.study_id,
            segment_seq: bounds.segment_seq,
            start_date: start_str,
            requested_end: requested_end_str,
            effective_end: effective_end_str,
            unlocked_end_date: unlocked_end_str,
            truncated_by_firewall: bounds.truncated_by_firewall,
            format: input.format,
            status: if cache_hit {
                "succeeded".to_owned()
            } else {
                "queued".to_owned()
            },
            cache_hit,
            created_at: now.clone(),
            finished_at: cache_hit.then_some(now),
            error: None,
            row_count: cached_res.as_ref().map(|r| r.row_count),
            day_count: cached_res.as_ref().map(|r| r.day_count),
            total_bytes: cached_res.as_ref().map(|r| r.total_bytes),
            file_sha256: cached_res.as_ref().map(|r| r.file_sha256.clone()),
            chunk_count: cached_res.as_ref().map(|r| r.chunks.len()),
            expires_at: cached_res.as_ref().map(|r| r.expires_at.clone()),
        })
    }

    pub fn get_market_stats_export(
        &self,
        study_target: &str,
        id: &str,
    ) -> Result<MarketStatsExportRecord> {
        let task_id = parse_market_stats_task_id(id)
            .ok_or_else(|| JobsError::NotFound("market-stats export"))?;
        let study = self.factor_service().resolve_study(Some(study_target))?;
        let conn = self.db_pool().read();
        load_market_stats_row(&conn, task_id, study.id, study.current_segment_seq)?
            .map(|(rec, _)| rec)
            .ok_or(JobsError::NotFound("market-stats export"))
    }

    pub async fn cancel_market_stats_export_for_actor(
        &self,
        actor: &TaskActor,
        study_target: String,
        id: String,
    ) -> Result<MarketStatsExportRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let task_id = parse_market_stats_task_id(&id)
                .ok_or(JobsError::NotFound("market-stats export"))?;
            let study = m.factor_service().resolve_study(Some(&study_target))?;
            {
                let conn = m.db_pool().read();
                if load_market_stats_row(&conn, task_id, study.id, study.current_segment_seq)?
                    .is_none()
                {
                    return Err(JobsError::NotFound("market-stats export"));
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
            load_market_stats_row(&conn, task_id, study.id, study.current_segment_seq)?
                .map(|(rec, _)| rec)
                .ok_or(JobsError::NotFound("market-stats export"))
        })
        .await
    }

    pub fn read_market_stats_export_chunk(
        &self,
        study_target: &str,
        id: &str,
        part: usize,
    ) -> Result<ScoreExportChunkRead> {
        let task_id = parse_market_stats_task_id(id)
            .ok_or_else(|| JobsError::NotFound("market-stats export"))?;
        let study = self.factor_service().resolve_study(Some(study_target))?;
        let (rec, res) = {
            let conn = self.db_pool().read();
            load_market_stats_row(&conn, task_id, study.id, study.current_segment_seq)?
                .ok_or(JobsError::NotFound("market-stats export"))?
        };
        if rec.status != "succeeded" {
            return Err(JobsError::Conflict(format!(
                "market-stats export is not ready (status={})",
                rec.status
            )));
        }
        let res = res.ok_or_else(|| JobsError::Conflict("missing market-stats metadata".into()))?;
        if is_expired(&res.expires_at) {
            return Ok(ScoreExportChunkRead::Expired(format!(
                "market-stats export {id} expired at {}",
                res.expires_at
            )));
        }
        let chunk = res
            .chunks
            .get(part)
            .ok_or(JobsError::NotFound("market-stats chunk"))?;
        let bytes = read_blob(&self.layout().blobs_dir(), &chunk.sha256).map_err(|e| {
            JobsError::External(format!("failed to read market-stats chunk {part}: {e}"))
        })?;
        verify_blob_sha256(&bytes, &chunk.sha256)
            .map_err(|e| JobsError::External(format!("market-stats chunk corrupted: {e}")))?;
        if bytes.len() != chunk.size as usize {
            return Err(JobsError::External(format!(
                "market-stats chunk {part} size mismatch"
            )));
        }
        Ok(ScoreExportChunkRead::Ok {
            bytes,
            sha256: chunk.sha256.clone(),
        })
    }

    pub(super) async fn run_market_stats_export(
        &self,
        task_id: i64,
        study_id: i64,
        request_json: String,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        let spec: MarketStatsExportSpec = serde_json::from_str(&request_json)?;
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = ctx.control_signal();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                let study = m
                    .factor_service()
                    .resolve_study(Some(&study_id.to_string()))?;
                let calendar = m
                    .inner
                    .market_data
                    .read_trading_calendar()
                    .map_err(|e| JobsError::External(e.to_string()))?;
                let (_, unlocked_end) = resolve_unlocked_end(&study, calendar.last())?;
                let effective_end = parse_iso_date("effective_end", &spec.effective_end)?;
                if effective_end > unlocked_end {
                    return Err(JobsError::Conflict(
                        "effective_end exceeds current unlocked segment".into(),
                    ));
                }
                let start_date = parse_iso_date("start_date", &spec.start_date)?;
                let req = ComputeRequest::ComputeMarketStats(Box::new(ComputeMarketStatsRequest {
                    market_manifest: spec.market_manifest.clone(),
                    start_date,
                    end_date: effective_end,
                    format: spec.format,
                }));
                let out = m.with_backend(
                    WorkloadId::FactorEval(task_id as u64),
                    rx,
                    drain,
                    None,
                    |backend| {
                        let demand = qsuite_worker_proto::ComputeDemandSpec::from_request(&req, 64);
                        let units = req.estimated_units().max(1);
                        backend.report_supply_spec("market_stats", demand.clone(), units, 1);
                        let res = backend.execute_request(req, &stop);
                        backend.report_supply_spec("market_stats", demand, 0, 0);
                        match res.map_err(|e| JobsError::External(e.to_string()))? {
                            ComputeResponse::MarketStatsComputed(out) => Ok(*out),
                            _ => Err(JobsError::External(
                                "unexpected market-stats response".into(),
                            )),
                        }
                    },
                )?;
                if out.payload.len() as u64 != out.total_bytes {
                    return Err(JobsError::External(
                        "market-stats payload length mismatch".into(),
                    ));
                }
                let actual_sha = format!("{:x}", Sha256::digest(&out.payload));
                if actual_sha != out.file_sha256 {
                    return Err(JobsError::External(
                        "market-stats file SHA-256 mismatch".into(),
                    ));
                }
                let sum_sizes: u64 = out.chunk_sizes.iter().map(|&s| u64::from(s)).sum();
                if sum_sizes != out.total_bytes {
                    return Err(JobsError::External(
                        "market-stats chunk sizes mismatch".into(),
                    ));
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
                let expires_at = timestamp(now + TimeDelta::hours(MARKET_STATS_TTL_HOURS));
                let result = MarketStatsExportResult {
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
