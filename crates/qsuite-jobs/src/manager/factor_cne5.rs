//! Study-scoped, on-demand stock signal diagnostics. Only task identities and
//! the compact summary cross SQLite. Model and curve bytes travel as attachments.
use super::*;
use crate::cluster::WorkloadId;
use qsuite_core::cne5::{Cne5ReturnKind, SPEC_VERSION};
use qsuite_eval::EvalConfig;
use qsuite_factor_service::{Cne5Archive, FactorRecord};
use qsuite_factor_types::FactorSourceSpec;
use qsuite_storage::{
    blobs::{put_blob, read_blob},
    tasks::{TaskPriority, TaskStore},
};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, CancelSource, ComputeDemandSpec, ComputeRequest, ComputeResponse,
    EvalFactorCne5Request, pack_wire_factor_source, verify_blob_sha256,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Cne5Query {
    pub segment: Option<i32>,
    pub ret_kind: Option<Cne5ReturnKind>,
    pub daily: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cne5Backfill {
    pub segment: i32,
    pub scope: Option<String>,
    pub ret_kind: Option<Cne5ReturnKind>,
    pub factor_ids: Option<Vec<i64>>,
    pub after: Option<i64>,
    pub limit: Option<usize>,
    pub apply: Option<bool>,
}

#[derive(Serialize, Deserialize)]
struct Cne5Task {
    kind: String,
    ret_kind: Cne5ReturnKind,
    window_hash: String,
    market_manifest: String,
    spec_hash: String,
}

struct Window {
    study: StudyRecord,
    seq: i32,
    ret_kind: Cne5ReturnKind,
    eval: EvalConfig,
    end: TradeDate,
    pin: crate::cluster::ManifestPin,
    latest: TradeDate,
    spec_hash: String,
}

fn check_study(study: &StudyRecord, seq: i32, write: bool) -> Result<()> {
    if study.market != "cn_a" || matches!(study.universe.as_str(), "all-etf" | "all_etf") {
        return Err(JobsError::Invalid(
            "CNE5 requires cn_a stocks; crypto and all-etf are unsupported".into(),
        ));
    }
    if seq < 1 || seq > study.current_segment_seq || study.segment(seq).is_none() {
        return Err(JobsError::Conflict(format!(
            "segment {seq} is not unlocked"
        )));
    }
    if write && study.status != StudyStatus::Active {
        return Err(JobsError::Conflict(format!(
            "study {} is read-only",
            study.name
        )));
    }
    Ok(())
}

const MISSING_TABLES: &str =
    "CNE5 requires cne5_exposure and cne5_factor_return; run qdata build --only cne5";

impl Window {
    fn snapshot(
        manager: &JobManager,
        manifest_id: Option<&str>,
    ) -> Result<
        Option<(
            crate::cluster::ManifestPin,
            DataStore,
            qsuite_store::Manifest,
        )>,
    > {
        // Coordinate selection with market GC until a durable checkpoint owns the snapshot.
        let pin = match manifest_id {
            Some(id) => manager.inner.cluster.pin_manifest(id.to_owned()),
            None => match manager
                .inner
                .cluster
                .pin_current_manifest()
                .map_err(|e| JobsError::External(e.to_string()))?
            {
                Some(pin) => pin,
                None => return Ok(None),
            },
        };
        let (_, snapshot) = manager
            .inner
            .market_data
            .open_snapshot(Some(pin.manifest_id()))
            .map_err(|e| JobsError::External(e.to_string()))?;
        let manifest = snapshot
            .read_manifest()
            .map_err(|e| JobsError::External(e.to_string()))?;
        if !manifest.cne5_available() {
            return Ok(None);
        }
        Ok(Some((pin, snapshot, manifest)))
    }

    fn load(
        manager: &JobManager,
        study: StudyRecord,
        seq: i32,
        ret_kind: Cne5ReturnKind,
        manifest_id: Option<&str>,
    ) -> Result<Option<Self>> {
        let Some((pin, snapshot, manifest)) = Self::snapshot(manager, manifest_id)? else {
            return Ok(None);
        };
        let latest = manifest
            .latest_trade_date()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let (_, unlocked) = study_data::resolve_unlocked_end(&study, latest)?;
        let mut eval = qsuite_research::segment_template(&study, seq)?;
        let end = eval.end.unwrap_or(unlocked).min(unlocked);
        if end < eval.start {
            return Err(JobsError::Invalid(
                "no visible CNE5 data in this segment".into(),
            ));
        }
        eval.end = Some(end);
        let calendar = snapshot
            .read_trading_calendar()
            .map_err(|e| JobsError::External(e.to_string()))?;
        let spec_hash =
            qsuite_eval::cne5::spec_hash(&manifest, &calendar, eval.start, end, ret_kind)
                .map_err(JobsError::Invalid)?;
        Ok(Some(Self {
            study,
            seq,
            ret_kind,
            eval,
            end,
            pin,
            latest,
            spec_hash,
        }))
    }

    fn cached(&self, store: &FactorService, id: i64) -> Result<Option<Cne5Archive>> {
        let entry = store.get_factor_cne5(self.study.id, self.seq, id, &self.spec_hash)?;
        if let Some(r) = &entry
            && (r.start_date != self.eval.start
                || r.end_date != self.end
                || r.ret_kind != self.ret_kind)
        {
            return Err(JobsError::Conflict(
                "CNE5 archive does not match the requested segment".into(),
            ));
        }
        Ok(entry)
    }

    fn enqueue(
        &self,
        tx: &Transaction<'_>,
        actor: &TaskActor,
        factor: &FactorRecord,
    ) -> Result<Value> {
        let sid = self.study.id;
        let id = factor.id;
        let inputs = FactorService::factor_cne5_inputs_in(tx, &self.study, self.seq, id, self.end)?;
        let spec = Cne5Task {
            kind: "factor_cne5".into(),
            ret_kind: self.ret_kind,
            window_hash: inputs.window_hash,
            market_manifest: self.pin.manifest_id().to_owned(),
            spec_hash: self.spec_hash.clone(),
        };
        let active=tx.query_row(
            "SELECT t.task_id,t.status FROM tasks t JOIN factor_eval_tasks e USING(task_id)
             WHERE t.study_id=?1 AND t.kind='factor_eval' AND t.status IN ('queued','running')
             AND e.segment_seq=?2 AND e.factor_id=?3 AND json_extract(e.request_json,'$.kind')='factor_cne5'
             AND json_extract(e.request_json,'$.spec_hash')=?4 AND json_extract(e.request_json,'$.window_hash')=?5
             ORDER BY t.task_id LIMIT 1",params![sid,self.seq,id,spec.spec_hash,spec.window_hash],
            |r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?))).optional()?;
        let (task_id, status) = if let Some(active) = active {
            active
        } else {
            let stamp = timestamp(Utc::now());
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::FactorEval,
                &format!("CNE5 诊断 · #{id}"),
                Some(sid),
                TaskPriority::Normal,
                None,
                actor.submitted_by(),
                &stamp,
            )?;
            tx.execute(
                "INSERT INTO factor_eval_tasks(task_id,study_id,segment_seq,factor_id,target_kind,request_json,created_at,updated_at)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?7)",
                params![task_id,sid,self.seq,id,factor.kind.to_string(),serde_json::to_string(&spec)?,stamp])?;
            let cursor = tasks::initial_checkpoint_cursor_in(tx, task_id, TaskKind::FactorEval)?;
            TaskStore::bind_new_task_snapshot_in(
                tx,
                task_id,
                spec.market_manifest.as_str(),
                &cursor,
                &stamp,
            )?;
            (task_id, "queued".to_owned())
        };
        Ok(
            json!({"task_id":task_id,"status":status,"factor_id":id,"segment_seq":self.seq,"ret_kind":self.ret_kind}),
        )
    }

    fn recheck(&self, tx: &Transaction<'_>) -> Result<()> {
        let current = FactorService::resolve_study_in(tx, Some(&self.study.id.to_string()))?;
        check_study(&current, self.seq, true)?;
        if self.study != current {
            return Err(JobsError::Conflict(
                "study changed during CNE5 submission".into(),
            ));
        }
        Ok(())
    }
}

fn require_tables(window: Option<Window>) -> Result<Window> {
    window.ok_or_else(|| JobsError::Invalid(MISSING_TABLES.into()))
}

fn require_writer(actor: &TaskActor) -> Result<()> {
    if matches!(actor, TaskActor::ReadOnly) {
        return Err(JobsError::Forbidden(
            "read-only actor cannot submit CNE5 tasks".into(),
        ));
    }
    Ok(())
}

impl Cne5Backfill {
    fn set_id(&self) -> Result<Option<i64>> {
        match self.scope.as_deref().unwrap_or("accepted") {
            "accepted" => Ok(None),
            scope => scope
                .strip_prefix("factor-set:")
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|id| *id > 0)
                .map(Some)
                .ok_or_else(|| {
                    JobsError::Invalid("scope must be accepted or factor-set:<ID>".into())
                }),
        }
    }

    fn page(&self, db: &Connection, sid: i64, limit: usize) -> Result<Vec<i64>> {
        if let Some(ids) = &self.factor_ids {
            if self.scope.is_some() || self.after.is_some() || self.limit.is_some() {
                return Err(JobsError::Invalid(
                    "factor_ids cannot be combined with scope, after or limit".into(),
                ));
            }
            if !(1..=100).contains(&ids.len()) || ids.iter().any(|id| *id <= 0) {
                return Err(JobsError::Invalid(
                    "factor_ids requires 1..=100 positive IDs".into(),
                ));
            }
            let mut query = db.prepare(
                "SELECT factor_id FROM study_factors WHERE study_id=?1
                 AND factor_id IN (SELECT value FROM json_each(?2)) ORDER BY factor_id",
            )?;
            let page: Vec<i64> = query
                .query_map(params![sid, serde_json::to_string(ids)?], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            if page.len() != ids.len() {
                return Err(JobsError::Invalid(
                    "factor_ids must be unique members of this study".into(),
                ));
            }
            return Ok(page);
        }
        let after = self.after.unwrap_or_default();
        if let Some(set) = self.set_id()? {
            let ready:Option<String>=db.query_row("SELECT coalesce((SELECT t.status FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                WHERE fst.set_id=s.id ORDER BY fst.task_id DESC LIMIT 1),'completed')
                FROM study_factor_sets s WHERE s.study_id=?1 AND s.id=?2",
                params![sid,set], |r|r.get(0)).optional()?;
            match ready.as_deref() {
                None => return Err(JobsError::NotFound("study factor set")),
                Some("completed") => {}
                _ => return Err(JobsError::Conflict("factor set is not ready".into())),
            }
            let mut stmt = db.prepare(
                "SELECT DISTINCT i.factor_id FROM study_factor_set_current_items i
                WHERE i.set_id=?1 AND i.factor_id>?2 ORDER BY i.factor_id LIMIT ?3",
            )?;
            return Ok(stmt
                .query_map(params![set, after, limit], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?);
        }
        let mut stmt = db.prepare(
            "SELECT factor_id FROM study_factors WHERE study_id=?1 AND status='accepted'
            AND factor_id>?2 ORDER BY factor_id LIMIT ?3",
        )?;
        Ok(stmt
            .query_map(params![sid, after, limit], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }
}

impl JobManager {
    /// Bind only the requested study window. Ordinary screens never open a risk snapshot.
    pub fn factor_screening_service(
        &self,
        target: Option<&str>,
        segment: Option<i32>,
        filter: &qsuite_factor_service::Cne5Filter,
        sort: bool,
    ) -> Result<FactorService> {
        filter
            .validate(sort)
            .map_err(|e| JobsError::Invalid(e.into()))?;
        let store = self.factor_service();
        if filter.is_empty() && !sort {
            return Ok(store);
        }
        let target =
            target.ok_or_else(|| JobsError::Invalid("CNE5 screening requires study_id".into()))?;
        let study = store.resolve_study(Some(target))?;
        let seq = segment.unwrap_or(study.current_segment_seq);
        check_study(&study, seq, false)?;
        let window = Window::load(self, study, seq, filter.effective_ret_kind(), None)
            .map_err(|e| match e {
                JobsError::Invalid(msg) => JobsError::Conflict(msg),
                other => other,
            })?
            .ok_or_else(|| JobsError::Conflict(MISSING_TABLES.into()))?;
        Ok(store.with_cne5_window(qsuite_factor_service::Cne5Window {
            study_id: window.study.id,
            segment: seq,
            ret_kind: window.ret_kind,
            spec_hash: window.spec_hash,
            end: window.end,
        }))
    }

    pub(super) fn factor_set_screening_service(
        &self,
        target: &str,
        spec: &qsuite_factor_service::FactorSetFilterSpec,
    ) -> Result<FactorService> {
        let sort = spec.sort_by.requires_cne5();
        if !spec.is_rolling() && !spec.is_point_in_time() {
            return self.factor_screening_service(Some(target), None, &spec.cne5, sort);
        }
        spec.cne5
            .validate(sort)
            .map_err(|e| JobsError::Invalid(e.into()))?;
        let store = self.factor_service();
        if spec.uses_cne5() {
            let study = store.resolve_study(Some(target))?;
            check_study(&study, study.current_segment_seq, false)?;
            // The worker validates each causal window. Later trading sessions
            // must not affect eligibility for a historical interval.
            let (_pin, _, manifest) = Window::snapshot(self, None)?
                .ok_or_else(|| JobsError::Conflict(MISSING_TABLES.into()))?;
            qsuite_eval::cne5::check_signal_inputs(&manifest).map_err(JobsError::Conflict)?;
        }
        Ok(store)
    }

    fn cne5_result(&self, id: i64, entry: Cne5Archive, daily: bool) -> Result<Value> {
        let mut result = json!({"status":"completed","factor_id":id,"study_id":entry.study_id,
            "segment_seq":entry.segment_seq,"start_date":entry.start_date,"end_date":entry.end_date,
            "data_latest_date":entry.data_latest_date,"universe":entry.universe,"ret_kind":entry.ret_kind,
            "cne5_spec_hash":entry.cne5_spec_hash,"cne5_spec_version":SPEC_VERSION,
            "eval_config_hash":entry.eval_config_hash,"summary":entry.summary});
        if daily {
            let data = read_blob(&self.layout().blobs_dir(), &entry.daily_blob_sha256)?;
            verify_blob_sha256(&data, &entry.daily_blob_sha256)
                .map_err(|e| JobsError::External(e.to_string()))?;
            let days =
                qsuite_risk_cne5::codec::decode_daily(&data, entry.start_date, entry.end_date)
                    .map_err(JobsError::External)?;
            if days.len() != entry.summary.valid_days {
                return Err(JobsError::External("CNE5 curve length mismatch".into()));
            }
            result["daily"] = serde_json::to_value(days)?;
        }
        Ok(result)
    }

    pub fn get_factor_cne5(&self, target: &str, id: i64, input: Cne5Query) -> Result<Value> {
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        let seq = input.segment.unwrap_or(study.current_segment_seq);
        check_study(&study, seq, false)?;
        store.get_factor_in_study(Some(study.id), &id.to_string())?;
        if let Some(window) =
            Window::load(self, study, seq, input.ret_kind.unwrap_or_default(), None)?
            && let Some(entry) = window.cached(&store, id)?
        {
            return self.cne5_result(id, entry, input.daily.unwrap_or(false));
        }
        Ok(json!({"status":"missing","factor_id":id,"segment_seq":seq}))
    }

    pub fn submit_factor_cne5_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        id: i64,
        input: Cne5Query,
    ) -> Result<Value> {
        require_writer(actor)?;
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        let seq = input.segment.unwrap_or(study.current_segment_seq);
        check_study(&study, seq, true)?;
        let window = require_tables(Window::load(
            self,
            study,
            seq,
            input.ret_kind.unwrap_or_default(),
            None,
        )?)?;
        let factor = store.get_factor_in_study(Some(window.study.id), &id.to_string())?;
        if let Some(entry) = window.cached(&store, id)? {
            return self.cne5_result(id, entry, input.daily.unwrap_or(false));
        }
        let out = self.db_pool().write_tx(|tx| {
            window.recheck(tx)?;
            window.enqueue(tx, actor, &factor)
        })?;
        self.wake_tasks();
        Ok(out)
    }

    pub fn backfill_factor_cne5_for_actor(
        &self,
        actor: &TaskActor,
        target: &str,
        input: Cne5Backfill,
    ) -> Result<Value> {
        require_writer(actor)?;
        let limit = input
            .factor_ids
            .as_ref()
            .map_or_else(|| input.limit.unwrap_or(50), Vec::len);
        let apply = input.apply.unwrap_or_default();
        if !(1..=100).contains(&limit) || input.after.unwrap_or_default() < 0 {
            return Err(JobsError::Invalid(
                "limit must be 1..=100 and after must be non-negative".into(),
            ));
        }
        let store = self.factor_service();
        let study = store.resolve_study(Some(target))?;
        let sid = study.id;
        check_study(&study, input.segment, apply)?;
        let page = input.page(&self.db_pool().read(), sid, limit + 1)?;
        let next_after = if page.len() > limit {
            Some(page[limit - 1])
        } else {
            None
        };
        let window = Window::load(
            self,
            study,
            input.segment,
            input.ret_kind.unwrap_or_default(),
            None,
        )?;
        let mut missing = Vec::new();
        let mut pending = Vec::new();
        for &id in page.iter().take(limit) {
            if let Some(w) = &window
                && w.cached(&store, id)?.is_some()
            {
                continue;
            }
            missing.push(id);
            if apply && window.is_some() {
                pending.push(store.get_factor_in_study(Some(sid), &id.to_string())?);
            }
        }
        let mut tasks = Vec::new();
        if apply && !missing.is_empty() {
            let w = require_tables(window)?;
            tasks = self.db_pool().write_tx(|tx| {
                w.recheck(tx)?;
                if input.page(tx, sid, limit + 1)? != page {
                    return Err(JobsError::Conflict(
                        "CNE5 backfill scope changed; retry this page".into(),
                    ));
                }
                pending
                    .iter()
                    .map(|factor| w.enqueue(tx, actor, factor))
                    .collect::<Result<Vec<_>>>()
            })?;
            self.wake_tasks();
        }
        Ok(
            json!({"study_id":sid,"segment":input.segment,"scanned":page.len().min(limit),
            "cached":page.len().min(limit)-missing.len(),"missing":missing.len(),"missing_ids":missing,"next_after":next_after,"tasks":tasks,"apply":apply}),
        )
    }

    pub(super) async fn run_factor_cne5(
        &self,
        (sid, seq, id): (i64, i32, i64),
        request: &str,
        ctx: &TaskContext,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Result<TaskOutcome> {
        let spec: Cne5Task = serde_json::from_str(request)?;
        ctx.update_stage_async("CNE5 诊断", "因子").await?;
        let task_id = ctx.task.task_id;
        let epoch = ctx.task.run_epoch;
        let mut control = ctx.control_signal();
        let cancel = CancelSource::new();
        let drain = Arc::new(AtomicBool::new(false));
        let work = self.blocking({
            let cancel = cancel.clone();
            let drain = drain.clone();
            move |m| {
                let store = m.factor_service();
                let study = store.resolve_study(Some(&sid.to_string()))?;
                check_study(&study, seq, true)?;
                let mut window = require_tables(Window::load(
                    &m,
                    study,
                    seq,
                    spec.ret_kind,
                    Some(&spec.market_manifest),
                )?)?;
                let inputs = store.factor_cne5_inputs(&window.study, seq, id, window.end)?;
                let source = inputs.source;
                if spec.spec_hash != window.spec_hash || spec.window_hash != inputs.window_hash {
                    return Err(JobsError::Conflict(
                        "CNE5 source or segment changed after submission".into(),
                    ));
                }
                let scope = match &source {
                    FactorSourceSpec::Expr { .. } => None,
                    FactorSourceSpec::Gru { gru_config, .. } => {
                        gru_config.scope_universe.as_deref()
                    }
                    FactorSourceSpec::Combine { sampling, .. } => {
                        sampling.as_ref().and_then(|s| s.scope_universe.as_deref())
                    }
                };
                window.eval.scope_universe =
                    FactorService::validate_scope_universe(&window.study, scope)?;
                if let Some(locked) = inputs.locked {
                    window.eval.param_overrides =
                        factor_evals::locked_param_map(&locked.param_overrides_json)?
                            .into_iter()
                            .collect();
                    window.eval.decay = locked.decay;
                    window.eval.truncation = locked.truncation;
                    window.eval.booksize = locked.booksize;
                    window.eval.ic_horizon = locked.ic_horizon;
                }
                window.eval.exec_price = qsuite_eval::ExecPriceMode::Open;
                m.db_pool().write_tx(|tx| {
                    let cursor =
                        tasks::initial_checkpoint_cursor_in(tx, task_id, TaskKind::FactorEval)?;
                    let bound = TaskStore::bind_task_snapshot_in(
                        tx,
                        task_id,
                        epoch,
                        &spec.market_manifest,
                        &cursor,
                        &timestamp(Utc::now()),
                    )?;
                    if bound != spec.market_manifest {
                        return Err(JobsError::Conflict("CNE5 task snapshot mismatch".into()));
                    }
                    Ok::<_, JobsError>(())
                })?;
                let blobs_dir = m.layout().blobs_dir();
                let mut builder = BlobAttachmentBuilder::new();
                let source = pack_wire_factor_source(source, &blobs_dir, &mut builder)
                    .map_err(|e| JobsError::Invalid(e.to_string()))?;
                let blobs = builder.into_bytes();
                let mem_mb = 264 + (blobs.len() as u64).div_ceil(1024 * 1024);
                let start = window.eval.start;
                let request = ComputeRequest::EvalFactorCne5(Box::new(EvalFactorCne5Request {
                    source,
                    eval: window.eval,
                    market_manifest: spec.market_manifest,
                    ret_kind: spec.ret_kind,
                    unlocked_end: window.end,
                    blobs,
                }));
                let output = m.with_backend(
                    WorkloadId::FactorEval(task_id as u64),
                    cancel.subscribe(),
                    drain,
                    None,
                    |backend| {
                        let demand = ComputeDemandSpec::from_request(&request, mem_mb);
                        backend.report_supply_spec(
                            "factor_cne5",
                            demand.clone(),
                            request.estimated_units().max(1),
                            1,
                        );
                        let result = backend.execute_request(request, cancel.flag());
                        backend.report_supply_spec("factor_cne5", demand, 0, 0);
                        match result.map_err(|e| JobsError::External(e.to_string()))? {
                            ComputeResponse::FactorCne5(out) => Ok(*out),
                            _ => Err(JobsError::External("unexpected CNE5 response".into())),
                        }
                    },
                )?;
                if output.cne5_spec_hash != window.spec_hash
                    || output.start_date != start
                    || output.end_date != window.end
                {
                    return Err(JobsError::External(
                        "CNE5 worker returned a different window".into(),
                    ));
                }
                if cancel.is_cancelled() {
                    return Ok(TaskOutcome::Interrupted);
                }
                let daily_blob_sha256 = put_blob(&blobs_dir, &output.blobs)?;
                Ok(TaskOutcome::FactorCne5(Box::new(Cne5Archive {
                    study_id: sid,
                    segment_seq: seq,
                    start_date: start,
                    end_date: window.end,
                    data_latest_date: window.latest,
                    universe: window.study.universe,
                    ret_kind: spec.ret_kind,
                    eval_config_hash: output.eval_config_hash,
                    cne5_spec_hash: output.cne5_spec_hash,
                    summary: output.summary,
                    daily_blob_sha256,
                })))
            }
        });
        tokio::pin!(work);
        tokio::select! {
            result=&mut work => result,
            _=control_requested(&mut control)=>{
                cancel.cancel();
                let _=work.await;
                Ok(TaskOutcome::Interrupted)
            }
            _=shutdown_requested(shutdown)=>{
                drain.store(true,Ordering::Release);
                cancel.cancel();
                self.inner.cluster.changed();
                let _=work.await;
                Ok(TaskOutcome::Interrupted)
            }
        }
    }
}
