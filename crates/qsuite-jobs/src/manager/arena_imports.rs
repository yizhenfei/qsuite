use super::*;
use crate::cluster::WorkloadId;
use qsuite_factor_service::{
    ArenaImportDetail, ArenaImportDryRunPreview, ArenaImportOptions, ArenaImportOutcome,
    ArenaImportRunPage, ArenaImportRunRecord, ArenaImportRunStatus as Status,
};
use qsuite_research::FactorResearchExt;
use std::sync::atomic::{AtomicBool, Ordering};

fn resolve_cn_a_eval_config_hash(
    market_data: &qsuite_store::DataStore,
    arena: &qsuite_factor_service::MiningArenaRecord,
) -> Option<String> {
    if arena.market != "cn_a" {
        return None;
    }
    let (manifest_id, pinned) = market_data.open_snapshot(None).ok()?;
    let manifest = pinned.read_manifest().ok()?;
    let latest = manifest.latest_trade_date().ok()?;
    let start_req: qsuite_core::TradeDate = arena.start_date.parse().ok()?;
    let end_req: qsuite_core::TradeDate = arena.end_date.parse().ok()?;
    let resolved_end = end_req.min(latest);
    let calendar_obj = pinned.read_trading_calendar().ok()?;
    let calendar = calendar_obj.dates();
    if calendar.len() < 3 {
        return None;
    }
    let min_start = calendar[1].max(start_req);
    let resolved_start = *calendar.iter().find(|&&d| d >= min_start)?;
    if resolved_start > resolved_end {
        return None;
    }
    let neutralize: qsuite_eval::NeutralizeMode = arena.neutralize.parse().ok()?;
    let exec_price: qsuite_eval::ExecPriceMode = arena.exec_price.parse().ok()?;
    let summary = qsuite_eval::EvalSummaryConfig {
        start_date: resolved_start,
        end_date: resolved_end,
        data_latest_date: latest,
        trading_days: 0,
        warmup_days: 0,
        universe: arena.universe.clone(),
        benchmark: arena.benchmark.clone(),
        min_list_days: arena.min_list_days,
        neutralize,
        exec_price,
        fee_bps: qsuite_factor_types::eval::normalize_fee_bps(arena.fee_bps),
        truncation: 0.08,
        decay: 0,
        booksize: 10_000_000.0,
        ic_horizon: arena.ic_horizon as usize,
        quantiles: true,
    };
    qsuite_eval::cross_sectional_eval_config_hash(
        &summary,
        &BTreeMap::new(),
        &manifest_id,
        Some((None, None)),
    )
    .ok()
}

impl JobManager {
    pub async fn preview_mining_arena_import(
        &self,
        target: String,
        options: ArenaImportOptions,
    ) -> Result<ArenaImportDryRunPreview> {
        self.blocking(move |m| {
            let store = m.factor_service();
            let arena_hash = store
                .get_mining_arena(&target)
                .ok()
                .and_then(|d| resolve_cn_a_eval_config_hash(&m.inner.market_data, &d.arena));
            Ok(store.preview_arena_import(&target, &options, arena_hash.as_deref())?)
        })
        .await
    }

    pub async fn start_mining_arena_import_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        options: ArenaImportOptions,
    ) -> Result<ArenaImportRunRecord> {
        let submitter = actor.submitted_by().map(str::to_owned);
        self.blocking(move |m| {
            let run = m.factor_service().create_arena_import_run_with_submitter(
                &target,
                &options,
                submitter.as_deref(),
            )?;
            m.wake_tasks();
            Ok(run)
        })
        .await
    }

    pub async fn list_mining_arena_imports(
        &self,
        target: String,
        limit: usize,
        offset: usize,
    ) -> Result<ArenaImportRunPage> {
        self.blocking(move |m| {
            Ok(m.factor_service()
                .list_arena_import_runs(&target, limit, offset)?)
        })
        .await
    }

    pub async fn get_mining_arena_import(
        &self,
        target: String,
        run_id: i64,
        outcome: Option<ArenaImportOutcome>,
        items_limit: usize,
        items_offset: usize,
    ) -> Result<ArenaImportDetail> {
        self.blocking(move |m| {
            Ok(m.factor_service().get_arena_import_detail(
                &target,
                run_id,
                outcome,
                items_limit,
                items_offset,
            )?)
        })
        .await
    }

    pub async fn cancel_mining_arena_import_for_actor(
        &self,
        actor: &TaskActor,
        target: String,
        run_id: i64,
    ) -> Result<ArenaImportRunRecord> {
        let actor = actor.clone();
        self.blocking(move |m| {
            let store = m.factor_service();
            let arena = store.get_mining_arena(&target)?.arena;
            let run = store.get_arena_import_run(run_id)?;
            if run.arena_id != arena.id {
                return Err(JobsError::NotFound("arena import run"));
            }
            m.cancel_for_actor(
                &actor,
                run_id,
                None,
                Some(qsuite_storage::tasks::TaskKind::ArenaImport),
                None,
            )?;
            Ok(store.get_arena_import_run(run_id)?)
        })
        .await
    }

    pub(super) async fn arena_import_attempt(
        &self,
        id: i64,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<()> {
        let run = self
            .blocking(move |m| Ok(m.factor_service().mark_arena_import_run_running(id)?))
            .await?;
        if run.status != Status::Running || shutting_down(shutdown) {
            return Ok(());
        }
        let stop = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(AtomicBool::new(false));
        let (cancel, rx) = watch::channel(false);
        let mut control = self.control.clone().unwrap();
        let work = self.blocking({
            let stop = stop.clone();
            let drain = drain.clone();
            move |m| {
                m.with_backend(WorkloadId::ArenaImport(id), rx, drain, None, |backend| {
                    Ok(m.factor_service().execute_arena_import_run_with_backend(
                        id,
                        backend,
                        Some(&stop),
                    ))
                })
            }
        });
        tokio::pin!(work);
        let mut signal = shutdown.clone();
        let result = tokio::select! {
            result = &mut work => result,
            _ = super::control_requested(&mut control) => {
                cancel.send_replace(true);
                stop.store(true, Ordering::Release);
                work.await
            }
            _ = shutdown_requested(&mut signal) => {
                drain.store(true, Ordering::Release);
                stop.store(true, Ordering::Release);
                self.inner.cluster.changed();
                work.await
            }
        };
        if shutting_down(shutdown) || *control.borrow() != ControlSignal::Run {
            return Ok(());
        }
        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => {
                let msg = error.to_string();
                let _ = self
                    .blocking(move |m| {
                        Ok(m.factor_service()
                            .record_arena_import_run_failure(id, &msg)?)
                    })
                    .await;
                Err(error.into())
            }
            Err(error) => {
                let msg = error.to_string();
                let _ = self
                    .blocking(move |m| {
                        Ok(m.factor_service()
                            .record_arena_import_run_failure(id, &msg)?)
                    })
                    .await;
                Err(error)
            }
        }
    }
}
