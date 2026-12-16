use super::{
    JobManager, JobsError, LogChunk, PhaseKind, Result, StudyRecord, TradeDate, job_logs,
    shutdown_requested, shutting_down,
};
use crate::cluster::WorkloadId;
use qsuite_backtest_store::{
    BacktestStore, BacktestTaskRecord, BacktestTaskRequest, BacktestTaskStatus,
    StrategyBuildRecord, valid_strategy_slot,
};
use qsuite_factor_store::{FactorKind, FactorStore, StudyStatus};
use qsuite_factor_types::combine::FoldModelSnapshot;
use qsuite_worker_proto::{
    BlobRef, ComputeRequest, ComputeResponse, ProtoError, RunBacktestOutput, RunBacktestRequest,
    WireBacktestFactor, WireBacktestFactorSource,
};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

pub(super) struct ActiveBtHandle {
    task_id: i64,
    cancel: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

struct ActiveGuard(JobManager);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        if let Some(active) = self.0.inner.active_bt_task.lock().unwrap().take() {
            active.done.send_replace(true);
            self.0.inner.bt_changes.send_replace(());
        }
    }
}

struct Claim {
    task: BacktestTaskRecord,
    cancel: watch::Sender<bool>,
    _guard: ActiveGuard,
}

fn date(value: &str) -> Result<TradeDate> {
    value
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid date {value:?}")))
}

fn validate_window(study: &StudyRecord, request: &mut BacktestTaskRequest) -> Result<()> {
    if study.status != StudyStatus::Active {
        return Err(JobsError::Conflict(
            "课题已结束或已作废，不可发起新回测".into(),
        ));
    }
    let bt_seq = study
        .phase_segment_seq(PhaseKind::StrategyBacktest)
        .ok_or_else(|| JobsError::Invalid("该课题未启用策略回测环节".into()))?;
    if study.current_segment_seq < bt_seq {
        return Err(JobsError::Conflict("策略回测所在样本段尚未解锁".into()));
    }
    let segment = study
        .current_segment()
        .ok_or_else(|| JobsError::Invalid("missing current segment".into()))?;
    for field in [&mut request.start_date, &mut request.end_date] {
        *field = field
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
    }
    let start = date(request.start_date.as_deref().unwrap_or(&segment.start_date))?;
    let max = segment.end_date.as_deref().map(date).transpose()?;
    let end = request.end_date.as_deref().map(date).transpose()?.or(max);
    if let Some(end) = end {
        if max.is_some_and(|max| end > max) {
            return Err(JobsError::Invalid("结束日期超出已解锁样本段".into()));
        }
        if start > end {
            return Err(JobsError::Invalid("开始日期不能晚于结束日期".into()));
        }
    }
    Ok(())
}

fn resolve_bindings(
    factors: &FactorStore,
    study_id: i64,
    build: &StrategyBuildRecord,
    request: &mut BacktestTaskRequest,
) -> Result<()> {
    let mut seen = HashSet::new();
    for binding in &request.factor_bindings {
        if !valid_strategy_slot(&binding.slot) || !seen.insert(&binding.slot) {
            return Err(JobsError::Invalid(format!(
                "invalid or duplicate slot {:?}",
                binding.slot
            )));
        }
    }
    for slot in &build.factor_slots {
        if slot.required && !seen.contains(&slot.slot) {
            return Err(JobsError::Invalid(format!(
                "缺少必填因子槽位 {:?} 的绑定",
                slot.slot
            )));
        }
    }
    for binding in &mut request.factor_bindings {
        let factor = factors
            .get_factor_detail_in_study(Some(study_id), &binding.factor_id.to_string())?
            .factor;
        binding.factor_name = factor.name;
        binding.factor_kind = factor.kind.to_string();
    }
    for spec in &build.param_specs {
        request
            .params
            .entry(spec.key.clone())
            .or_insert_with(|| spec.default_value.clone());
    }
    Ok(())
}

impl JobManager {
    pub fn backtest_updates(&self) -> watch::Receiver<()> {
        self.inner.bt_changes.subscribe()
    }
    pub fn backtest_store(&self) -> Result<BacktestStore> {
        Ok(BacktestStore::from_pool(self.db_pool().clone())?)
    }
    pub fn backtest_task_log_path(&self, task_id: i64) -> PathBuf {
        self.layout()
            .backtests_artifacts_dir()
            .join("tasks")
            .join(task_id.to_string())
            .join("run.log")
    }

    pub async fn submit_backtest_task(
        &self,
        study_target: String,
        name: Option<String>,
        strategy_target: String,
        strategy_build_id: Option<i64>,
        mut request: BacktestTaskRequest,
    ) -> Result<BacktestTaskRecord> {
        self.blocking(move |manager| {
            let factors = manager.factor_store();
            let study = factors.resolve_study(Some(&study_target))?;
            validate_window(&study, &mut request)?;
            let store = manager.backtest_store()?;
            let detail = store.get_strategy_detail(&strategy_target)?;
            let build = match strategy_build_id {
                Some(id) => store.get_strategy_build(&detail.strategy.id.to_string(), id)?,
                None => detail.latest_build.ok_or_else(|| {
                    JobsError::Conflict("该策略尚未编译成功，请先在策略库完成编译".into())
                })?,
            };
            if !manager
                .layout()
                .home_dir
                .join(&build.artifact_rel_path)
                .is_file()
            {
                return Err(JobsError::Conflict(
                    "策略构建动态库文件缺失，请重新编译策略".into(),
                ));
            }
            resolve_bindings(&factors, study.id, &build, &mut request)?;
            let task = manager.db_pool().write_tx(|tx| {
                let current = FactorStore::resolve_study_in(tx, Some(&study.id.to_string()))?;
                if current.current_segment_seq != study.current_segment_seq
                    || current.status != StudyStatus::Active
                {
                    return Err(JobsError::Conflict("课题阶段或状态已变更".into()));
                }
                Ok(BacktestStore::create_backtest_task_in(
                    tx,
                    study.id,
                    study.current_segment_seq,
                    name.as_deref(),
                    detail.strategy.id,
                    build.id,
                    &request,
                )?)
            })?;
            manager.inner.bt_changes.send_replace(());
            manager.inner.autoscaler.wake.notify_one();
            manager.ensure_bt_runner();
            Ok(task)
        })
        .await
    }

    fn visible_task(
        &self,
        store: &BacktestStore,
        study_target: &str,
        id: i64,
    ) -> Result<BacktestTaskRecord> {
        let study = self.factor_store().resolve_study(Some(study_target))?;
        Ok(store.get_backtest_task_in_study(study.id, study.current_segment_seq, id)?)
    }

    pub async fn cancel_backtest_task_in_study(
        &self,
        study_target: String,
        task_id: i64,
    ) -> Result<BacktestTaskRecord> {
        let (task, done) = self
            .blocking(move |manager| {
                let store = manager.backtest_store()?;
                manager.visible_task(&store, &study_target, task_id)?;
                let active = manager.inner.active_bt_task.lock().unwrap();
                let task = store
                    .cancel_backtest_task(task_id)?
                    .ok_or(JobsError::NotFound("backtest task"))?;
                let done = active.as_ref().filter(|h| h.task_id == task_id).map(|h| {
                    h.cancel.send_replace(true);
                    h.done.subscribe()
                });
                drop(active);
                if done.is_none() {
                    manager.log_queued_cancellation(task_id);
                }
                Ok((task, done))
            })
            .await?;
        if let Some(mut rx) = done {
            let _ = rx.wait_for(|&done| done).await;
        }
        Ok(task)
    }

    pub(super) fn signal_backtest_cancellation(&self, ids: &[i64]) {
        if ids.is_empty() {
            return;
        }
        let active_id = self
            .inner
            .active_bt_task
            .lock()
            .unwrap()
            .as_ref()
            .filter(|h| ids.contains(&h.task_id))
            .map(|h| {
                h.cancel.send_replace(true);
                h.task_id
            });
        for &id in ids {
            if Some(id) != active_id {
                self.log_queued_cancellation(id);
            }
        }
    }

    fn log_queued_cancellation(&self, id: i64) {
        let path = self.backtest_task_log_path(id);
        if let Err(error) = fs::create_dir_all(path.parent().unwrap())
            .and_then(|()| {
                fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&path)
            })
            .and_then(|mut f| writeln!(f, "[qsuited] 回测任务已取消"))
            && error.kind() != std::io::ErrorKind::AlreadyExists
        {
            tracing::warn!(%error,task_id=id,"could not write cancellation log");
        }
        self.inner.bt_changes.send_replace(());
    }
    pub fn active_backtest_tasks_in_study(&self, study_id: i64) -> Result<usize> {
        Ok(self
            .backtest_store()?
            .count_active_backtest_tasks_in_study(study_id)?)
    }

    pub async fn read_backtest_task_logs(
        &self,
        study_target: String,
        task_id: i64,
        offset: u64,
        limit: u64,
    ) -> Result<LogChunk> {
        self.blocking(move |manager| {
            manager.visible_task(&manager.backtest_store()?, &study_target, task_id)?;
            let path = manager.backtest_task_log_path(task_id);
            if !path.try_exists()? {
                return Ok(LogChunk {
                    content: String::new(),
                    offset: 0,
                    next_offset: 0,
                    file_size: 0,
                    eof: true,
                });
            }
            job_logs::read_logs(&path, offset, limit)
        })
        .await
    }

    pub(super) fn ensure_bt_runner(&self) {
        let manager = self.clone();
        let mut shutdown = self.inner.seed_shutdown.subscribe();
        tokio::spawn(async move {
            let _runner = manager.inner.bt_runner_lock.lock().await;
            while !shutting_down(&shutdown) {
                match manager.run_next_backtest_task(&mut shutdown).await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        tracing::error!(%error, "backtest task runner failed");
                        break;
                    }
                }
            }
        });
    }

    fn claim_backtest(&self) -> Result<Option<Claim>> {
        let mut active = self.inner.active_bt_task.lock().unwrap();
        let Some(task) = self.backtest_store()?.claim_next_queued_backtest_task()? else {
            return Ok(None);
        };
        let (cancel, _) = watch::channel(false);
        *active = Some(ActiveBtHandle {
            task_id: task.id,
            cancel: cancel.clone(),
            done: watch::channel(false).0,
        });
        Ok(Some(Claim {
            task,
            cancel,
            _guard: ActiveGuard(self.clone()),
        }))
    }

    async fn run_next_backtest_task(&self, shutdown: &mut watch::Receiver<bool>) -> Result<bool> {
        let Some(Claim {
            task,
            cancel,
            _guard,
        }) = self.blocking(|m| m.claim_backtest()).await?
        else {
            return Ok(false);
        };
        let id = task.id;
        let rx = cancel.subscribe();
        let work = self.blocking(move |m| m.dispatch_backtest(task, rx));
        tokio::pin!(work);
        let result = tokio::select! {
            biased;
            _ = shutdown_requested(shutdown) => {
                cancel.send_replace(true);
                let _ = work.await;
                Err(JobsError::External("服务关闭，回测任务已中断".into()))
            }
            result = &mut work => result
        };
        self.blocking(move |m| m.finish_backtest(id, result))
            .await?;
        Ok(true)
    }

    fn dispatch_backtest(
        &self,
        task: BacktestTaskRecord,
        cancel: watch::Receiver<bool>,
    ) -> Result<Option<(String, Box<RunBacktestOutput>)>> {
        let log = self.backtest_task_log_path(task.id);
        fs::create_dir_all(log.parent().unwrap())?;
        fs::File::create(&log)?;
        let req = self.backtest_request(&task)?;
        let hash = req.plugin_sha256.clone();
        let changes = self.inner.bt_changes.clone();
        let waiting = AtomicBool::new(false);
        let on_waiting = Box::new(move || {
            if !waiting.swap(true, Ordering::Relaxed) {
                append_log(&log, "[qsuited] 等待算力节点 (qworker) 接入...");
                changes.send_replace(());
            }
        });
        let stop = AtomicBool::new(*cancel.borrow());
        self.with_backend(
            WorkloadId::BacktestTask(task.id),
            cancel,
            Arc::default(),
            Some(on_waiting),
            |backend| match backend
                .execute_request(ComputeRequest::RunBacktest(Box::new(req)), &stop)
            {
                Ok(ComputeResponse::BacktestCompleted(out)) => Ok(Some((hash, out))),
                Ok(_) => Err(JobsError::External("unexpected backtest response".into())),
                Err(ProtoError::Cancelled) => Ok(None),
                Err(e) => Err(JobsError::External(e.to_string())),
            },
        )
    }
    fn finish_backtest(
        &self,
        id: i64,
        result: Result<Option<(String, Box<RunBacktestOutput>)>>,
    ) -> Result<()> {
        let store = self.backtest_store()?;
        let path = self.backtest_task_log_path(id);
        let result = result.and_then(|out| {
            if let Some((hash, out)) = out {
                OpenOptions::new()
                    .append(true)
                    .open(&path)?
                    .write_all(out.logs.as_bytes())?;
                store.save_and_complete_backtest_task(id, &hash, out.run)?;
            } else {
                store.cancel_backtest_task(id)?;
                append_log(&path, "[qsuited] 回测任务已取消");
            }
            Ok(())
        });
        if let Err(e) = result {
            let msg = e.to_string();
            match store.fail_backtest_task(id, &msg) {
                Ok(_) => append_log(&path, &format!("[qsuited] {msg}")),
                Err(_) if store.get_backtest_task(id)?.status == BacktestTaskStatus::Cancelled => {
                    append_log(&path, "[qsuited] 回测任务已取消")
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn backtest_request(&self, task: &BacktestTaskRecord) -> Result<RunBacktestRequest> {
        let request = &task.request;
        let study = self
            .factor_store()
            .resolve_study(Some(&task.study_id.to_string()))?;
        let segment = study
            .current_segment()
            .filter(|s| s.seq == task.segment_seq)
            .ok_or_else(|| JobsError::Conflict("课题阶段已变更".into()))?;
        let build = self
            .backtest_store()?
            .get_strategy_build(&task.strategy_id.to_string(), task.strategy_build_id)?;
        let blobs = fs::read(self.layout().home_dir.join(&task.artifact_rel_path))?;
        let benchmark = Some(parse(&study.benchmark)?);
        Ok(RunBacktestRequest {
            plugin_sha256: build.plugin_sha256,
            plugin_blob: BlobRef {
                offset: 0,
                len: blobs
                    .len()
                    .try_into()
                    .map_err(|_| JobsError::Invalid("plugin too large".into()))?,
            },
            blobs,
            start_date: date(request.start_date.as_deref().unwrap_or(&segment.start_date))?,
            end_date: request
                .end_date
                .as_deref()
                .or(segment.end_date.as_deref())
                .map(date)
                .transpose()?,
            lookback_days: 250,
            study_universe: parse(&study.universe)?,
            study_benchmark: benchmark,
            study_min_list_days: study.min_list_days,
            benchmark,
            initial_cash: parse(setting(&request.initial_cash, "1000000"))?,
            commission_rate: parse(setting(&request.commission_rate, "0.00025"))?,
            min_commission: parse(setting(&request.min_commission, "5"))?,
            etf_min_commission: parse(setting(&request.etf_min_commission, "5"))?,
            transfer_fee_rate: parse(setting(&request.transfer_fee_rate, "0.00001"))?,
            slippage_bps: parse(setting(&request.slippage_bps, "0"))?,
            max_volume_ratio: parse(setting(&request.max_volume_ratio, "0.10"))?,
            stamp_duty: setting(&request.stamp_duty, "historical").into(),
            dividend_tax: setting(&request.dividend_tax, "statutory").into(),
            params: request.params.clone(),
            mounted_factors: self.mounted_factors(task)?,
        })
    }

    fn mounted_factors(&self, task: &BacktestTaskRecord) -> Result<Vec<WireBacktestFactor>> {
        let store = self.factor_store();
        let models = self.layout().models_artifacts_dir();
        let mut grouped = BTreeMap::<_, Vec<_>>::new();
        for b in &task.request.factor_bindings {
            grouped.entry(b.factor_id).or_default().push(b.slot.clone());
        }
        grouped
            .into_iter()
            .map(|(id, slots)| {
                let detail =
                    store.get_factor_detail_in_study(Some(task.study_id), &id.to_string())?;
                let source = match detail.factor.kind {
                    FactorKind::Expr => WireBacktestFactorSource::Expr {
                        expr_toml: detail.factor.expr_toml,
                    },
                    FactorKind::Lgbm => {
                        let spec = detail.lgbm_spec.ok_or_else(|| {
                            JobsError::Invalid("missing LightGBM specification".into())
                        })?;
                        let fold_models = spec
                            .model_artifacts
                            .iter()
                            .map(|a| {
                                let path = models.join(&a.model_path);
                                let bytes = fs::read(&path)?;
                                if format!("{:x}", Sha256::digest(&bytes)) != a.sha256 {
                                    return Err(JobsError::Invalid(format!(
                                        "SHA-256 mismatch for {}",
                                        path.display()
                                    )));
                                }
                                Ok(FoldModelSnapshot {
                                    fold_index: a.fold_index,
                                    pred_start: a.pred_start,
                                    pred_end: a.pred_end,
                                    best_iteration: a.best_iteration,
                                    model_str: String::from_utf8(bytes)
                                        .map_err(|e| JobsError::Invalid(e.to_string()))?,
                                })
                            })
                            .collect::<Result<Vec<_>>>()?;
                        WireBacktestFactorSource::Lgbm {
                            preprocess: spec.combine_config.preprocess,
                            train_universe: parse(&spec.train_universe)?,
                            train_benchmark: parse(&spec.train_benchmark)?,
                            train_min_list_days: spec.train_min_list_days,
                            input_exprs: spec
                                .input_factors
                                .into_iter()
                                .map(|i| i.expr_toml)
                                .collect(),
                            fold_models,
                        }
                    }
                };
                Ok(WireBacktestFactor { slots, source })
            })
            .collect()
    }
}
fn parse<T: std::str::FromStr>(value: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| JobsError::Invalid(format!("invalid backtest setting {value:?}")))
}
fn setting<'a>(value: &'a Option<String>, default: &'a str) -> &'a str {
    value
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default)
}

fn append_log(path: &Path, message: &str) {
    if let Err(error) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .and_then(|mut file| writeln!(file, "{message}"))
    {
        tracing::warn!(%error, path = %path.display(), "could not append backtest log");
    }
}
