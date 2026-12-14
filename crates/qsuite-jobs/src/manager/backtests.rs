use super::{
    JobManager, JobsConfig, JobsError, LogChunk, PhaseKind, Result, SqliteConfig, StudyRecord,
    TradeDate, job_logs, shutdown_requested, shutting_down,
};
use qsuite_backtest_store::{
    BacktestStore, BacktestTaskRecord, BacktestTaskRequest, StrategyBuildRecord,
    valid_strategy_slot,
};
use qsuite_factor_store::{FactorStore, StudyStatus};
use qsuite_storage::fs::atomic_write_bytes;
use std::{
    collections::HashSet,
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    process::{Output, Stdio},
    sync::MutexGuard,
};
use tokio::{process::Command, sync::watch};

pub(super) struct ActiveBtHandle {
    task_id: i64,
    study_id: i64,
    cancel: watch::Sender<bool>,
    done: watch::Sender<bool>,
}

struct ActiveGuard(JobManager);

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        if let Some(active) = self.0.inner.active_bt_task.lock().unwrap().take() {
            active.done.send_replace(true);
        }
    }
}

struct Claim {
    task: BacktestTaskRecord,
    cancel: watch::Receiver<bool>,
    _guard: ActiveGuard,
}

fn open_store(cfg: &JobsConfig) -> Result<BacktestStore> {
    Ok(BacktestStore::open_with_config(
        cfg.layout.db_path(),
        &SqliteConfig::from(&cfg.storage),
    )?)
}

pub(super) fn recover_tasks(cfg: &JobsConfig) -> Result<()> {
    open_store(cfg)?.recover_interrupted_backtest_tasks("服务重启，在途回测任务已中断")?;
    Ok(())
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
    pub fn backtest_store(&self) -> Result<BacktestStore> {
        open_store(&self.inner.cfg)
    }

    pub fn lock_study_transition(&self) -> MutexGuard<'_, ()> {
        self.inner.study_transition.lock().unwrap()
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
            let _transition = manager.lock_study_transition();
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
            let task = store.create_backtest_task(
                study.id,
                study.current_segment_seq,
                name.as_deref(),
                detail.strategy.id,
                build.id,
                &request,
            )?;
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
                Ok((task, done))
            })
            .await?;
        if let Some(mut rx) = done {
            let _ = rx.wait_for(|&done| done).await;
        }
        Ok(task)
    }

    pub fn cancel_study_backtest_tasks(&self, study_id: i64) -> Result<usize> {
        let active = self.inner.active_bt_task.lock().unwrap();
        let ids = self
            .backtest_store()?
            .cancel_active_backtest_tasks_in_study(
                study_id,
                "课题阶段推进或状态变更，自动取消在途回测",
            )?;
        if let Some(handle) = active.as_ref().filter(|h| h.study_id == study_id) {
            handle.cancel.send_replace(true);
        }
        Ok(ids.len())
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
        let mut shutdown = self
            .inner
            .bg_shutdown
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| self.inner.bt_shutdown.subscribe());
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
        let (cancel, rx) = watch::channel(false);
        *active = Some(ActiveBtHandle {
            task_id: task.id,
            study_id: task.study_id,
            cancel,
            done: watch::channel(false).0,
        });
        Ok(Some(Claim {
            task,
            cancel: rx,
            _guard: ActiveGuard(self.clone()),
        }))
    }

    async fn run_next_backtest_task(&self, shutdown: &mut watch::Receiver<bool>) -> Result<bool> {
        let Some(Claim {
            task,
            mut cancel,
            _guard,
        }) = self.blocking(|m| m.claim_backtest()).await?
        else {
            return Ok(false);
        };
        let id = task.id;
        let command = self.blocking(move |m| m.backtest_command(&task)).await;
        let result = tokio::select! {
            biased;
            _ = cancel.changed() => Exit::Cancelled,
            _ = shutdown_requested(shutdown) => Exit::Shutdown,
            output = async {
                Ok(command?.spawn()?.wait_with_output().await?)
            } => Exit::Process(output),
        };
        self.blocking(move |m| {
            let active = m.inner.active_bt_task.lock().unwrap();
            let result = if *cancel.borrow() {
                Exit::Cancelled
            } else {
                result
            };
            m.finish_backtest(id, result)?;
            drop(active);
            Ok(true)
        })
        .await
    }

    fn finish_backtest(&self, id: i64, result: Exit) -> Result<()> {
        let store = self.backtest_store()?;
        let path = self.backtest_task_log_path(id);
        let message = match result {
            Exit::Cancelled => {
                append_log(&path, "[qsuited] 回测任务已取消");
                return Ok(());
            }
            Exit::Shutdown => {
                append_log(&path, "[qsuited] 服务关闭，回测任务已中断");
                "服务关闭，回测任务已中断".into()
            }
            Exit::Process(Ok(output)) if output.status.success() => {
                match saved_id(&output.stdout)
                    .and_then(|run| Ok(store.complete_backtest_task(id, run)?))
                {
                    Ok(_) => return Ok(()),
                    Err(error) => error.to_string(),
                }
            }
            Exit::Process(Ok(output)) => {
                let stderr = String::from_utf8_lossy(&output.stderr);
                let stderr = stderr.trim();
                if stderr.is_empty() {
                    format!("qbacktest exited with {}", output.status)
                } else {
                    append_log(&path, stderr);
                    stderr.strip_prefix("error: ").unwrap_or(stderr).to_owned()
                }
            }
            Exit::Process(Err(error)) => {
                append_log(&path, &format!("[qsuited] {error}"));
                error.to_string()
            }
        };
        store.fail_backtest_task(id, &message)?;
        Ok(())
    }

    fn backtest_config(&self) -> Result<PathBuf> {
        let layout = self.layout();
        if let Some(path) = &layout.config_path {
            return Ok(path.clone());
        }
        let path = layout.cache_dir.join("backtest-runner-qsuited.toml");
        fs::create_dir_all(&layout.cache_dir)?;
        let mut paths = toml::Table::new();
        for (key, value) in [
            ("home_dir", &layout.home_dir),
            ("market_dir", &layout.market_dir),
        ] {
            let absolute = std::path::absolute(value)?;
            let value = absolute
                .to_str()
                .ok_or_else(|| io::Error::other("non-UTF-8 backtest path"))?;
            paths.insert(key.into(), value.into());
        }
        paths.insert("market_read_only".into(), layout.market_read_only.into());
        let config = format!(
            "[paths]\n{}",
            toml::to_string(&paths).map_err(io::Error::other)?
        );
        atomic_write_bytes(&path, config.as_bytes())?;
        Ok(path)
    }

    fn backtest_command(&self, task: &BacktestTaskRecord) -> Result<Command> {
        let log = self.backtest_task_log_path(task.id);
        fs::create_dir_all(log.parent().unwrap())?;
        fs::File::create(&log)?;
        let mut command = Command::new(&self.inner.cfg.qbacktest_bin);
        command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .arg("--config")
            .arg(self.backtest_config()?)
            .arg("run")
            .arg(self.layout().home_dir.join(&task.artifact_rel_path))
            .arg("--study")
            .arg(task.study_id.to_string())
            .arg("--strategy-id")
            .arg(task.strategy_id.to_string())
            .arg("--strategy-build-id")
            .arg(task.strategy_build_id.to_string())
            .arg("--log-file")
            .arg(log)
            .args(["--save", "--format", "json"]);
        let request = &task.request;
        for (flag, value) in [
            ("--name", &task.name),
            ("--start", &request.start_date),
            ("--end", &request.end_date),
            ("--cash", &request.initial_cash),
            ("--commission", &request.commission_rate),
            ("--min-commission", &request.min_commission),
            ("--etf-min-commission", &request.etf_min_commission),
            ("--stamp-duty", &request.stamp_duty),
            ("--dividend-tax", &request.dividend_tax),
            ("--transfer-fee", &request.transfer_fee_rate),
            ("--slippage-bps", &request.slippage_bps),
            ("--max-volume-ratio", &request.max_volume_ratio),
        ] {
            if let Some(value) = value.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
                command.arg(flag).arg(value);
            }
        }
        for binding in &request.factor_bindings {
            command
                .arg("--factor")
                .arg(format!("{}={}", binding.slot, binding.factor_id));
        }
        for (key, value) in &request.params {
            command.arg("--param").arg(format!("{key}={value}"));
        }
        Ok(command)
    }
}

enum Exit {
    Cancelled,
    Shutdown,
    Process(Result<Output>),
}

fn saved_id(stdout: &[u8]) -> Result<i64> {
    let value: serde_json::Value = serde_json::from_slice(stdout)?;
    value["saved_run"]["id"]
        .as_i64()
        .ok_or_else(|| JobsError::Invalid("qbacktest did not return saved_run.id".into()))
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
