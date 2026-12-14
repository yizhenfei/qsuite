use super::{FactorStore, JobManager, JobsError, PhaseKind, Result, SqliteConfig};

use qsuite_factor_store::{
    CurateOptions, CurationRunMode, CurationRunRecord, StudySeedOptions, StudySeedReport,
};

struct ActiveSeed {
    manager: JobManager,
    id: i64,
}

impl Drop for ActiveSeed {
    fn drop(&mut self) {
        self.manager
            .inner
            .active_seeds
            .lock()
            .unwrap()
            .remove(&self.id);
    }
}

impl JobManager {
    fn pool(&self) -> &qsuite_eval::ComputePool {
        self.inner.pool.get_or_init(|| {
            qsuite_eval::ComputePool::new(
                self.inner
                    .cfg
                    .worker
                    .compute_threads
                    .unwrap_or_else(qsuite_eval::default_compute_threads),
            )
        })
    }
    pub(super) fn factor_store(&self) -> FactorStore {
        FactorStore::with_config(
            self.layout().db_path(),
            &SqliteConfig::from(&self.inner.cfg.storage),
        )
    }

    pub async fn trigger_curation(
        &self,
        mode: CurationRunMode,
        wait: bool,
    ) -> Result<CurationRunRecord> {
        let (run, task) = self
            .blocking(move |manager| {
                let run = {
                    let _lock = manager
                        .inner
                        .factor_write_lock
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    manager.factor_store().start_curation_run(mode)?
                };
                let id = run.id;
                let task = tokio::spawn(async move {
                    let result = manager.run_curation(id, mode).await;
                    if let Err(err) = &result {
                        let message = err.to_string();
                        manager
                            .blocking(move |m| {
                                let _lock = m
                                    .inner
                                    .factor_write_lock
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner());
                                Ok(m.factor_store().fail_curation_run(id, &message)?)
                            })
                            .await?;
                    }
                    result
                });
                Ok((run, task))
            })
            .await?;
        if wait {
            task.await.map_err(std::io::Error::other)?
        } else {
            Ok(run)
        }
    }

    async fn run_curation(&self, id: i64, mode: CurationRunMode) -> Result<CurationRunRecord> {
        self.blocking(move |m| {
            let _lock = m
                .inner
                .factor_write_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut data = m.inner.engine.new_session().into();
            let opts = CurateOptions {
                mode,
                existing_run_id: Some(id),
                ..Default::default()
            };
            Ok(m.factor_store()
                .curate_factors(&mut data, Some(m.pool()), &opts)?)
        })
        .await
    }

    pub async fn seed_study(
        &self,
        target: String,
        options: StudySeedOptions,
    ) -> Result<StudySeedReport> {
        let study = self
            .blocking(move |m| Ok(m.factor_store().resolve_study(Some(&target))?))
            .await?;
        if !study.is_phase_active(PhaseKind::FactorMining) {
            return Err(JobsError::Conflict(format!(
                "factor_mining is not active in study {}",
                study.name
            )));
        }
        let id = study.id;
        if !self.inner.active_seeds.lock().unwrap().insert(id) {
            return Err(JobsError::Conflict("study seed already in progress".into()));
        }
        let guard = ActiveSeed {
            manager: self.clone(),
            id,
        };
        tokio::spawn(async move {
            guard
                .manager
                .blocking(move |m| {
                    let _lock = m
                        .inner
                        .factor_write_lock
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    let mut data = m.inner.engine.new_session().into();
                    Ok(m.factor_store().seed_study(
                        Some(&id.to_string()),
                        &mut data,
                        Some(m.pool()),
                        &options,
                    )?)
                })
                .await
        })
        .await
        .map_err(std::io::Error::other)?
    }
}
