use super::{
    Event, FactorStore, JobManager, JobsError, PhaseKind, Result, SqliteConfig, WorkerSupervisor,
};
use qsuite_data_engine::DataEngine;
use qsuite_factor_store::{
    CurateOptions, CurationRunMode, CurationRunRecord, StudySeedOptions, StudySeedReport,
};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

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

async fn worker_result<T: DeserializeOwned>(
    supervisor: WorkerSupervisor,
    command: Value,
    event: &str,
    field: &str,
) -> Result<T> {
    let (_, mut events) = supervisor.start(command);
    let mut result = None;
    let mut error = None;
    while let Some(message) = events.recv().await {
        match message {
            Event::Started(_) => {}
            Event::Log(line) => error = Some(line),
            Event::Progress(mut progress) => {
                if progress["event"] == event {
                    result = Some(progress[field].take());
                }
            }
            Event::Finished(exit) => {
                if exit.code != 0 || exit.interrupted {
                    let message = error.unwrap_or_else(|| {
                        format!("qworker task interrupted or failed with code {}", exit.code)
                    });
                    return Err(match exit.error_kind.as_deref() {
                        Some("conflict") => JobsError::Conflict(message),
                        Some("not_found") => JobsError::NotFound("study"),
                        Some("invalid") => JobsError::Invalid(message),
                        _ => JobsError::External(message),
                    });
                }
                let value = result
                    .ok_or_else(|| JobsError::External(format!("qworker missing {event}")))?;
                return Ok(serde_json::from_value(value)?);
            }
        }
    }
    Err(JobsError::External(
        error.unwrap_or_else(|| "qworker disconnected".into()),
    ))
}

impl JobManager {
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
                let run = manager.store().start_direct_curation(mode)?;
                let id = run.id;
                let task = tokio::spawn(async move {
                    let result = manager.run_curation(id, mode).await;
                    if let Err(err) = &result {
                        let message = err.to_string();
                        manager
                            .blocking(move |m| {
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
        let supervisor = self.inner.supervisor.lock().unwrap().clone();
        if let Some(sup) = supervisor {
            return worker_result(
                sup,
                json!({"cmd":"run_curation","run_id":id,"mode":mode}),
                "curation_completed",
                "run",
            )
            .await;
        }
        self.blocking(move |m| {
            let mut data = DataEngine::new(m.inner.market_data.clone());
            let opts = CurateOptions {
                mode,
                existing_run_id: Some(id),
                ..Default::default()
            };
            Ok(m.factor_store().curate_factors(&mut data, None, &opts)?)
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
            let supervisor = guard.manager.inner.supervisor.lock().unwrap().clone();
            if let Some(sup) = supervisor {
                return worker_result(
                    sup,
                    json!({"cmd":"run_study_seed","study_id":id,"options":options}),
                    "study_seed_completed",
                    "report",
                )
                .await;
            }
            guard
                .manager
                .blocking(move |m| {
                    let mut data = DataEngine::new(m.inner.market_data.clone());
                    Ok(m.factor_store().seed_study(
                        Some(&id.to_string()),
                        &mut data,
                        None,
                        &options,
                    )?)
                })
                .await
        })
        .await
        .map_err(std::io::Error::other)?
    }
}
