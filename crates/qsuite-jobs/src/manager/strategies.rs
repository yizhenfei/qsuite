use super::{JobManager, Result};
use qsuite_backtest_store::{
    RecordBuildFailureInput, RecordBuildSuccessInput, StrategyDetail, UpdateStrategyInput,
};
use qsuite_strategy_compiler::{CompileOutcome, StrategyCompiler};

impl JobManager {
    pub(crate) fn strategy_compiler(&self) -> StrategyCompiler {
        let cfg = &self.inner.cfg;
        StrategyCompiler::new(cfg.layout.clone(), &cfg.cargo_bin, &cfg.qworker_bin)
    }

    pub async fn compile_strategy(
        &self,
        target: String,
        draft_update: Option<UpdateStrategyInput>,
    ) -> Result<StrategyDetail> {
        let manager = self.clone();
        tokio::spawn(async move {
            let _lock = manager.inner.compile_lock.lock().await;
            manager.compile_draft(target, draft_update).await
        })
        .await
        .map_err(std::io::Error::other)?
    }

    async fn compile_draft(
        &self,
        target: String,
        draft_update: Option<UpdateStrategyInput>,
    ) -> Result<StrategyDetail> {
        let (id, expected_updated_at, source_code, factor_slots, param_specs) = self
            .blocking(move |manager| {
                let store = manager.backtest_store();
                let draft = store.save_draft_and_begin_compile(&target, draft_update.as_ref())?;
                Ok((
                    draft.id,
                    draft.updated_at,
                    draft.source_code,
                    draft.factor_slots,
                    draft.param_specs,
                ))
            })
            .await?;
        let compiled = self
            .blocking(move |manager| {
                let outcome = manager.strategy_compiler().compile(&source_code)?;
                Ok((outcome, source_code))
            })
            .await;
        self.blocking(move |manager| {
            let store = manager.backtest_store();
            let target = id.to_string();
            match compiled {
                Ok((
                    CompileOutcome::Succeeded {
                        source_sha256,
                        meta_name,
                        meta_version,
                        meta_description,
                        diagnostics,
                        compiler_output,
                        duration_ms,
                        ..
                    },
                    source_code,
                )) => {
                    store.record_strategy_build_success_if_version(
                        id,
                        &expected_updated_at,
                        &RecordBuildSuccessInput {
                            source_sha256,
                            meta_name,
                            meta_version,
                            meta_description,
                            diagnostics,
                            compiler_output,
                            compile_duration_ms: duration_ms,
                            source_code,
                            factor_slots,
                            param_specs,
                        },
                    )?;
                }
                Ok((
                    CompileOutcome::Failed {
                        diagnostics,
                        compiler_output,
                        ..
                    },
                    _,
                )) => {
                    store.record_strategy_build_failure_if_version(
                        id,
                        &expected_updated_at,
                        &RecordBuildFailureInput {
                            diagnostics,
                            compiler_output,
                        },
                    )?;
                }
                Err(error) => {
                    store.record_strategy_build_failure_if_version(
                        id,
                        &expected_updated_at,
                        &RecordBuildFailureInput {
                            compiler_output: error.to_string(),
                            ..Default::default()
                        },
                    )?;
                    return Err(error);
                }
            }
            Ok(store.get_strategy_detail(&target)?)
        })
        .await
    }
}
