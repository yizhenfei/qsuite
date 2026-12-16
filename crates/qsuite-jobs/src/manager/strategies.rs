use super::{JobManager, Result};
use qsuite_backtest_store::{
    RecordBuildFailureInput, RecordBuildSuccessInput, StrategyDetail, UpdateStrategyInput,
};
use qsuite_strategy_compiler::{CompileOutcome, StrategyCompiler};

impl JobManager {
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
        let (id, source_code, factor_slots, param_specs) = self
            .blocking(move |manager| {
                let store = manager.backtest_store()?;
                let draft = match draft_update {
                    Some(input) => store.update_strategy(&target, &input)?,
                    None => store.get_strategy_detail(&target)?,
                }
                .strategy;
                store.mark_strategy_building(draft.id)?;
                Ok((
                    draft.id,
                    draft.source_code,
                    draft.factor_slots,
                    draft.param_specs,
                ))
            })
            .await?;
        let compiled = self
            .blocking(move |manager| {
                let cfg = &manager.inner.cfg;
                let compiler =
                    StrategyCompiler::new(cfg.layout.clone(), &cfg.cargo_bin, &cfg.qbacktest_bin);
                let outcome = compiler.compile(&source_code)?;
                Ok((outcome, source_code))
            })
            .await;
        self.blocking(move |manager| {
            let store = manager.backtest_store()?;
            let target = id.to_string();
            store.get_strategy_detail(&target)?;
            match compiled {
                Ok((
                    CompileOutcome::Succeeded {
                        source_sha256,
                        plugin_sha256,
                        artifact_rel_path,
                        abi_version,
                        meta_name,
                        meta_version,
                        meta_description,
                        diagnostics,
                        compiler_output,
                        duration_ms,
                    },
                    source_code,
                )) => {
                    store.record_strategy_build_success(
                        id,
                        &RecordBuildSuccessInput {
                            source_sha256,
                            plugin_sha256,
                            artifact_rel_path,
                            abi_version,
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
                    store.record_strategy_build_failure(
                        id,
                        &RecordBuildFailureInput {
                            diagnostics,
                            compiler_output,
                        },
                    )?;
                }
                Err(error) => {
                    store.record_strategy_build_failure(
                        id,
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
