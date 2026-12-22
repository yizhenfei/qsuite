use super::{JobManager, JobsError, Result};
use qsuite_backtest_store::{
    RecordBuildFailureInput, RecordBuildSuccessInput, StrategyDetail, UpdateStrategyInput,
};
use qsuite_factor_types::backtest::{STRATEGY_ABI_VERSION, STRATEGY_LAYOUT_HASH};
use qsuite_strategy_compiler::{CachedPlugin, CompileOutcome, StrategyCompiler};
use qsuite_worker_proto::{
    CompileStrategyOutcome, CompileStrategyRequest, WorkerTargetAbi, strategy_sdk_fingerprint,
};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn new_compile_request_id() -> Result<String> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| JobsError::External(e.to_string()))?;
    Ok(format!("compile-{:032x}", u128::from_be_bytes(bytes)))
}

impl JobManager {
    pub(crate) fn strategy_compiler(&self) -> StrategyCompiler {
        self.inner.strategy_compiler.clone()
    }

    pub async fn compile_strategy(
        &self,
        target: String,
        draft_update: Option<UpdateStrategyInput>,
    ) -> Result<StrategyDetail> {
        let manager = self.clone();
        tokio::spawn(async move { manager.compile_draft(target, draft_update).await })
            .await
            .map_err(std::io::Error::other)?
    }

    pub async fn compile_strategy_for_target(
        &self,
        target_abi: &WorkerTargetAbi,
        source_code: &str,
        cancel: watch::Receiver<bool>,
    ) -> Result<CompileOutcome> {
        target_abi.validate().map_err(JobsError::Invalid)?;
        let compiler = self.strategy_compiler();
        if target_abi.is_host() {
            return Ok(compiler
                .compile_for_target_async(target_abi, source_code, None)
                .await?);
        }
        let sdk_fp = strategy_sdk_fingerprint();
        let Some(worker_id) = self
            .inner
            .cluster
            .find_compile_provider(target_abi, &sdk_fp)
        else {
            return Err(JobsError::External(format!(
                "没有针对目标平台 {target_abi} 的已授权远端策略编译节点"
            )));
        };
        let source_sha256 = sha256_hex(source_code.as_bytes());
        let req = CompileStrategyRequest {
            request_id: new_compile_request_id()?,
            target_abi: target_abi.clone(),
            sdk_fingerprint: sdk_fp.clone(),
            source_sha256: source_sha256.clone(),
            source_code: source_code.to_owned(),
            timeout_secs: compiler.build_timeout.as_secs().max(5),
        };
        // Cross-node compilation intentionally holds NO local compile file lock across network I/O.
        let compiled = self
            .inner
            .cluster
            .compile_strategy_remote(worker_id, req, cancel)
            .await
            .map_err(|e| JobsError::External(e.to_string()))?;
        match compiled.outcome {
            CompileStrategyOutcome::Succeeded {
                plugin_sha256,
                plugin_blob,
                abi_version,
                layout_hash,
                meta_name,
                meta_version,
                meta_description,
                param_specs,
                diagnostics,
                compiler_output,
                duration_ms,
            } => {
                if abi_version != STRATEGY_ABI_VERSION || layout_hash != STRATEGY_LAYOUT_HASH {
                    return Err(JobsError::External(
                        "远端编译产物 ABI 或布局哈希与控制面不匹配".into(),
                    ));
                }
                let bytes = plugin_blob
                    .bytes(&compiled.blobs)
                    .map_err(|e| JobsError::External(e.to_string()))?;
                if sha256_hex(bytes) != plugin_sha256.to_ascii_lowercase() {
                    return Err(JobsError::External("远端编译产物 SHA-256 校验失败".into()));
                }
                let cached = compiler
                    .publish_verified_artifact_async(
                        target_abi,
                        &source_sha256,
                        &plugin_sha256,
                        bytes,
                    )
                    .await?;
                Ok(CompileOutcome::Succeeded {
                    source_sha256,
                    plugin_sha256: cached.plugin_sha256,
                    abi_version,
                    meta_name,
                    meta_version,
                    meta_description,
                    param_specs,
                    diagnostics,
                    compiler_output,
                    duration_ms,
                })
            }
            CompileStrategyOutcome::Failed {
                diagnostics,
                compiler_output,
                duration_ms,
            } => Ok(CompileOutcome::Failed {
                diagnostics,
                compiler_output,
                duration_ms,
            }),
        }
    }

    pub async fn ensure_strategy_compiled_for_target(
        &self,
        target_abi: &WorkerTargetAbi,
        source_sha256: &str,
        source_code: &str,
        cancel: watch::Receiver<bool>,
    ) -> Result<std::result::Result<CachedPlugin, CompileOutcome>> {
        target_abi.validate().map_err(JobsError::Invalid)?;
        let expected = source_sha256.to_ascii_lowercase();
        if qsuite_storage::blobs::validate_sha256(&expected).is_err()
            || sha256_hex(source_code.as_bytes()) != expected
        {
            return Err(JobsError::Invalid(
                "invalid or mismatched strategy source SHA-256".into(),
            ));
        }
        let compiler = self.strategy_compiler();
        if target_abi.is_host() {
            return Ok(compiler
                .ensure_compiled_for_target_async(target_abi, &expected, source_code, None)
                .await?);
        }
        if let Some(cached) = compiler.read_cached_plugin_for(target_abi, &expected)? {
            return Ok(Ok(cached));
        }
        match self
            .compile_strategy_for_target(target_abi, source_code, cancel)
            .await?
        {
            CompileOutcome::Succeeded { plugin_sha256, .. } => {
                let cached = compiler
                    .read_cached_plugin_for(target_abi, &expected)?
                    .ok_or_else(|| {
                        JobsError::External("cached foreign plugin missing after publish".into())
                    })?;
                if cached.plugin_sha256 != plugin_sha256.to_ascii_lowercase() {
                    return Err(JobsError::External(
                        "cached foreign plugin digest mismatch after publish".into(),
                    ));
                }
                Ok(Ok(CachedPlugin {
                    recompiled: true,
                    ..cached
                }))
            }
            failed @ CompileOutcome::Failed { .. } => Ok(Err(failed)),
        }
    }

    async fn compile_draft(
        &self,
        target: String,
        draft_update: Option<UpdateStrategyInput>,
    ) -> Result<StrategyDetail> {
        let (id, expected_updated_at, source_code, factor_slots, _draft_param_specs) = self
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
            .strategy_compiler()
            .compile_async(&source_code)
            .await
            .map(|outcome| (outcome, source_code))
            .map_err(JobsError::from);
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
                        param_specs,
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
