use super::*;
use crate::gru::{RunConfig, execute_attempt_with_progress, execute_with_progress};
use crate::shard_checkpoint::{
    CombineShardCheckpoint, GruShardCheckpoint, compute_combine_plan_hash, pack_cas_shard_blobs,
    persist_shard_blobs, verify_cas_shard_blobs,
};
use qsuite_factor_types::{
    combine::{CombineConfig, LinearLoss, LinearTrainParams, LinearValidMetric},
    gru::*,
};
use qsuite_storage::blobs::{blob_path, put_blob};
use qsuite_worker_proto::*;
use std::sync::atomic::{AtomicBool, Ordering};

struct ShardSpyBackend<'a> {
    inner: &'a mut dyn KernelBackend,
    gru_shards: Vec<(usize, usize)>,
    gru_finalizes: usize,
    combine_shards: Vec<(usize, usize)>,
    combine_finalizes: usize,
    stop_after_shards: Option<usize>,
    fail_shard_at: Option<usize>,
    fatal_shard_at: Option<usize>,
    transient_fail_prepare: bool,
    fail_finalize: bool,
    transient_fail_finalize: bool,
    saw_out_of_order: bool,
    seen_shards: usize,
}

impl<'a> ShardSpyBackend<'a> {
    fn new(inner: &'a mut dyn KernelBackend) -> Self {
        Self {
            inner,
            gru_shards: Vec::new(),
            gru_finalizes: 0,
            combine_shards: Vec::new(),
            combine_finalizes: 0,
            stop_after_shards: None,
            fail_shard_at: None,
            fatal_shard_at: None,
            transient_fail_prepare: false,
            fail_finalize: false,
            transient_fail_finalize: false,
            saw_out_of_order: false,
            seen_shards: 0,
        }
    }
}

impl KernelBackend for ShardSpyBackend<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_request_with_progress(req, stop, None)
    }

    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        match &req {
            ComputeRequest::PrepareGru(_) if self.transient_fail_prepare => {
                return Err(ProtoError::Storage("prepare disconnected".into()));
            }
            ComputeRequest::RunGruShard(r) => {
                self.gru_shards.push((r.fold_start, r.fold_end));
            }
            ComputeRequest::FinalizeGru(req) => {
                assert!(!req.diagnose_cne5, "arena training skips CNE5");
                self.gru_finalizes += 1;
                if self.transient_fail_finalize {
                    return Err(ProtoError::Storage("worker disconnected".into()));
                }
                if self.fail_finalize {
                    return Err(ProtoError::Invalid("injected finalize failure"));
                }
            }
            ComputeRequest::RunCombineShard(r) => {
                self.combine_shards.push((r.fold_start, r.fold_end));
            }
            ComputeRequest::FinalizeCombine(_) => {
                self.combine_finalizes += 1;
                if self.fail_finalize {
                    return Err(ProtoError::Invalid("injected finalize failure"));
                }
            }
            _ => {}
        }
        self.inner
            .execute_request_with_progress(req, stop, on_progress)
    }

    fn execute_request_stream(
        &mut self,
        stream: RequestStream<'_>,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        let RequestStream::Ordered {
            source,
            mut on_progress,
        } = stream
        else {
            return self.inner.execute_request_stream(stream, stop, on_chunk);
        };
        if source.deliver_out_of_order() {
            self.saw_out_of_order = true;
        }
        let len = source.len();
        // Deliver indices in reverse order when out-of-order is enabled to verify sorting & persistence.
        let order: Vec<usize> = if source.deliver_out_of_order() && len > 1 {
            (0..len).rev().collect()
        } else {
            (0..len).collect()
        };
        for idx in order {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let req = source.build_request(idx)?;
            let mut progress = |p: KernelProgress| {
                if let Some(cb) = on_progress.as_deref_mut() {
                    cb(idx, p);
                }
            };
            let res = if self.fail_shard_at == Some(self.seen_shards) {
                Err(ProtoError::Storage("worker disconnected".into()))
            } else if self.fatal_shard_at == Some(self.seen_shards) {
                Err(ProtoError::Invalid("fatal shard error"))
            } else {
                self.execute_request_with_progress(req, stop, Some(&mut progress))
            };
            self.seen_shards += 1;
            let decision = on_chunk(self, idx..idx + 1, res)?;
            if decision == StreamDecision::Stop {
                return Ok(());
            }
            if let Some(limit) = self.stop_after_shards
                && self.seen_shards >= limit
            {
                stop.store(true, Ordering::Release);
                return Err(ProtoError::Cancelled);
            }
        }
        Ok(())
    }
}

pub(super) fn gru_sharded_config() -> RunConfig {
    let mut eval = EvalConfig::new("2024-01-12".parse().unwrap());
    eval.end = Some("2024-01-24".parse().unwrap());
    eval.universe = UniverseSpec::AllStock;
    eval.neutralize = Some(NeutralizeMode::Market);
    eval.min_list_days = 0;
    let train = GruTrainConfig {
        feature_neutralize: None,
        scope_universe: None,
        window_mode: WindowMode::Rolling,
        train_window: 3,
        valid_window: 0,
        retrain_every: 1,
        embargo_days: None,
        label_horizon: 1,
        label_mode: LabelMode::CsRank,
        preprocess: FeaturePreprocess::CsZscore,
        feature_set: BuiltinFeatureSet::OhlcvBasic,
        seq_len: 2,
        min_valid_steps_ratio: 0.5,
        sample_filter: None,
        rank_within_filtered: None,
        predict_scope: Default::default(),
        gru: GruHyperParams {
            hidden_size: 4,
            num_layers: 1,
            layer_norm: true,
            dropout: 0.1,
            loss: GruLoss::IcLoss,
            epochs: 2,
            early_stopping_patience: 2,
            days_per_batch: 2,
            seeds: vec![42, 43],
            device: DevicePreference::Cpu,
            ..Default::default()
        },
    };
    RunConfig {
        eval,
        train: Some(train),
        mine: None,
        arena_admission_gate: None,
        factor_set_id: None,
        device: DevicePreference::Cpu,
        extra_factors: vec![],
        name: Some("gru_ckpt_test".into()),
        description: None,
    }
}

fn queue_gru_range(f: &Fixture, name: &str, cfg: &RunConfig) -> i64 {
    let range = f
        .store
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            start_date: "2024-01-01",
            end_date: "2024-01-31",
            ..Default::default()
        })
        .unwrap();
    f.store
        .create_gru_mining_run(CreateGruMiningRunInput {
            mining_arena_id: Some(range.id),
            study_id: None,
            segment_seq: None,
            trials_total: 1,
            config_hash: "gru-ckpt-cfg",
            config_toml: &toml::to_string(cfg).unwrap(),
        })
        .unwrap()
        .id
}

#[test]
fn shard_checkpoint_helpers_cover_validation_corruption_and_budget() {
    let f = Fixture::empty();
    let blobs = f.dir.join("blobs");
    let m_bytes = b"model-payload";
    let s_bytes = b"signal-payload";
    let m_sha = put_blob(&blobs, m_bytes).unwrap();
    let s_sha = put_blob(&blobs, s_bytes).unwrap();

    // Digest mismatch rejected.
    assert!(persist_shard_blobs(&blobs, m_bytes, &"0".repeat(64), s_bytes, &s_sha).is_err());
    assert!(persist_shard_blobs(&blobs, m_bytes, &m_sha, s_bytes, &"0".repeat(64)).is_err());
    persist_shard_blobs(&blobs, m_bytes, &m_sha, s_bytes, &s_sha).unwrap();
    assert!(verify_cas_shard_blobs(&blobs, &m_sha, &s_sha));
    assert!(!verify_cas_shard_blobs(&blobs, &m_sha, &"0".repeat(64)));

    // Pack within budget succeeds, over budget returns TooLarge.
    let (refs, packed) = pack_cas_shard_blobs(&blobs, 1024, &[(&m_sha, &s_sha)]).unwrap();
    assert_eq!(refs[0].0.bytes(&packed).unwrap(), m_bytes);
    assert_eq!(refs[0].1.bytes(&packed).unwrap(), s_bytes);
    assert!(matches!(
        pack_cas_shard_blobs(&blobs, 4, &[(&m_sha, &s_sha)]),
        Err(ProtoError::TooLarge)
    ));

    // GRU restore edge cases.
    let ranges = vec![0..4, 4..8];
    let (_, dirty) = GruShardCheckpoint::restore(None, 0, "spec", 8, &ranges, &blobs);
    assert!(!dirty);
    let (_, dirty) = GruShardCheckpoint::restore(
        Some(&serde_json::json!("bad")),
        0,
        "spec",
        8,
        &ranges,
        &blobs,
    );
    assert!(dirty);
    let mut g_ckpt = GruShardCheckpoint::new(0, "spec".into(), 8, &ranges);
    g_ckpt.completed.insert(
        0,
        crate::shard_checkpoint::SavedGruShard {
            fold_start: 0,
            fold_end: 4,
            oos_row_start: 0,
            oos_row_end: 4,
            securities_count: 1,
            oos_predicted_cells: 4,
            folds: vec![],
            model_sha256: m_sha.clone(),
            signal_sha256: s_sha.clone(),
        },
    );
    g_ckpt.completed.insert(
        9, // out of range index
        crate::shard_checkpoint::SavedGruShard {
            fold_start: 0,
            fold_end: 1,
            oos_row_start: 0,
            oos_row_end: 1,
            securities_count: 1,
            oos_predicted_cells: 1,
            folds: vec![],
            model_sha256: m_sha.clone(),
            signal_sha256: s_sha.clone(),
        },
    );
    let val = serde_json::to_value(&g_ckpt).unwrap();
    let (restored, dirty) =
        GruShardCheckpoint::restore(Some(&val), 0, "other-spec", 8, &ranges, &blobs);
    assert!(dirty && restored.completed.is_empty());
    let (restored, dirty) = GruShardCheckpoint::restore(Some(&val), 0, "spec", 8, &ranges, &blobs);
    assert!(dirty && restored.completed.len() == 1 && restored.completed.contains_key(&0));

    // Combine restore edge cases + plan hash sensitivity.
    let eval = EvalConfig::new("2024-01-12".parse().unwrap());
    let cfg = CombineConfig::default();
    let h1 = compute_combine_plan_hash(
        eval.start,
        None,
        &eval,
        &cfg,
        &[],
        &[],
        &[],
        0,
        eval.start,
        eval.start,
        8,
        &ranges,
        Some("snap-a"),
    )
    .unwrap();
    let h2 = compute_combine_plan_hash(
        eval.start,
        None,
        &eval,
        &cfg,
        &[],
        &[],
        &[],
        0,
        eval.start,
        eval.start,
        8,
        &ranges,
        Some("snap-b"),
    )
    .unwrap();
    assert_ne!(h1, h2);
    let h_ctx = compute_combine_plan_hash(
        eval.start,
        None,
        &eval,
        &cfg,
        &[],
        &[qsuite_worker_proto::WireCombineInputFactor {
            id: Some(7),
            name: "ctx".into(),
            expr_toml: "[steps]\noutput = 'close'".into(),
        }],
        &[],
        0,
        eval.start,
        eval.start,
        8,
        &ranges,
        Some("snap-a"),
    )
    .unwrap();
    assert_ne!(h1, h_ctx);
    let (_, dirty) = CombineShardCheckpoint::restore(None, &h1, 8, &ranges, &blobs);
    assert!(!dirty);
    let (_, dirty) =
        CombineShardCheckpoint::restore(Some(&serde_json::json!(123)), &h1, 8, &ranges, &blobs);
    assert!(dirty);
    let mut c_ckpt = CombineShardCheckpoint::new(h1.clone(), 8, &ranges);
    c_ckpt.factors = Some(vec![]);
    let c_val = serde_json::to_value(&c_ckpt).unwrap();
    let (c_res, dirty) = CombineShardCheckpoint::restore(Some(&c_val), &h1, 8, &ranges, &blobs);
    assert!(dirty && c_res.factors.is_none());
    let mut c_bad = CombineShardCheckpoint::new(h1.clone(), 8, &ranges);
    c_bad.completed.insert(
        0,
        crate::shard_checkpoint::SavedCombineShard {
            fold_start: 0,
            fold_end: 4,
            oos_row_start: 0,
            oos_row_end: 4,
            securities_count: 1,
            folds: vec![],
            fold_summaries: vec![],
            per_fold_gain: vec![],
            per_fold_split: vec![],
            model_sha256: m_sha,
            signal_sha256: s_sha,
        },
    );
    let (c_res, dirty) = CombineShardCheckpoint::restore(
        Some(&serde_json::to_value(&c_bad).unwrap()),
        &h1,
        8,
        &ranges,
        &blobs,
    );
    assert!(dirty && c_res.completed.is_empty());
}

#[test]
fn gru_sharded_checkpoint_resume_finalize_only_corrupt_heal_and_failure_cleanup() {
    let f = Fixture::empty();
    let blobs = f.dir.join("blobs");
    let mut market = curation_market(&f);
    let cfg = gru_sharded_config();
    let pool = ComputePool::new(2);

    let eval_snapshot = |run_id: i64| -> (String, Vec<Option<u64>>) {
        let attempts = f.store.list_gru_mining_attempts(run_id).unwrap();
        assert_eq!(attempts.len(), 1);
        let fid = attempts[0].factor_id.unwrap();
        let db = Connection::open(f.store.path()).unwrap();
        db.query_row(
            "SELECT g.model_blob_sha256, e.ic_mean, e.rank_ic_mean, e.rank_ic_ir, e.excess_pnl, e.total_excess_return, e.ann_excess_return, e.ann_raw_return
             FROM factor_gru_specs g JOIN factor_evals e ON e.factor_id = g.factor_id WHERE g.factor_id = ? LIMIT 1",
            [fid],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    vec![
                        r.get::<_, Option<f64>>(1)?.map(f64::to_bits),
                        r.get::<_, Option<f64>>(2)?.map(f64::to_bits),
                        r.get::<_, Option<f64>>(3)?.map(f64::to_bits),
                        Some(r.get::<_, f64>(4)?.to_bits()),
                        Some(r.get::<_, f64>(5)?.to_bits()),
                        Some(r.get::<_, f64>(6)?.to_bits()),
                        Some(r.get::<_, f64>(7)?.to_bits()),
                    ],
                ))
            },
        )
        .unwrap()
    };

    KernelSession::with_local_cache(&mut market, &pool, |kernel| {
        // 1. Uninterrupted baseline.
        let r_base = queue_gru_range(&f, "gru-base", &cfg);
        let mut spy_base = ShardSpyBackend::new(kernel);
        let stop = AtomicBool::new(false);
        let saved =
            execute_with_progress(&f.store, r_base, &mut spy_base, &blobs, &stop, None, None)
                .unwrap();
        assert_eq!(saved.status, GruMiningRunStatus::Completed);
        assert!(spy_base.saw_out_of_order);
        assert!(spy_base.gru_shards.len() >= 2);
        let base_metrics = eval_snapshot(r_base);
        let shard_count = spy_base.gru_shards.len();

        // 2. Interrupt after first shard (reverse delivery!), verify resume runs only remaining shards.
        let mut cfg_res = cfg.clone();
        cfg_res.name = Some("gru_ckpt_resume".into());
        let r_res = queue_gru_range(&f, "gru-resume", &cfg_res);
        let mut spy1 = ShardSpyBackend::new(kernel);
        spy1.stop_after_shards = Some(1);
        let stop1 = AtomicBool::new(false);
        let interrupted = execute_with_progress(
            &f.store,
            r_res,
            &mut spy1,
            &blobs,
            &stop1,
            Some(&stop1),
            None,
        )
        .unwrap();
        assert_eq!(interrupted.status, GruMiningRunStatus::Running);
        assert_eq!(spy1.gru_shards.len(), 1);
        assert_eq!(spy1.gru_finalizes, 0);

        let ckpt = f.store.load_shard_checkpoint(r_res).unwrap().unwrap();
        assert!(ckpt.payload.is_some());
        // Simulate qsuited restart bumping run_epoch.
        Connection::open(f.store.path())
            .unwrap()
            .execute(
                "UPDATE tasks SET status='queued', run_epoch=run_epoch+1 WHERE task_id=?",
                [r_res],
            )
            .unwrap();
        let mut spy2 = ShardSpyBackend::new(kernel);
        let stop2 = AtomicBool::new(false);
        let mut progress_msgs = Vec::new();
        let mut on_prog = |ev: crate::gru::GruProgressEvent| {
            progress_msgs.push(ev.detail);
        };
        let completed = execute_with_progress(
            &f.store,
            r_res,
            &mut spy2,
            &blobs,
            &stop2,
            None,
            Some(&mut on_prog),
        )
        .unwrap();
        assert_eq!(completed.status, GruMiningRunStatus::Completed);
        assert_eq!(spy2.gru_shards.len(), shard_count - 1);
        assert_eq!(spy2.gru_finalizes, 1);
        assert!(progress_msgs.iter().any(|m| m.contains("已从断点恢复")));
        assert_eq!(eval_snapshot(r_res), base_metrics);
        assert!(
            f.store
                .load_shard_checkpoint(r_res)
                .unwrap()
                .unwrap()
                .payload
                .is_none()
        );

        // 3. Finalize-only resume & single-shard CAS corruption self-heal.
        let mut cfg_heal = cfg.clone();
        cfg_heal.name = Some("gru_ckpt_heal".into());
        let r_heal = queue_gru_range(&f, "gru-heal", &cfg_heal);
        let mut spy_all = ShardSpyBackend::new(kernel);
        spy_all.stop_after_shards = Some(shard_count);
        let stop_all = AtomicBool::new(false);
        let _ = execute_with_progress(
            &f.store,
            r_heal,
            &mut spy_all,
            &blobs,
            &stop_all,
            Some(&stop_all),
            None,
        )
        .unwrap();
        assert_eq!(spy_all.gru_shards.len(), shard_count);
        assert_eq!(spy_all.gru_finalizes, 0);

        // Corrupt shard 0's CAS blob file: only shard 0 should be recomputed!
        let ckpt_val = f
            .store
            .load_shard_checkpoint(r_heal)
            .unwrap()
            .unwrap()
            .payload
            .unwrap();
        let bad_sha = ckpt_val["completed"]["0"]["model_sha256"]
            .as_str()
            .unwrap()
            .to_owned();
        let bad_path = blob_path(&blobs, &bad_sha).unwrap();
        std::fs::write(&bad_path, b"corrupted").unwrap();

        let mut spy_heal = ShardSpyBackend::new(kernel);
        let stop_heal = AtomicBool::new(false);
        let healed = execute_with_progress(
            &f.store,
            r_heal,
            &mut spy_heal,
            &blobs,
            &stop_heal,
            None,
            None,
        )
        .unwrap();
        assert_eq!(healed.status, GruMiningRunStatus::Completed);
        assert_eq!(spy_heal.gru_shards.len(), 1);
        assert_eq!(spy_heal.gru_finalizes, 1);
        assert_eq!(eval_snapshot(r_heal), base_metrics);

        // 4. Finalize-only (0 shards re-run) + finalize error clears shard checkpoint.
        let mut cfg_fin = cfg.clone();
        cfg_fin.name = Some("gru_ckpt_fin".into());
        let r_fin = queue_gru_range(&f, "gru-fin", &cfg_fin);
        let mut spy_pre = ShardSpyBackend::new(kernel);
        spy_pre.stop_after_shards = Some(shard_count);
        let stop_pre = AtomicBool::new(false);
        let _ = execute_with_progress(
            &f.store,
            r_fin,
            &mut spy_pre,
            &blobs,
            &stop_pre,
            Some(&stop_pre),
            None,
        )
        .unwrap();
        let mut spy_fin = ShardSpyBackend::new(kernel);
        spy_fin.fail_finalize = true;
        let stop_fin = AtomicBool::new(false);
        let res_fin =
            execute_with_progress(&f.store, r_fin, &mut spy_fin, &blobs, &stop_fin, None, None);
        assert!(res_fin.is_err());
        let failed = f.store.get_gru_mining_run(r_fin).unwrap();
        assert_eq!(failed.status, GruMiningRunStatus::Failed);
        assert_eq!(spy_fin.gru_shards.len(), 0);
        assert_eq!(spy_fin.gru_finalizes, 1);
        assert!(
            f.store
                .load_shard_checkpoint(r_fin)
                .unwrap()
                .unwrap()
                .payload
                .is_none()
        );

        // 5. Transient disconnect mid-stream preserves checkpoint and keeps status Running on attempt.
        let mut cfg_tr = cfg.clone();
        cfg_tr.name = Some("gru_ckpt_transient".into());
        let r_tr = queue_gru_range(&f, "gru-transient", &cfg_tr);
        let stop_tr = AtomicBool::new(false);
        let mut spy_prep = ShardSpyBackend::new(kernel);
        spy_prep.transient_fail_prepare = true;
        let err_prep = execute_attempt_with_progress(
            &f.store,
            r_tr,
            &mut spy_prep,
            &blobs,
            &stop_tr,
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(err_prep, FactorServiceError::Storage(_)));
        assert_eq!(
            f.store.get_gru_mining_run(r_tr).unwrap().status,
            GruMiningRunStatus::Running
        );

        let mut spy_mid = ShardSpyBackend::new(kernel);
        spy_mid.fail_shard_at = Some(1);
        let err_mid = execute_attempt_with_progress(
            &f.store,
            r_tr,
            &mut spy_mid,
            &blobs,
            &stop_tr,
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(err_mid, FactorServiceError::Storage(_)));
        assert_eq!(
            f.store.get_gru_mining_run(r_tr).unwrap().status,
            GruMiningRunStatus::Running
        );
        let mid_ckpt = f
            .store
            .load_shard_checkpoint(r_tr)
            .unwrap()
            .unwrap()
            .payload
            .unwrap();
        assert_eq!(mid_ckpt["completed"].as_object().unwrap().len(), 1);

        // Transient disconnect during FinalizeGru preserves ALL shards & records no TrainFailed.
        let mut spy_fin_tr = ShardSpyBackend::new(kernel);
        spy_fin_tr.transient_fail_finalize = true;
        let err_fin_tr = execute_attempt_with_progress(
            &f.store,
            r_tr,
            &mut spy_fin_tr,
            &blobs,
            &stop_tr,
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(err_fin_tr, FactorServiceError::Storage(_)));
        assert_eq!(
            f.store.get_gru_mining_run(r_tr).unwrap().status,
            GruMiningRunStatus::Running
        );
        assert_eq!(spy_fin_tr.gru_shards.len(), shard_count - 1);
        assert_eq!(spy_fin_tr.gru_finalizes, 1);
        let fin_ckpt = f
            .store
            .load_shard_checkpoint(r_tr)
            .unwrap()
            .unwrap()
            .payload
            .unwrap();
        assert_eq!(
            fin_ckpt["completed"].as_object().unwrap().len(),
            shard_count
        );

        // Final retry skips ALL shards and only finalizes, matching baseline bit-exact.
        let mut spy_fin_ok = ShardSpyBackend::new(kernel);
        let completed_tr = execute_attempt_with_progress(
            &f.store,
            r_tr,
            &mut spy_fin_ok,
            &blobs,
            &stop_tr,
            None,
            None,
        )
        .unwrap();
        assert_eq!(completed_tr.status, GruMiningRunStatus::Completed);
        assert_eq!(spy_fin_ok.gru_shards.len(), 0);
        assert_eq!(spy_fin_ok.gru_finalizes, 1);
        assert_eq!(eval_snapshot(r_tr), base_metrics);

        // 6. Fatal shard error clears checkpoint and marks TrainFailed.
        let mut cfg_fatal = cfg.clone();
        cfg_fatal.name = Some("gru_ckpt_fatal_shard".into());
        let r_fatal = queue_gru_range(&f, "gru-fatal-shard", &cfg_fatal);
        let mut spy_fatal = ShardSpyBackend::new(kernel);
        spy_fatal.fatal_shard_at = Some(0);
        let err_fatal = execute_with_progress(
            &f.store,
            r_fatal,
            &mut spy_fatal,
            &blobs,
            &stop_tr,
            None,
            None,
        )
        .unwrap_err();
        assert!(matches!(err_fatal, FactorServiceError::InvalidInput(_)));
        assert!(
            f.store
                .load_shard_checkpoint(r_fatal)
                .unwrap()
                .unwrap()
                .payload
                .is_none()
        );
    });
}

#[test]
fn combine_linear_sharded_checkpoint_resumes_bit_exact_and_keeps_progress() {
    let f = Fixture::empty();
    let blobs = f.dir.join("blobs");
    let mut market = curation_market(&f);
    let make_study = |name: &str| {
        let segments = [StudySegmentInput {
            name: "train".into(),
            start_date: "2024-01-12".into(),
            end_date: Some("2024-01-24".into()),
        }];
        let phases = [
            binding(PhaseKind::FactorScreening, 1),
            binding(PhaseKind::FactorCombine, 1),
        ];
        let mut contract = study_input(name, &segments, &phases);
        contract.neutralize = "market";
        contract.min_list_days = 0;
        let study = f.store.create_study(contract).unwrap();
        for expr in ["open / close", "high / close"] {
            let checked = qsuite_factor::compile_expr(
                qsuite_core::MarketDomain::CnA,
                &format!("[steps]\noutput = '{expr}'"),
            )
            .unwrap();
            let outcome = f
                .store
                .create_factor(CreateFactorCmd {
                    market: qsuite_core::MarketDomain::CnA,
                    name: None,
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Manual { watermark: None },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                })
                .unwrap();
            let id = match outcome {
                CreateFactorOutcome::Created { factor }
                | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
            };
            f.store
                .attach_factor_to_study(study.id, id, StudyFactorOrigin::Manual)
                .unwrap();
        }
        Connection::open(f.store.path())
            .unwrap()
            .execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=?",
                [study.id],
            )
            .unwrap();
        study
    };
    let mut input = CreateStudyCombineRunInput::default();
    input.combine_config.train_window = 3;
    input.combine_config.valid_window = 0;
    input.combine_config.label_horizon = 1;
    input.combine_config.retrain_every = 1;
    input.combine_config.signal_ema_halflife = Some(2.0);
    input.combine_config.linear = Some(LinearTrainParams {
        loss: LinearLoss::Huber,
        huber_delta: Some(1.35),
        alpha: 1.0,
        valid_metric: LinearValidMetric::RankIc,
        l1_ratio: 0.3,
        min_valid_feature_ratio: 0.5,
        ..Default::default()
    });

    let metrics = |run_id: i64| -> (usize, usize, String, Vec<Option<u64>>) {
        let d = f.store.get_study_combine_run(run_id).unwrap();
        assert_eq!(
            d.run.status,
            StudyCombineRunStatus::Completed,
            "{}",
            d.log_text
        );
        let fid = d.run.result_factor_id.unwrap();
        let db = Connection::open(f.store.path()).unwrap();
        let (hash, row) = db
            .query_row(
                "SELECT f.expr_hash, e.ic_mean, e.rank_ic_mean, e.rank_ic_ir, e.excess_pnl, e.total_excess_return, e.ann_excess_return, e.ann_raw_return
                 FROM factors f JOIN factor_evals e ON e.factor_id=f.id WHERE f.id=? LIMIT 1",
                [fid],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        vec![
                            r.get::<_, Option<f64>>(1)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(2)?.map(f64::to_bits),
                            r.get::<_, Option<f64>>(3)?.map(f64::to_bits),
                            Some(r.get::<_, f64>(4)?.to_bits()),
                            Some(r.get::<_, f64>(5)?.to_bits()),
                            Some(r.get::<_, f64>(6)?.to_bits()),
                            Some(r.get::<_, f64>(7)?.to_bits()),
                        ],
                    ))
                },
            )
            .unwrap();
        (d.run.done_folds, d.run.total_folds, hash, row)
    };

    let pool = ComputePool::new(2);
    KernelSession::with_local_cache(&mut market, &pool, |kernel| {
        // 1. Baseline.
        let s1 = make_study("linear-base");
        let r1 = f
            .store
            .create_study_combine_run(Some(&s1.id.to_string()), &input)
            .unwrap();
        let mut spy_base = ShardSpyBackend::new(kernel);
        let out1 = f
            .store
            .execute_study_combine_run_with_backend(r1.id, &mut spy_base, &blobs, None)
            .unwrap();
        assert_eq!(out1.status, StudyCombineRunStatus::Completed);
        assert!(spy_base.saw_out_of_order);
        let shard_count = spy_base.combine_shards.len();
        assert!(shard_count >= 2);
        let base = metrics(r1.id);

        // 2. Interrupt after first shard, simulate restart, resume.
        let s2 = make_study("linear-resume");
        let r2 = f
            .store
            .create_study_combine_run(Some(&s2.id.to_string()), &input)
            .unwrap();
        let mut spy1 = ShardSpyBackend::new(kernel);
        spy1.stop_after_shards = Some(1);
        let stop1 = AtomicBool::new(false);
        let partial = f
            .store
            .execute_study_combine_run_with_backend(r2.id, &mut spy1, &blobs, Some(&stop1))
            .unwrap();
        assert_eq!(partial.status, StudyCombineRunStatus::Running);
        assert_eq!(spy1.combine_shards.len(), 1);
        assert_eq!(spy1.combine_finalizes, 0);
        let mid_done = partial.done_folds;
        assert!(mid_done > 0);
        assert!(
            f.store
                .load_shard_checkpoint(r2.id)
                .unwrap()
                .unwrap()
                .payload
                .is_some()
        );

        Connection::open(f.store.path())
            .unwrap()
            .execute(
                "UPDATE tasks SET status='queued', run_epoch=run_epoch+1 WHERE task_id=?",
                [r2.id],
            )
            .unwrap();
        let mut spy2 = ShardSpyBackend::new(kernel);
        let out2 = f
            .store
            .execute_study_combine_run_with_backend(r2.id, &mut spy2, &blobs, None)
            .unwrap();
        assert_eq!(out2.status, StudyCombineRunStatus::Completed);
        assert_eq!(spy2.combine_shards.len(), shard_count - 1);
        assert_eq!(spy2.combine_finalizes, 1);
        assert_eq!(metrics(r2.id), base);
        let d2 = f.store.get_study_combine_run(r2.id).unwrap();
        assert!(d2.log_text.contains("已从断点恢复"));
        assert!(
            f.store
                .load_shard_checkpoint(r2.id)
                .unwrap()
                .unwrap()
                .payload
                .is_none()
        );
    });
}
